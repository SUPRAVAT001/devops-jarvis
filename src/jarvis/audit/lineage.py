"""
M9 Phase 4 Slice A — Unified Audit Lineage Service.

Provides tenant-isolated, read-only reconstruction of causal operational evidence
across tasks, canary rollouts, and multi-cluster plans with deterministic SHA-256
cryptographic hash-chain integrity verification.

ARCHITECTURAL INVARIANTS:
1. STRICT READ-ONLY: Never triggers execution, alters approval states, mutates
   leases, advances canary stages, triggers rollbacks, or mutates infrastructure.
2. STRICT TENANT ISOLATION: Every database query mandates tenant_id in where clauses.
   Cross-tenant resource lookups return LineageNotFoundError (translated to 404)
   without disclosing existence.
3. CAUSAL TRUTH OVER FABRICATION: Never invents events. Missing or unlinked evidence
   is recorded explicitly as missing or unavailable.
4. DETERMINISTIC CRYPTOGRAPHIC HASH CHAIN: Each lineage step is hashed via SHA-256
   over canonical JSON, chaining forward from genesis to verify sequence integrity.
5. PRESERVE DEFAULT-DENY: allow_live_canary_actuation remains false.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
import hashlib
import json
import logging
import re
from typing import Any, Callable

from pydantic import BaseModel, Field
from sqlalchemy import desc, select

from jarvis.db.models import (
    ApprovalModel,
    CanaryRolloutModel,
    CanaryStageEvaluationModel,
    CanaryStateTransitionModel,
    ControlLoopEventModel,
    IdempotencyRecordModel,
    PostChangeVerificationModel,
    PreChangeAssessmentModel,
    TaskModel,
    TaskStateTransitionModel,
)
from jarvis.audit.signing import (
    DEFAULT_PUBLIC_KEY_ID,
    DEFAULT_SIGNATURE_ALGORITHM,
    AuditSigningError,
    AuditSigningKeyConfigurationError,
    ExportVerificationStatus,
    compute_signing_input,
    load_signing_key_from_env,
    sign_export_digest,
    verify_ed25519_signature,
)
from jarvis.db.session import SessionLocal

logger = logging.getLogger("jarvis.audit.lineage")


class LineageNotFoundError(KeyError):
    """Raised when an entity is not found within the authenticated tenant scope."""


class LineageLifecycleStage(StrEnum):
    """Authoritative lifecycle stages of governed DevOps Jarvis operations."""

    INTENT = "intent"
    PLAN = "plan"
    RISK_ASSESSMENT = "risk_assessment"
    POLICY_DECISION = "policy_decision"
    SIMULATION = "simulation"
    APPROVAL = "approval"
    LEASE = "lease"
    ACTUATION = "actuation"
    TELEMETRY_OBSERVATION = "telemetry_observation"
    CANARY_EVALUATION = "canary_evaluation"
    STAGE_TRANSITION = "stage_transition"
    VERIFICATION = "verification"
    RECOVERY_ROLLBACK = "recovery_rollback"


class EvidenceAvailability(StrEnum):
    """Classification of evidence availability."""

    RECORDED = "recorded"
    DERIVED = "derived"
    MISSING = "missing"
    UNAVAILABLE = "unavailable"


class LineageRetrievalStatus(StrEnum):
    """Status of lineage reconstruction."""

    COMPLETE = "complete"
    PARTIAL = "partial"
    EMPTY = "empty"


STAGE_ORDER: dict[str, int] = {
    LineageLifecycleStage.INTENT: 10,
    LineageLifecycleStage.PLAN: 20,
    LineageLifecycleStage.RISK_ASSESSMENT: 30,
    LineageLifecycleStage.POLICY_DECISION: 40,
    LineageLifecycleStage.SIMULATION: 50,
    LineageLifecycleStage.APPROVAL: 60,
    LineageLifecycleStage.LEASE: 70,
    LineageLifecycleStage.ACTUATION: 80,
    LineageLifecycleStage.TELEMETRY_OBSERVATION: 90,
    LineageLifecycleStage.CANARY_EVALUATION: 100,
    LineageLifecycleStage.STAGE_TRANSITION: 110,
    LineageLifecycleStage.VERIFICATION: 120,
    LineageLifecycleStage.RECOVERY_ROLLBACK: 130,
}

_SENSITIVE_KEY_SUBSTRINGS = (
    "token",
    "secret",
    "password",
    "authorization",
    "api_key",
    "private_key",
    "credentials",
)


def scrub_sensitive(obj: Any) -> Any:
    """Recursively redact sensitive credentials or secrets from evidence payloads."""
    if isinstance(obj, dict):
        cleaned: dict[str, Any] = {}
        for k, v in obj.items():
            if any(s in str(k).lower() for s in _SENSITIVE_KEY_SUBSTRINGS):
                cleaned[k] = "[REDACTED]"
            else:
                cleaned[k] = scrub_sensitive(v)
        return cleaned
    if isinstance(obj, list):
        return [scrub_sensitive(item) for item in obj]
    return obj


def format_iso(dt: datetime | None) -> str:
    """Return deterministic ISO 8601 UTC string."""
    if dt is None:
        return datetime.now(timezone.utc).isoformat()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


def normalize_iso_timestamp(ts: Any) -> str:
    """Normalize any datetime, ISO string, or timezone-aware string into deterministic UTC ISO 8601."""
    if ts is None:
        return ""
    if isinstance(ts, datetime):
        return format_iso(ts)
    if isinstance(ts, str):
        try:
            dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
            return format_iso(dt)
        except (ValueError, TypeError):
            return ts
    return str(ts)


def compute_step_hash(
    step_dict: dict[str, Any],
    previous_step_hash: str | None,
) -> str:
    """
    Deterministic cryptographic SHA-256 hash of canonical step contents.

    Incorporates step identity, stage, event type, repository provenance,
    original event identifier, ISO timestamp, status, actor, evidence availability,
    canonicalized evidence details, and the previous step's hash.
    """
    canonical_payload = {
        "step_id": str(step_dict.get("step_id", "")),
        "stage": str(step_dict.get("stage", "")),
        "event_type": str(step_dict.get("event_type", "")),
        "source_repository": str(step_dict.get("source_repository", "")),
        "original_event_id": str(step_dict.get("original_event_id") or ""),
        "timestamp": normalize_iso_timestamp(step_dict.get("timestamp", "")),
        "status": str(step_dict.get("status", "")),
        "actor": str(step_dict.get("actor") or ""),
        "evidence_availability": str(step_dict.get("evidence_availability", "")),
        "details": scrub_sensitive(step_dict.get("details") or {}),
        "previous_step_hash": previous_step_hash or ("0" * 64),
    }
    encoded = json.dumps(canonical_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class AuditLineageStep(BaseModel):
    """Single verified chronological step within an operational lineage chain."""

    step_id: str = Field(..., description="Deterministic step identifier within lineage graph")
    stage: str = Field(..., description="Lifecycle stage identifier")
    event_type: str = Field(..., description="Domain event type identifier")
    source_repository: str = Field(..., description="Authoritative source repository or model")
    original_event_id: str | None = Field(default=None, description="Original event ID from source table")
    timestamp: str = Field(..., description="ISO 8601 UTC timestamp")
    status: str = Field(..., description="Recorded status or outcome")
    actor: str | None = Field(default=None, description="User, operator, service, or system actor")
    evidence_availability: str = Field(..., description="Availability tier: recorded, derived, missing, unavailable")
    details: dict[str, Any] = Field(default_factory=dict, description="Curated, non-sensitive evidence payload")
    preceding_step_id: str | None = Field(default=None, description="Step ID of preceding step in chain")
    succeeding_step_id: str | None = Field(default=None, description="Step ID of succeeding step in chain")
    step_hash: str = Field(..., description="Cryptographic SHA-256 hash of step content and previous hash")
    previous_step_hash: str | None = Field(default=None, description="Hash of preceding step in chain")


class AuditLineageIntegrity(BaseModel):
    """Cryptographic verification result for an assembled lineage chain."""

    is_valid: bool = Field(..., description="Whether cryptographic chain successfully verified")
    algorithm: str = Field(default="SHA-256", description="Cryptographic hashing algorithm used")
    chain_length: int = Field(..., description="Number of steps in verified chain")
    root_hash: str | None = Field(default=None, description="Terminal/root hash of chain")
    verification_message: str = Field(..., description="Integrity verification explanation")
    tamper_detected: bool = Field(default=False, description="True if tampering or hash mismatch was detected")


class AuditLineageGraph(BaseModel):
    """Typed domain response representing the complete causal lineage of an operation."""

    root_entity_type: str = Field(..., description="Type of root entity: task, canary_rollout, or multi_cluster_plan")
    root_entity_id: str = Field(..., description="Identifier of root entity")
    tenant_id: str = Field(..., description="Authenticated tenant identifier")
    retrieval_status: str = Field(..., description="Retrieval outcome: complete, partial, empty")
    steps: list[AuditLineageStep] = Field(default_factory=list, description="Ordered, hash-chained lineage steps")
    recorded_stages: list[str] = Field(default_factory=list, description="Lifecycle stages with recorded evidence")
    missing_stages: list[str] = Field(default_factory=list, description="Lifecycle stages missing recorded evidence")
    related_entities: list[dict[str, Any]] = Field(default_factory=list, description="Related entities linked in lineage")
    limitations: list[str] = Field(default_factory=list, description="Explicit lineage boundaries, gaps, and assumptions")
    integrity: AuditLineageIntegrity = Field(..., description="Cryptographic integrity verification result")
    generated_at: str | None = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


# ---------------------------------------------------------------------------
# M9 Phase 6 Slice B: Audit Lineage Export Models & Verification
# ---------------------------------------------------------------------------


class ExportManifest(BaseModel):
    """Cryptographic manifest verifying exact canonical byte integrity of exported lineage."""

    algorithm: str = Field(default="SHA-256", description="Cryptographic hash algorithm")
    canonicalization: str = Field(
        default="canonical_json_v1",
        description="Canonicalization standard (UTF-8, sort_keys=True, compact separators (',', ':'))",
    )
    payload_sha256: str = Field(..., description="Hex digest of SHA-256 hash over canonical payload bytes")
    signature: str | None = Field(
        default=None,
        description="Hex-encoded 64-byte Ed25519 signature (128 lowercase hex characters). None if unsigned.",
    )
    signature_algorithm: str | None = Field(
        default=None,
        description="Signature algorithm identifier: 'ed25519' when signed, None when unsigned.",
    )
    public_key_id: str | None = Field(
        default=None,
        description="Public key identifier or fingerprint matching verifier trust store. None if unsigned.",
    )
    verification_instruction: str = Field(
        default=(
            "Serialize the 'payload' object to UTF-8 bytes using sorted keys and compact "
            "separators (',', ':'), then compute sha256(canonical_bytes).hexdigest(). "
            "Compare with 'payload_sha256'."
        ),
        description="Deterministic instructions for offline validation",
    )


class LineageExportPayload(BaseModel):
    """Deterministic, immutable operational evidence payload for export."""

    export_schema_version: str = Field(default="1.0.0", description="Export payload schema version")
    entity_type: str = Field(..., description="Canonical entity type: task, canary, or multi-cluster")
    entity_id: str = Field(..., description="Entity identifier within tenant scope")
    tenant_id: str = Field(..., description="Authenticated tenant identifier")
    lineage_graph: AuditLineageGraph = Field(..., description="Authoritative lineage graph")


class AuditLineageExportPackage(BaseModel):
    """Complete, self-contained audit lineage export package."""

    export_schema_version: str = Field(default="1.0.0", description="Export package specification version")
    exported_at: str = Field(..., description="ISO 8601 UTC timestamp of export generation")
    manifest: ExportManifest = Field(..., description="Cryptographic integrity manifest")
    payload: LineageExportPayload = Field(..., description="Deterministic canonical lineage payload")
    disclaimers: list[str] = Field(
        default_factory=lambda: [
            "The SHA-256 export manifest proves integrity only of the exact canonical bytes in 'payload'.",
            "Lineage integrity hash chain proves sequential step integrity within the reconstructed model.",
            "Neither the manifest nor the hash chain constitutes an asymmetric digital signature or PKI certificate.",
            "Neither the manifest nor the hash chain proves underlying relational database immutability.",
        ],
        description="Explicit boundaries and limitations of export verification",
    )


ALLOWED_EXPORT_ENTITY_TYPES: frozenset[str] = frozenset({"task", "canary", "multi-cluster"})

EXPORT_ENTITY_TYPE_ALIASES: dict[str, str] = {
    "tasks": "task",
    "canary_rollout": "canary",
    "canary-rollout": "canary",
    "canary_rollouts": "canary",
    "canaries": "canary",
    "multi_cluster": "multi-cluster",
    "multi-cluster-plan": "multi-cluster",
    "multi_cluster_plan": "multi-cluster",
    "plans": "multi-cluster",
}

_SAFE_IDENTIFIER_PATTERN = re.compile(r"^[a-zA-Z0-9_\-\.]{1,128}$")


def normalize_and_validate_export_entity_type(raw_type: str) -> str:
    """Validate entity_type against strict allowlist. Returns canonical type or raises ValueError."""
    if not isinstance(raw_type, str):
        raise ValueError("Entity type must be a non-empty string.")
    cleaned = raw_type.strip().lower()
    canonical = EXPORT_ENTITY_TYPE_ALIASES.get(cleaned, cleaned)
    if canonical not in ALLOWED_EXPORT_ENTITY_TYPES:
        raise ValueError(
            f"Unsupported entity type '{raw_type}'. Supported entity types: "
            f"{', '.join(sorted(ALLOWED_EXPORT_ENTITY_TYPES))}."
        )
    return canonical


def validate_entity_identifier(entity_id: str) -> str:
    """Validate entity_id against safe alphanumeric/delimiter whitelist. Rejects path traversal and malformed inputs."""
    if not isinstance(entity_id, str):
        raise ValueError("Entity identifier must be a non-empty string.")
    cleaned = entity_id.strip()
    if not cleaned or not _SAFE_IDENTIFIER_PATTERN.match(cleaned) or ".." in cleaned:
        raise ValueError(f"Malformed or unsafe entity identifier: '{entity_id}'.")
    return cleaned


def canonical_json_bytes(data: Any) -> bytes:
    """Serialize data to deterministic canonical JSON bytes (UTF-8, sorted keys, compact separators)."""
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def verify_export_package(
    package: AuditLineageExportPackage | dict[str, Any],
    *,
    trusted_public_key: Any | None = None,
) -> tuple[ExportVerificationStatus, str]:
    """
    Deterministically verify an export package's SHA-256 manifest and optional Ed25519 signature.

    Precedence:
    1. Recompute and validate the canonical payload SHA-256 digest.
    2. If digest is invalid, return CHECKSUM_INVALID.
    3. If package is unsigned and digest matches, return CHECKSUM_VALID.
    4. If signed but no trusted public key is supplied, return SIGNATURE_NOT_VERIFIED.
    5. If signature algorithm is unsupported, return UNSUPPORTED_ALGORITHM.
    6. If signature verification fails, return SIGNATURE_INVALID.
    7. Return SIGNATURE_VALID only when checksum and Ed25519 signature pass.
    """
    pkg_dict = package.model_dump() if hasattr(package, "model_dump") else dict(package)
    manifest = pkg_dict.get("manifest") or {}
    expected_hash = manifest.get("payload_sha256")
    if not expected_hash:
        return ExportVerificationStatus.CHECKSUM_INVALID, "Missing payload_sha256 in export manifest."

    payload = pkg_dict.get("payload")
    if payload is None:
        return ExportVerificationStatus.CHECKSUM_INVALID, "Missing payload in export package."

    canonical_bytes = canonical_json_bytes(payload)
    computed_hash = hashlib.sha256(canonical_bytes).hexdigest()
    if computed_hash.lower() != str(expected_hash).lower():
        return (
            ExportVerificationStatus.CHECKSUM_INVALID,
            f"Manifest integrity verification failed: expected '{expected_hash}', computed '{computed_hash}'.",
        )

    signature = manifest.get("signature")
    sig_alg = manifest.get("signature_algorithm")
    public_key_id = manifest.get("public_key_id") or "unknown"

    # 3. Unsigned package
    if not signature:
        return (
            ExportVerificationStatus.CHECKSUM_VALID,
            f"Manifest integrity verified successfully against canonical SHA-256 ({expected_hash}) [unsigned package].",
        )

    # 4. Signed but no trusted public key provided
    if trusted_public_key is None:
        return (
            ExportVerificationStatus.SIGNATURE_NOT_VERIFIED,
            f"Payload SHA-256 matches ({expected_hash}); Ed25519 signature is present (key ID: '{public_key_id}') "
            f"but no trusted public key was supplied for signature verification.",
        )

    # 5. Unsupported algorithm
    if str(sig_alg).lower() != "ed25519":
        return (
            ExportVerificationStatus.UNSUPPORTED_ALGORITHM,
            f"Unsupported signature algorithm '{sig_alg}' (expected 'ed25519').",
        )

    # 6 & 7. Verify Ed25519 signature
    is_sig_valid = verify_ed25519_signature(
        payload_sha256=computed_hash,
        public_key_id=public_key_id,
        signature_hex=str(signature),
        trusted_public_key=trusted_public_key,
    )

    if not is_sig_valid:
        return (
            ExportVerificationStatus.SIGNATURE_INVALID,
            f"Payload SHA-256 matches, but Ed25519 signature verification failed for key ID '{public_key_id}'.",
        )

    return (
        ExportVerificationStatus.SIGNATURE_VALID,
        f"Payload SHA-256 ({expected_hash}) and Ed25519 signature verified successfully (key ID: '{public_key_id}').",
    )


def verify_lineage_integrity(
    steps: list[AuditLineageStep] | list[dict[str, Any]],
) -> tuple[bool, str, str | None]:
    """
    Verify the SHA-256 cryptographic hash chain across an ordered sequence of lineage steps.

    Returns (is_valid, message, root_hash).
    """
    if not steps:
        return True, "Lineage sequence is empty; trivially valid.", None

    prev_hash: str | None = None
    for idx, raw_step in enumerate(steps):
        step_dict = raw_step.model_dump() if hasattr(raw_step, "model_dump") else dict(raw_step)
        expected_prev = prev_hash
        actual_prev = step_dict.get("previous_step_hash")

        if idx == 0:
            if actual_prev is not None:
                return False, f"Genesis step at index 0 must have previous_step_hash=None, got '{actual_prev}'.", None
        else:
            if actual_prev != expected_prev:
                return (
                    False,
                    f"Broken hash chain link at step index {idx} ({step_dict.get('step_id')}): "
                    f"expected previous hash '{expected_prev}', got '{actual_prev}'.",
                    None,
                )

        computed_hash = compute_step_hash(step_dict, prev_hash)
        recorded_hash = step_dict.get("step_hash")
        if computed_hash != recorded_hash:
            return (
                False,
                f"Tampered or corrupted step at index {idx} ({step_dict.get('step_id')}): "
                f"expected hash '{computed_hash}', recorded '{recorded_hash}'.",
                None,
            )
        prev_hash = recorded_hash

    return True, f"Cryptographic hash chain verified across {len(steps)} steps.", prev_hash


class AuditLineageService:
    """
    Read-only service that reconstructs tenant-isolated operational lineage
    from authoritative PostgreSQL repositories and coordination state.
    """

    def __init__(
        self,
        session_factory: Callable[[], Any] = SessionLocal,
        multi_cluster_coordinator: Any | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._multi_cluster_coordinator = multi_cluster_coordinator

    def _assemble_steps(
        self,
        raw_items: list[dict[str, Any]],
    ) -> tuple[list[AuditLineageStep], AuditLineageIntegrity]:
        """Sort raw items deterministically, assign step IDs, compute SHA-256 hash chain, and verify."""
        def sort_key(s: dict[str, Any]) -> tuple[str, int, str, str, str, str]:
            raw_time = s.get("sort_time") or s.get("timestamp")
            dt_str = normalize_iso_timestamp(raw_time)
            stg = str(s.get("stage", ""))
            stage_prio = STAGE_ORDER.get(stg, 999)
            evt = str(s.get("event_type", ""))
            src = str(s.get("source_repository", ""))
            orig_id = str(s.get("original_event_id") or "")
            status_str = str(s.get("status", ""))
            return (dt_str, stage_prio, evt, src, orig_id, status_str)

        sorted_items = sorted(raw_items, key=sort_key)
        total = len(sorted_items)
        steps: list[AuditLineageStep] = []
        prev_hash: str | None = None

        for idx, item in enumerate(sorted_items):
            step_id = f"step-{idx}"
            prec_id = f"step-{idx - 1}" if idx > 0 else None
            succ_id = f"step-{idx + 1}" if idx < total - 1 else None

            payload = {
                "step_id": step_id,
                "stage": str(item["stage"]),
                "event_type": str(item["event_type"]),
                "source_repository": str(item["source_repository"]),
                "original_event_id": item.get("original_event_id"),
                "timestamp": normalize_iso_timestamp(item.get("timestamp")),
                "status": str(item["status"]),
                "actor": item.get("actor"),
                "evidence_availability": str(item["evidence_availability"]),
                "details": scrub_sensitive(item.get("details") or {}),
                "preceding_step_id": prec_id,
                "succeeding_step_id": succ_id,
                "previous_step_hash": prev_hash,
            }
            computed_hash = compute_step_hash(payload, prev_hash)
            payload["step_hash"] = computed_hash

            steps.append(AuditLineageStep(**payload))
            prev_hash = computed_hash

        is_valid, msg, root_hash = verify_lineage_integrity(steps)
        integrity = AuditLineageIntegrity(
            is_valid=is_valid,
            algorithm="SHA-256",
            chain_length=len(steps),
            root_hash=root_hash,
            verification_message=msg,
            tamper_detected=not is_valid,
        )
        return steps, integrity

    # -------------------------------------------------------------------------
    # 1. TASK LINEAGE
    # -------------------------------------------------------------------------

    def get_task_lineage(self, task_id: str, tenant_id: str) -> AuditLineageGraph:
        """
        Reconstruct causal lineage for a task strictly scoped to the authenticated tenant.
        """
        with self._session_factory() as session:
            # 1. Root task query
            task = session.scalar(
                select(TaskModel).where(
                    TaskModel.task_id == task_id,
                    TaskModel.tenant_id == tenant_id,
                )
            )
            if task is None:
                raise LineageNotFoundError(f"Task '{task_id}' not found for tenant '{tenant_id}'")

            # 2. State transitions
            transitions = session.scalars(
                select(TaskStateTransitionModel).where(
                    TaskStateTransitionModel.task_id == task_id,
                    TaskStateTransitionModel.tenant_id == tenant_id,
                ).order_by(TaskStateTransitionModel.created_at.asc())
            ).all()

            # 3. Approvals
            approvals = session.scalars(
                select(ApprovalModel).where(
                    ApprovalModel.task_id == task_id,
                    ApprovalModel.tenant_id == tenant_id,
                ).order_by(ApprovalModel.created_at.asc())
            ).all()

            # 4. Idempotency records & leases
            idempotency_records = session.scalars(
                select(IdempotencyRecordModel).where(
                    IdempotencyRecordModel.task_id == task_id,
                    IdempotencyRecordModel.tenant_id == tenant_id,
                ).order_by(IdempotencyRecordModel.created_at.asc())
            ).all()

            # 5. Pre-change assessment
            pre_change = session.scalar(
                select(PreChangeAssessmentModel).where(
                    PreChangeAssessmentModel.task_id == task_id,
                    PreChangeAssessmentModel.tenant_id == tenant_id,
                ).order_by(PreChangeAssessmentModel.created_at.desc())
            )

            # 6. Post-change verification
            verifications = session.scalars(
                select(PostChangeVerificationModel).where(
                    PostChangeVerificationModel.task_id == task_id,
                    PostChangeVerificationModel.tenant_id == tenant_id,
                ).order_by(PostChangeVerificationModel.evaluated_at.asc())
            ).all()

            # 7. Linked canary rollout
            canary_rollout = session.scalar(
                select(CanaryRolloutModel).where(
                    CanaryRolloutModel.task_id == task_id,
                    CanaryRolloutModel.tenant_id == tenant_id,
                ).order_by(CanaryRolloutModel.created_at.desc())
            )

            canary_evaluations: list[CanaryStageEvaluationModel] = []
            canary_transitions: list[CanaryStateTransitionModel] = []
            if canary_rollout is not None:
                canary_evaluations = list(
                    session.scalars(
                        select(CanaryStageEvaluationModel).where(
                            CanaryStageEvaluationModel.rollout_id == canary_rollout.rollout_id,
                            CanaryStageEvaluationModel.tenant_id == tenant_id,
                        ).order_by(CanaryStageEvaluationModel.evaluated_at.asc())
                    ).all()
                )
                canary_transitions = list(
                    session.scalars(
                        select(CanaryStateTransitionModel).where(
                            CanaryStateTransitionModel.rollout_id == canary_rollout.rollout_id,
                            CanaryStateTransitionModel.tenant_id == tenant_id,
                        ).order_by(CanaryStateTransitionModel.transitioned_at.asc())
                    ).all()
                )

            # 8. Control loop work queue events
            control_loop_events = session.scalars(
                select(ControlLoopEventModel).where(
                    ControlLoopEventModel.aggregate_id == task_id,
                    ControlLoopEventModel.tenant_id == tenant_id,
                ).order_by(ControlLoopEventModel.timestamp.asc())
            ).all()

        # Build raw items
        raw_items: list[dict[str, Any]] = []
        limitations: list[str] = [
            "SHA-256 hash chain verifies deterministic in-memory assembly of operational lineage; "
            "underlying PostgreSQL records remain subject to retention policies.",
            "Evidence is strictly tenant-isolated; resources belonging to other tenants are excluded.",
        ]
        related_entities: list[dict[str, Any]] = []

        ctx = task.execution_context or {}
        created_iso = format_iso(task.created_at)

        # 1. INTENT
        intent_data = ctx.get("intent")
        if intent_data and isinstance(intent_data, dict):
            params = intent_data.get("parameters")
            if not isinstance(params, dict):
                params = {k: v for k, v in intent_data.items() if k not in ("service", "action", "environment")}
            raw_items.append({
                "stage": LineageLifecycleStage.INTENT,
                "event_type": "task.intent_submitted",
                "source_repository": "tasks.execution_context.intent",
                "original_event_id": task.task_id,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": "recorded",
                "actor": task.user_id,
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {
                    "service": intent_data.get("service"),
                    "action": intent_data.get("action"),
                    "environment": intent_data.get("environment"),
                    "parameters": scrub_sensitive(params),
                },
            })
        else:
            raw_items.append({
                "stage": LineageLifecycleStage.INTENT,
                "event_type": "task.received",
                "source_repository": "tasks",
                "original_event_id": task.task_id,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": task.state,
                "actor": task.user_id,
                "evidence_availability": EvidenceAvailability.RECORDED if task.current_step else EvidenceAvailability.DERIVED,
                "details": {
                    "current_step": task.current_step or "received",
                    "note": "Initial task submission recorded.",
                },
            })

        # 2. PLAN
        actions = ctx.get("actions")
        if actions and isinstance(actions, list):
            raw_items.append({
                "stage": LineageLifecycleStage.PLAN,
                "event_type": "task.plan_generated",
                "source_repository": "tasks.execution_context.actions",
                "original_event_id": task.task_id,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": "planned",
                "actor": "DeterministicPlanner",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {
                    "action_count": len(actions),
                    "action_types": [
                        a.get("action_type") for a in actions if isinstance(a, dict)
                    ],
                },
            })
        else:
            raw_items.append({
                "stage": LineageLifecycleStage.PLAN,
                "event_type": "task.plan_missing",
                "source_repository": "tasks.execution_context",
                "original_event_id": None,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": "no_plan_recorded",
                "actor": None,
                "evidence_availability": EvidenceAvailability.MISSING,
                "details": {"message": "No structured action plan found in task execution context."},
            })
            limitations.append("Task lacks structured action plan records in execution context.")

        # 3. RISK ASSESSMENT
        if pre_change is not None:
            pre_change_iso = format_iso(pre_change.created_at)
            raw_items.append({
                "stage": LineageLifecycleStage.RISK_ASSESSMENT,
                "event_type": "risk.pre_change_assessed",
                "source_repository": "pre_change_assessments",
                "original_event_id": pre_change.assessment_id,
                "timestamp": pre_change_iso,
                "sort_time": pre_change_iso,
                "status": pre_change.status,
                "actor": "RiskEngine",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {
                    "assessment_id": pre_change.assessment_id,
                    "overall_concern": pre_change.overall_concern,
                    "blast_radius": pre_change.blast_radius,
                    "confidence": pre_change.confidence,
                    "workload_name": pre_change.workload_name,
                    "target_environment": pre_change.target_environment,
                },
            })
            related_entities.append({
                "entity_type": "pre_change_assessment",
                "entity_id": pre_change.assessment_id,
            })
        elif ctx.get("risk_assessment"):
            raw_items.append({
                "stage": LineageLifecycleStage.RISK_ASSESSMENT,
                "event_type": "risk.assessed",
                "source_repository": "tasks.execution_context.risk_assessment",
                "original_event_id": task.task_id,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": "evaluated",
                "actor": "RiskEngine",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": scrub_sensitive(ctx.get("risk_assessment")),
            })
        else:
            raw_items.append({
                "stage": LineageLifecycleStage.RISK_ASSESSMENT,
                "event_type": "risk.not_recorded",
                "source_repository": "tasks",
                "original_event_id": None,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": "missing_risk_record",
                "actor": None,
                "evidence_availability": EvidenceAvailability.MISSING,
                "details": {"message": "No formal risk assessment persisted for task."},
            })

        # 4. POLICY DECISION
        policy_decision = ctx.get("policy_decision")
        if policy_decision and isinstance(policy_decision, dict):
            status_val = str(policy_decision.get("status", "evaluated"))
            raw_items.append({
                "stage": LineageLifecycleStage.POLICY_DECISION,
                "event_type": "policy.evaluated",
                "source_repository": "tasks.execution_context.policy_decision",
                "original_event_id": task.task_id,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": status_val,
                "actor": "PolicyEngine",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {
                    "rule_violations": policy_decision.get("rule_violations", []),
                    "requires_approval": policy_decision.get("requires_approval", False),
                    "reasons": policy_decision.get("reasons", []),
                },
            })
        else:
            raw_items.append({
                "stage": LineageLifecycleStage.POLICY_DECISION,
                "event_type": "policy.not_recorded",
                "source_repository": "tasks",
                "original_event_id": None,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": "missing_policy_decision",
                "actor": None,
                "evidence_availability": EvidenceAvailability.MISSING,
                "details": {"message": "No policy decision record found in task execution context."},
            })

        # 5. SIMULATION
        sim_recorded = False
        for tr in transitions:
            if "simulation" in tr.to_state.lower():
                tr_iso = format_iso(tr.created_at)
                raw_items.append({
                    "stage": LineageLifecycleStage.SIMULATION,
                    "event_type": f"simulation.{tr.to_state}",
                    "source_repository": "task_state_transitions",
                    "original_event_id": tr.transition_id,
                    "timestamp": tr_iso,
                    "sort_time": tr_iso,
                    "status": tr.to_state,
                    "actor": "SimulationService",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "from_state": tr.from_state,
                        "to_state": tr.to_state,
                        "reason": tr.reason,
                    },
                })
                sim_recorded = True
        if not sim_recorded:
            raw_items.append({
                "stage": LineageLifecycleStage.SIMULATION,
                "event_type": "simulation.not_recorded",
                "source_repository": "task_state_transitions",
                "original_event_id": None,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": "no_simulation_transition",
                "actor": None,
                "evidence_availability": EvidenceAvailability.MISSING,
                "details": {"message": "No dry-run simulation transition was recorded in state transitions."},
            })

        # 6. APPROVAL
        if approvals:
            for appr in approvals:
                appr_ts = format_iso(appr.decided_at or appr.created_at)
                raw_items.append({
                    "stage": LineageLifecycleStage.APPROVAL,
                    "event_type": f"approval.{appr.status.lower()}",
                    "source_repository": "approvals",
                    "original_event_id": appr.approval_id,
                    "timestamp": appr_ts,
                    "sort_time": appr_ts,
                    "status": appr.status,
                    "actor": appr.approver_id or appr.requester_id,
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "approval_id": appr.approval_id,
                        "action_id": appr.action_id,
                        "status": appr.status,
                        "reason": appr.reason,
                        "approver_id": appr.approver_id,
                        "decision_comment": appr.decision_comment,
                        "expires_at": format_iso(appr.expires_at) if appr.expires_at else None,
                    },
                })
                related_entities.append({
                    "entity_type": "approval",
                    "entity_id": appr.approval_id,
                    "status": appr.status,
                })
        elif policy_decision and policy_decision.get("requires_approval"):
            raw_items.append({
                "stage": LineageLifecycleStage.APPROVAL,
                "event_type": "approval.missing_record",
                "source_repository": "approvals",
                "original_event_id": None,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": "approval_required_but_unpersisted",
                "actor": None,
                "evidence_availability": EvidenceAvailability.MISSING,
                "details": {"message": "Policy required approval, but no corresponding approval record was found."},
            })
            limitations.append("Policy flagged approval requirement, but no approval entity exists.")

        # 7. DISTRIBUTED LEASE
        lease_found = False
        for rec in idempotency_records:
            if rec.owner_id:
                rec_ts = format_iso(rec.created_at)
                is_active = rec.lease_expires_at is not None and rec.lease_expires_at > datetime.now(timezone.utc)
                raw_items.append({
                    "stage": LineageLifecycleStage.LEASE,
                    "event_type": "lease.acquired",
                    "source_repository": "idempotency_records",
                    "original_event_id": rec.idempotency_key,
                    "timestamp": rec_ts,
                    "sort_time": rec_ts,
                    "status": "active" if is_active else "released_or_expired",
                    "actor": rec.owner_id,
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "owner_id": rec.owner_id,
                        "fencing_token": rec.fencing_token,
                        "lease_expires_at": format_iso(rec.lease_expires_at),
                        "action_id": rec.action_id,
                    },
                })
                lease_found = True
        if not lease_found and task.state in ("executing", "success", "failed", "verifying"):
            raw_items.append({
                "stage": LineageLifecycleStage.LEASE,
                "event_type": "lease.not_recorded",
                "source_repository": "idempotency_records",
                "original_event_id": None,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": "no_lease_record",
                "actor": None,
                "evidence_availability": EvidenceAvailability.MISSING,
                "details": {"message": "Execution progressed without a recorded idempotency lease lock."},
            })

        # 8. ACTUATION
        actuation_found = False
        for rec in idempotency_records:
            act_ts = format_iso(rec.updated_at or rec.created_at)
            raw_items.append({
                "stage": LineageLifecycleStage.ACTUATION,
                "event_type": f"actuation.{rec.action_type.lower()}",
                "source_repository": "idempotency_records",
                "original_event_id": rec.action_id,
                "timestamp": act_ts,
                "sort_time": act_ts,
                "status": rec.status,
                "actor": rec.owner_id or "ExecutionController",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {
                    "action_id": rec.action_id,
                    "action_type": rec.action_type,
                    "payload_hash": rec.payload_hash,
                    "result_present": rec.result is not None,
                },
            })
            actuation_found = True

        for tr in transitions:
            if tr.to_state in ("executing", "success", "failed", "partially_executed", "execution_timed_out"):
                tr_ts = format_iso(tr.created_at)
                raw_items.append({
                    "stage": LineageLifecycleStage.ACTUATION,
                    "event_type": f"actuation.state_{tr.to_state}",
                    "source_repository": "task_state_transitions",
                    "original_event_id": tr.transition_id,
                    "timestamp": tr_ts,
                    "sort_time": tr_ts,
                    "status": tr.to_state,
                    "actor": "ExecutionController",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "from_state": tr.from_state,
                        "to_state": tr.to_state,
                        "reason": tr.reason,
                    },
                })
                actuation_found = True

        if not actuation_found and task.state in ("executing", "success", "failed"):
            raw_items.append({
                "stage": LineageLifecycleStage.ACTUATION,
                "event_type": "actuation.missing_record",
                "source_repository": "idempotency_records",
                "original_event_id": None,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": "missing_actuation_evidence",
                "actor": None,
                "evidence_availability": EvidenceAvailability.MISSING,
                "details": {"message": "Task reached execution state but actuation record is missing."},
            })

        # 9, 10, 11. CANARY EVALUATIONS & TRANSITIONS (if linked rollout)
        if canary_rollout is not None:
            related_entities.append({
                "entity_type": "canary_rollout",
                "entity_id": canary_rollout.rollout_id,
                "cluster": canary_rollout.cluster,
                "workload_name": canary_rollout.workload_name,
            })
            for ev in canary_evaluations:
                ev_ts = format_iso(ev.evaluated_at)
                raw_items.append({
                    "stage": LineageLifecycleStage.CANARY_EVALUATION,
                    "event_type": "canary.stage_evaluation",
                    "source_repository": "canary_stage_evaluations",
                    "original_event_id": ev.evaluation_id,
                    "timestamp": ev_ts,
                    "sort_time": ev_ts,
                    "status": ev.decision,
                    "actor": "CanaryEvaluator",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "stage": ev.stage,
                        "stage_number": ev.stage_number,
                        "decision": ev.decision,
                        "error_rate_delta_pp": ev.error_rate_delta_pp,
                        "latency_p95_relative_increase": ev.latency_p95_relative_increase,
                        "sample_count": ev.sample_count,
                    },
                })
            for ctr in canary_transitions:
                ctr_ts = format_iso(ctr.transitioned_at)
                raw_items.append({
                    "stage": LineageLifecycleStage.STAGE_TRANSITION,
                    "event_type": "canary.state_transition",
                    "source_repository": "canary_state_transitions",
                    "original_event_id": ctr.transition_id,
                    "timestamp": ctr_ts,
                    "sort_time": ctr_ts,
                    "status": f"{ctr.from_state}->{ctr.to_state}",
                    "actor": ctr.operator_id or "CanaryCoordinator",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "from_state": ctr.from_state,
                        "to_state": ctr.to_state,
                        "reason": ctr.reason,
                        "idempotency_key": ctr.idempotency_key,
                    },
                })

        # 12. POST-EXECUTION VERIFICATION
        if verifications:
            for ver in verifications:
                ver_ts = format_iso(ver.evaluated_at)
                ver_status = "VERIFIED_HEALTHY" if ver.deployment_succeeded else "UNVERIFIED_OR_DEGRADED"
                raw_items.append({
                    "stage": LineageLifecycleStage.VERIFICATION,
                    "event_type": "verification.post_change_evaluated",
                    "source_repository": "post_change_verifications",
                    "original_event_id": ver.verification_id,
                    "timestamp": ver_ts,
                    "sort_time": ver_ts,
                    "status": ver_status,
                    "actor": "RecoveryEvaluator",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "verification_id": ver.verification_id,
                        "horizon": getattr(ver, "horizon", "5m"),
                        "workload_name": ver.workload_name,
                        "target_environment": ver.target_environment,
                        "deployment_succeeded": ver.deployment_succeeded,
                        "rollback_occurred": ver.rollback_occurred,
                        "observed_blast_radius": ver.observed_blast_radius,
                    },
                })
                related_entities.append({
                    "entity_type": "post_change_verification",
                    "entity_id": ver.verification_id,
                })
        elif task.state == "success":
            raw_items.append({
                "stage": LineageLifecycleStage.VERIFICATION,
                "event_type": "verification.pending_or_missing",
                "source_repository": "post_change_verifications",
                "original_event_id": None,
                "timestamp": format_iso(task.updated_at),
                "sort_time": format_iso(task.updated_at),
                "status": "no_verification_recorded",
                "actor": None,
                "evidence_availability": EvidenceAvailability.MISSING,
                "details": {"message": "Task reached success state without recorded post-change verification results."},
            })

        # 13. RECOVERY OR ROLLBACK
        rb_recorded = False
        for tr in transitions:
            to_lower = tr.to_state.lower()
            if ("roll" in to_lower and "back" in to_lower) or "recover" in to_lower:
                tr_ts = format_iso(tr.created_at)
                raw_items.append({
                    "stage": LineageLifecycleStage.RECOVERY_ROLLBACK,
                    "event_type": f"recovery.{tr.to_state}",
                    "source_repository": "task_state_transitions",
                    "original_event_id": tr.transition_id,
                    "timestamp": tr_ts,
                    "sort_time": tr_ts,
                    "status": tr.to_state,
                    "actor": "ExecutionController",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "from_state": tr.from_state,
                        "to_state": tr.to_state,
                        "reason": tr.reason,
                    },
                })
                rb_recorded = True

        task_state_lower = task.state.lower()
        if not rb_recorded and (("roll" in task_state_lower and "back" in task_state_lower) or "recover" in task_state_lower):
            raw_items.append({
                "stage": LineageLifecycleStage.RECOVERY_ROLLBACK,
                "event_type": "recovery.rollback_state",
                "source_repository": "tasks",
                "original_event_id": task.task_id,
                "timestamp": format_iso(task.updated_at),
                "sort_time": format_iso(task.updated_at),
                "status": task.state,
                "actor": "ExecutionController",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {"error": task.error},
            })

        # Also add any general task transitions not already included
        for tr in transitions:
            tr_ts = format_iso(tr.created_at)
            to_lower = tr.to_state.lower()
            # Avoid duplicate state steps if already added above
            if (
                tr.to_state not in ("executing", "success", "failed", "partially_executed", "execution_timed_out")
                and "simulation" not in to_lower
                and not ("roll" in to_lower and "back" in to_lower)
                and "recover" not in to_lower
            ):
                raw_items.append({
                    "stage": LineageLifecycleStage.STAGE_TRANSITION,
                    "event_type": f"task.state_transition.{tr.to_state}",
                    "source_repository": "task_state_transitions",
                    "original_event_id": tr.transition_id,
                    "timestamp": tr_ts,
                    "sort_time": tr_ts,
                    "status": f"{tr.from_state}->{tr.to_state}",
                    "actor": task.user_id,
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "from_state": tr.from_state,
                        "to_state": tr.to_state,
                        "reason": tr.reason,
                    },
                })

        steps, integrity = self._assemble_steps(raw_items)

        recorded_stages = sorted(list({s.stage for s in steps if s.evidence_availability == EvidenceAvailability.RECORDED}))
        missing_stages = sorted(list({s.stage for s in steps if s.evidence_availability in (EvidenceAvailability.MISSING, EvidenceAvailability.UNAVAILABLE)}))

        retrieval_status = LineageRetrievalStatus.COMPLETE if not missing_stages else LineageRetrievalStatus.PARTIAL
        if not steps:
            retrieval_status = LineageRetrievalStatus.EMPTY

        return AuditLineageGraph(
            root_entity_type="task",
            root_entity_id=task_id,
            tenant_id=tenant_id,
            retrieval_status=retrieval_status,
            steps=steps,
            recorded_stages=recorded_stages,
            missing_stages=missing_stages,
            related_entities=related_entities,
            limitations=limitations,
            integrity=integrity,
        )

    # -------------------------------------------------------------------------
    # 2. CANARY ROLLOUT LINEAGE
    # -------------------------------------------------------------------------

    def get_canary_lineage(self, rollout_id: str, tenant_id: str) -> AuditLineageGraph:
        """
        Reconstruct causal lineage for a canary rollout strictly scoped to the authenticated tenant.
        """
        with self._session_factory() as session:
            rollout = session.scalar(
                select(CanaryRolloutModel).where(
                    CanaryRolloutModel.rollout_id == rollout_id,
                    CanaryRolloutModel.tenant_id == tenant_id,
                )
            )
            if rollout is None:
                raise LineageNotFoundError(f"Canary rollout '{rollout_id}' not found for tenant '{tenant_id}'")

            evaluations = list(
                session.scalars(
                    select(CanaryStageEvaluationModel).where(
                        CanaryStageEvaluationModel.rollout_id == rollout_id,
                        CanaryStageEvaluationModel.tenant_id == tenant_id,
                    ).order_by(CanaryStageEvaluationModel.evaluated_at.asc())
                ).all()
            )

            transitions = list(
                session.scalars(
                    select(CanaryStateTransitionModel).where(
                        CanaryStateTransitionModel.rollout_id == rollout_id,
                        CanaryStateTransitionModel.tenant_id == tenant_id,
                    ).order_by(CanaryStateTransitionModel.transitioned_at.asc())
                ).all()
            )

            parent_task = None
            if rollout.task_id:
                parent_task = session.scalar(
                    select(TaskModel).where(
                        TaskModel.task_id == rollout.task_id,
                        TaskModel.tenant_id == tenant_id,
                    )
                )

            approvals: list[ApprovalModel] = []
            lookup_task_id = rollout.task_id or rollout_id
            approvals = list(
                session.scalars(
                    select(ApprovalModel).where(
                        ApprovalModel.task_id == lookup_task_id,
                        ApprovalModel.tenant_id == tenant_id,
                    ).order_by(ApprovalModel.created_at.asc())
                ).all()
            )

            pre_change = None
            if rollout.assessment_id:
                pre_change = session.scalar(
                    select(PreChangeAssessmentModel).where(
                        PreChangeAssessmentModel.assessment_id == rollout.assessment_id,
                        PreChangeAssessmentModel.tenant_id == tenant_id,
                    )
                )

        raw_items: list[dict[str, Any]] = []
        limitations: list[str] = [
            "Telemetry evaluations reflect discrete window observation evaluations; raw continuous metrics are not stored in audit history.",
            "Live actuation safety invariant is active: production actuation remains default-deny.",
            "SHA-256 hash chain provides tamper detection over assembled lineage.",
        ]
        related_entities: list[dict[str, Any]] = []

        rollout_created_iso = format_iso(rollout.created_at)

        # 1. ROOT PLAN
        raw_items.append({
            "stage": LineageLifecycleStage.PLAN,
            "event_type": "canary.rollout_initialized",
            "source_repository": "canary_rollouts",
            "original_event_id": rollout.rollout_id,
            "timestamp": rollout_created_iso,
            "sort_time": rollout_created_iso,
            "status": rollout.current_state,
            "actor": "CanaryRolloutCoordinator",
            "evidence_availability": EvidenceAvailability.RECORDED,
            "details": {
                "workload_name": rollout.workload_name,
                "cluster": rollout.cluster,
                "namespace": rollout.namespace,
                "environment": rollout.environment,
                "target_image": rollout.target_image,
                "stable_image": rollout.stable_image,
                "routing_capability": rollout.routing_capability,
                "requested_weight": rollout.requested_weight,
                "verified_weight": rollout.verified_weight,
                "routing_status": rollout.routing_status,
                "routing_provider": rollout.routing_provider,
                "dwell_seconds": rollout.dwell_seconds,
            },
        })

        # 2. PARENT TASK INTENT & GOVERNANCE (if linked)
        if parent_task is not None:
            related_entities.append({
                "entity_type": "task",
                "entity_id": parent_task.task_id,
                "state": parent_task.state,
            })
            pt_ctx = parent_task.execution_context or {}
            intent_data = pt_ctx.get("intent")
            if intent_data and isinstance(intent_data, dict):
                raw_items.append({
                    "stage": LineageLifecycleStage.INTENT,
                    "event_type": "task.intent_submitted",
                    "source_repository": "tasks.execution_context.intent",
                    "original_event_id": parent_task.task_id,
                    "timestamp": format_iso(parent_task.created_at),
                    "sort_time": format_iso(parent_task.created_at),
                    "status": "recorded",
                    "actor": parent_task.user_id,
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "service": intent_data.get("service"),
                        "action": intent_data.get("action"),
                        "environment": intent_data.get("environment"),
                    },
                })

            pd = pt_ctx.get("policy_decision")
            if pd and isinstance(pd, dict):
                raw_items.append({
                    "stage": LineageLifecycleStage.POLICY_DECISION,
                    "event_type": "policy.evaluated",
                    "source_repository": "tasks.execution_context.policy_decision",
                    "original_event_id": parent_task.task_id,
                    "timestamp": format_iso(parent_task.created_at),
                    "sort_time": format_iso(parent_task.created_at),
                    "status": str(pd.get("status", "evaluated")),
                    "actor": "PolicyEngine",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "rule_violations": pd.get("rule_violations", []),
                        "requires_approval": pd.get("requires_approval", False),
                    },
                })
        else:
            limitations.append("Canary rollout is not linked to a persisted parent task record.")

        # 3. PRE-CHANGE RISK & SIMULATION
        if pre_change is not None:
            related_entities.append({
                "entity_type": "pre_change_assessment",
                "entity_id": pre_change.assessment_id,
            })
            raw_items.append({
                "stage": LineageLifecycleStage.RISK_ASSESSMENT,
                "event_type": "risk.pre_change_assessed",
                "source_repository": "pre_change_assessments",
                "original_event_id": pre_change.assessment_id,
                "timestamp": format_iso(pre_change.created_at),
                "sort_time": format_iso(pre_change.created_at),
                "status": pre_change.status,
                "actor": "RiskEngine",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {
                    "overall_concern": pre_change.overall_concern,
                    "blast_radius": pre_change.blast_radius,
                    "confidence": pre_change.confidence,
                },
            })

        # 4. APPROVALS
        for appr in approvals:
            appr_ts = format_iso(appr.decided_at or appr.created_at)
            raw_items.append({
                "stage": LineageLifecycleStage.APPROVAL,
                "event_type": f"approval.{appr.status.lower()}",
                "source_repository": "approvals",
                "original_event_id": appr.approval_id,
                "timestamp": appr_ts,
                "sort_time": appr_ts,
                "status": appr.status,
                "actor": appr.approver_id or appr.requester_id,
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {
                    "approval_id": appr.approval_id,
                    "status": appr.status,
                    "reason": appr.reason,
                    "approver_id": appr.approver_id,
                    "decision_comment": appr.decision_comment,
                },
            })
            related_entities.append({
                "entity_type": "approval",
                "entity_id": appr.approval_id,
                "status": appr.status,
            })

        # 5. TELEMETRY & EVALUATIONS
        if evaluations:
            for ev in evaluations:
                ev_ts = format_iso(ev.evaluated_at)
                raw_items.append({
                    "stage": LineageLifecycleStage.CANARY_EVALUATION,
                    "event_type": "canary.stage_evaluation",
                    "source_repository": "canary_stage_evaluations",
                    "original_event_id": ev.evaluation_id,
                    "timestamp": ev_ts,
                    "sort_time": ev_ts,
                    "status": ev.decision,
                    "actor": "CanaryEvaluator",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "stage": ev.stage,
                        "stage_number": ev.stage_number,
                        "decision": ev.decision,
                        "error_rate_delta_pp": ev.error_rate_delta_pp,
                        "latency_p95_relative_increase": ev.latency_p95_relative_increase,
                        "baseline_error_rate": ev.baseline_error_rate,
                        "canary_error_rate": ev.canary_error_rate,
                        "baseline_p95_latency": ev.baseline_p95_latency,
                        "canary_p95_latency": ev.canary_p95_latency,
                        "sample_count": ev.sample_count,
                        "min_samples_required": ev.min_samples_required,
                    },
                })
        else:
            raw_items.append({
                "stage": LineageLifecycleStage.CANARY_EVALUATION,
                "event_type": "canary.no_evaluations_recorded",
                "source_repository": "canary_stage_evaluations",
                "original_event_id": None,
                "timestamp": rollout_created_iso,
                "sort_time": rollout_created_iso,
                "status": "no_evaluations",
                "actor": None,
                "evidence_availability": EvidenceAvailability.MISSING,
                "details": {"message": "No stage evaluations have been recorded for this rollout."},
            })

        # 6. STAGE TRANSITIONS
        if transitions:
            for ctr in transitions:
                ctr_ts = format_iso(ctr.transitioned_at)
                raw_items.append({
                    "stage": LineageLifecycleStage.STAGE_TRANSITION,
                    "event_type": "canary.state_transition",
                    "source_repository": "canary_state_transitions",
                    "original_event_id": ctr.transition_id,
                    "timestamp": ctr_ts,
                    "sort_time": ctr_ts,
                    "status": f"{ctr.from_state}->{ctr.to_state}",
                    "actor": ctr.operator_id or "CanaryCoordinator",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "from_state": ctr.from_state,
                        "to_state": ctr.to_state,
                        "reason": ctr.reason,
                        "idempotency_key": ctr.idempotency_key,
                    },
                })
        else:
            raw_items.append({
                "stage": LineageLifecycleStage.STAGE_TRANSITION,
                "event_type": "canary.no_transitions_recorded",
                "source_repository": "canary_state_transitions",
                "original_event_id": None,
                "timestamp": rollout_created_iso,
                "sort_time": rollout_created_iso,
                "status": "no_transitions",
                "actor": None,
                "evidence_availability": EvidenceAvailability.MISSING,
                "details": {"message": "No state transitions recorded in history."},
            })

        # 7. OUTCOME / ABORT / COMPLETION
        updated_iso = format_iso(rollout.updated_at)
        if rollout.current_state in ("ABORTED", "FAILED_PREFLIGHT", "FAILED_INTERVENTION_REQUIRED"):
            raw_items.append({
                "stage": LineageLifecycleStage.RECOVERY_ROLLBACK,
                "event_type": "canary.aborted_or_failed",
                "source_repository": "canary_rollouts",
                "original_event_id": rollout.rollout_id,
                "timestamp": updated_iso,
                "sort_time": updated_iso,
                "status": rollout.current_state,
                "actor": "CanaryEvaluator",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {
                    "recovery_status": rollout.recovery_status,
                    "intervention_required": rollout.intervention_required,
                    "intervention_reason": rollout.intervention_reason,
                },
            })
        elif rollout.current_state == "COMPLETED":
            raw_items.append({
                "stage": LineageLifecycleStage.ACTUATION,
                "event_type": "canary.promotion_completed",
                "source_repository": "canary_rollouts",
                "original_event_id": rollout.rollout_id,
                "timestamp": updated_iso,
                "sort_time": updated_iso,
                "status": "COMPLETED",
                "actor": "CanaryRolloutCoordinator",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {
                    "verified_weight": rollout.verified_weight,
                    "final_stage": rollout.current_stage,
                },
            })

        steps, integrity = self._assemble_steps(raw_items)
        recorded_stages = sorted(list({s.stage for s in steps if s.evidence_availability == EvidenceAvailability.RECORDED}))
        missing_stages = sorted(list({s.stage for s in steps if s.evidence_availability in (EvidenceAvailability.MISSING, EvidenceAvailability.UNAVAILABLE)}))

        retrieval_status = LineageRetrievalStatus.COMPLETE if not missing_stages else LineageRetrievalStatus.PARTIAL
        if not steps:
            retrieval_status = LineageRetrievalStatus.EMPTY

        return AuditLineageGraph(
            root_entity_type="canary_rollout",
            root_entity_id=rollout_id,
            tenant_id=tenant_id,
            retrieval_status=retrieval_status,
            steps=steps,
            recorded_stages=recorded_stages,
            missing_stages=missing_stages,
            related_entities=related_entities,
            limitations=limitations,
            integrity=integrity,
        )

    # -------------------------------------------------------------------------
    # 3. MULTI-CLUSTER PLAN LINEAGE
    # -------------------------------------------------------------------------

    def get_multi_cluster_lineage(self, plan_id: str, tenant_id: str) -> AuditLineageGraph:
        """
        Reconstruct causal lineage for a multi-cluster canary plan distinguishing
        aggregate governance and per-cluster execution records.
        """
        aggregate = None
        if self._multi_cluster_coordinator is not None:
            aggregate = self._multi_cluster_coordinator.get_multi_cluster_rollout(plan_id, tenant_id)

        with self._session_factory() as session:
            # Query approvals associated with the plan
            approvals = list(
                session.scalars(
                    select(ApprovalModel).where(
                        ApprovalModel.task_id == plan_id,
                        ApprovalModel.tenant_id == tenant_id,
                    ).order_by(ApprovalModel.created_at.asc())
                ).all()
            )

            # Query any rollouts tagged with multi_cluster_plan_id in metadata
            child_rollouts: list[CanaryRolloutModel] = []
            if aggregate is not None and aggregate.cluster_statuses:
                for c_status in aggregate.cluster_statuses.values():
                    if c_status.rollout_id:
                        r = session.scalar(
                            select(CanaryRolloutModel).where(
                                CanaryRolloutModel.rollout_id == c_status.rollout_id,
                                CanaryRolloutModel.tenant_id == tenant_id,
                            )
                        )
                        if r is not None and r not in child_rollouts:
                            child_rollouts.append(r)

            # Also search metadata if aggregate wasn't found or had unlinked records
            if not child_rollouts:
                all_rollouts = session.scalars(
                    select(CanaryRolloutModel).where(
                        CanaryRolloutModel.tenant_id == tenant_id,
                    ).order_by(CanaryRolloutModel.created_at.desc()).limit(100)
                ).all()
                for r in all_rollouts:
                    meta = (r.rollout_json or {}).get("metadata", {})
                    if meta.get("multi_cluster_plan_id") == plan_id:
                        child_rollouts.append(r)

        if aggregate is None and not approvals and not child_rollouts:
            raise LineageNotFoundError(f"Multi-cluster canary plan '{plan_id}' not found for tenant '{tenant_id}'")

        raw_items: list[dict[str, Any]] = []
        limitations: list[str] = [
            "Multi-cluster progression does not infer aggregate completion from individual cluster success.",
            "Target clusters are represented as simulated clusters unless distinct live Kubernetes contexts are verified.",
            "Cross-cluster blast radius containment relies on sequential wave isolation or coordinated SLI barriers.",
            "SHA-256 hash chain provides tamper detection over assembled lineage.",
        ]
        related_entities: list[dict[str, Any]] = []

        now_iso = datetime.now(timezone.utc).isoformat()

        if aggregate is not None:
            created_iso = format_iso(aggregate.created_at)
            updated_iso = format_iso(aggregate.updated_at)
            plan_fingerprint = aggregate.plan_fingerprint
            strategy_str = aggregate.strategy.value if hasattr(aggregate.strategy, "value") else str(aggregate.strategy)
            state_str = aggregate.state.value if hasattr(aggregate.state, "value") else str(aggregate.state)

            # 1. AGGREGATE PLAN
            raw_items.append({
                "stage": LineageLifecycleStage.PLAN,
                "event_type": "multi_cluster.plan_created",
                "source_repository": "multi_cluster_coordinator",
                "original_event_id": aggregate.plan_id,
                "timestamp": created_iso,
                "sort_time": created_iso,
                "status": state_str,
                "actor": "MultiClusterCanaryCoordinator",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {
                    "workload_name": aggregate.workload_name,
                    "strategy": strategy_str,
                    "target_clusters": aggregate.target_clusters,
                    "plan_fingerprint": plan_fingerprint,
                    "active_cluster_index": aggregate.active_cluster_index,
                    "requires_approval": aggregate.requires_approval,
                },
            })

            # 2. AGGREGATE RISK ASSESSMENT
            if aggregate.risk_level:
                raw_items.append({
                    "stage": LineageLifecycleStage.RISK_ASSESSMENT,
                    "event_type": "risk.aggregate_assessed",
                    "source_repository": "multi_cluster_coordinator",
                    "original_event_id": aggregate.plan_id,
                    "timestamp": created_iso,
                    "sort_time": created_iso,
                    "status": "evaluated",
                    "actor": "RiskEngine",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {"risk_level": aggregate.risk_level},
                })
            else:
                raw_items.append({
                    "stage": LineageLifecycleStage.RISK_ASSESSMENT,
                    "event_type": "risk.not_recorded",
                    "source_repository": "multi_cluster_coordinator",
                    "original_event_id": None,
                    "timestamp": created_iso,
                    "sort_time": created_iso,
                    "status": "missing_aggregate_risk",
                    "actor": None,
                    "evidence_availability": EvidenceAvailability.MISSING,
                    "details": {"message": "No aggregate risk assessment persisted for multi-cluster plan."},
                })

            # 3. AGGREGATE POLICY
            if aggregate.governance_reasons or aggregate.requires_approval:
                raw_items.append({
                    "stage": LineageLifecycleStage.POLICY_DECISION,
                    "event_type": "policy.aggregate_evaluated",
                    "source_repository": "multi_cluster_coordinator",
                    "original_event_id": aggregate.plan_id,
                    "timestamp": created_iso,
                    "sort_time": created_iso,
                    "status": "evaluated",
                    "actor": "PolicyEngine",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "governance_reasons": aggregate.governance_reasons,
                        "requires_approval": aggregate.requires_approval,
                    },
                })
            else:
                raw_items.append({
                    "stage": LineageLifecycleStage.POLICY_DECISION,
                    "event_type": "policy.not_recorded",
                    "source_repository": "multi_cluster_coordinator",
                    "original_event_id": None,
                    "timestamp": created_iso,
                    "sort_time": created_iso,
                    "status": "missing_aggregate_policy",
                    "actor": None,
                    "evidence_availability": EvidenceAvailability.MISSING,
                    "details": {"message": "No aggregate policy evaluation persisted."},
                })

            # 4. AGGREGATE SIMULATION
            if aggregate.simulation_passed is not None:
                raw_items.append({
                    "stage": LineageLifecycleStage.SIMULATION,
                    "event_type": "simulation.aggregate_evaluated",
                    "source_repository": "multi_cluster_coordinator",
                    "original_event_id": aggregate.plan_id,
                    "timestamp": created_iso,
                    "sort_time": created_iso,
                    "status": "passed" if aggregate.simulation_passed else "failed",
                    "actor": "SimulationService",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {"simulation_passed": aggregate.simulation_passed},
                })
            else:
                raw_items.append({
                    "stage": LineageLifecycleStage.SIMULATION,
                    "event_type": "simulation.not_recorded",
                    "source_repository": "multi_cluster_coordinator",
                    "original_event_id": None,
                    "timestamp": created_iso,
                    "sort_time": created_iso,
                    "status": "missing_aggregate_simulation",
                    "actor": None,
                    "evidence_availability": EvidenceAvailability.MISSING,
                    "details": {"message": "Dry-run simulation was not executed or not recorded for plan."},
                })

            # 5. AGGREGATE APPROVAL
            if approvals:
                for appr in approvals:
                    appr_ts = format_iso(appr.decided_at or appr.created_at)
                    raw_items.append({
                        "stage": LineageLifecycleStage.APPROVAL,
                        "event_type": f"approval.aggregate_{appr.status.lower()}",
                        "source_repository": "approvals",
                        "original_event_id": appr.approval_id,
                        "timestamp": appr_ts,
                        "sort_time": appr_ts,
                        "status": appr.status,
                        "actor": appr.approver_id or appr.requester_id,
                        "evidence_availability": EvidenceAvailability.RECORDED,
                        "details": {
                            "approval_id": appr.approval_id,
                            "status": appr.status,
                            "reason": appr.reason,
                            "approver_id": appr.approver_id,
                            "decision_comment": appr.decision_comment,
                        },
                    })
                    related_entities.append({
                        "entity_type": "approval",
                        "entity_id": appr.approval_id,
                        "status": appr.status,
                    })
            elif aggregate.requires_approval:
                raw_items.append({
                    "stage": LineageLifecycleStage.APPROVAL,
                    "event_type": "approval.required",
                    "source_repository": "multi_cluster_coordinator",
                    "original_event_id": aggregate.approval_id,
                    "timestamp": created_iso,
                    "sort_time": created_iso,
                    "status": aggregate.approval_status or "awaiting_approval",
                    "actor": None,
                    "evidence_availability": EvidenceAvailability.RECORDED if aggregate.approval_id else EvidenceAvailability.DERIVED,
                    "details": {
                        "approval_id": aggregate.approval_id,
                        "approval_status": aggregate.approval_status,
                    },
                })

            # 6. PER-CLUSTER CHILD ROLLOUTS
            for cluster_name in aggregate.target_clusters:
                c_status = aggregate.cluster_statuses.get(cluster_name)
                child_rollout_id = c_status.rollout_id if c_status else None
                c_updated = format_iso(c_status.updated_at) if c_status else created_iso

                if child_rollout_id:
                    matched_rollout = next((r for r in child_rollouts if r.rollout_id == child_rollout_id), None)
                    if matched_rollout is not None:
                        raw_items.append({
                            "stage": LineageLifecycleStage.ACTUATION,
                            "event_type": "multi_cluster.child_rollout_progressing",
                            "source_repository": "canary_rollouts",
                            "original_event_id": child_rollout_id,
                            "timestamp": format_iso(matched_rollout.updated_at),
                            "sort_time": format_iso(matched_rollout.updated_at),
                            "status": matched_rollout.current_state,
                            "actor": "CanaryRolloutCoordinator",
                            "evidence_availability": EvidenceAvailability.RECORDED,
                            "details": {
                                "cluster": cluster_name,
                                "rollout_id": child_rollout_id,
                                "current_stage": matched_rollout.current_stage,
                                "verified_weight": matched_rollout.verified_weight,
                                "telemetry_status": getattr(c_status, "telemetry_status", None),
                                "sli_evaluations": getattr(c_status, "sli_evaluations", {}),
                            },
                        })
                        related_entities.append({
                            "entity_type": "child_canary_rollout",
                            "entity_id": child_rollout_id,
                            "cluster": cluster_name,
                            "status": matched_rollout.current_state,
                        })
                    else:
                        raw_items.append({
                            "stage": LineageLifecycleStage.ACTUATION,
                            "event_type": "multi_cluster.child_rollout_unlinked",
                            "source_repository": "canary_rollouts",
                            "original_event_id": child_rollout_id,
                            "timestamp": c_updated,
                            "sort_time": c_updated,
                            "status": "unlinked_child_record",
                            "actor": None,
                            "evidence_availability": EvidenceAvailability.MISSING,
                            "details": {
                                "cluster": cluster_name,
                                "rollout_id": child_rollout_id,
                                "message": "Child rollout record could not be found in repository for authenticated tenant.",
                            },
                        })
                        limitations.append(f"Child rollout '{child_rollout_id}' for cluster '{cluster_name}' missing from persistent storage.")
                else:
                    raw_items.append({
                        "stage": LineageLifecycleStage.ACTUATION,
                        "event_type": "multi_cluster.child_rollout_pending",
                        "source_repository": "multi_cluster_coordinator",
                        "original_event_id": None,
                        "timestamp": created_iso,
                        "sort_time": created_iso,
                        "status": "pending",
                        "actor": None,
                        "evidence_availability": EvidenceAvailability.DERIVED,
                        "details": {
                            "cluster": cluster_name,
                            "message": "Rollout not yet initiated on this cluster.",
                        },
                    })

            # 7. AGGREGATE OUTCOME
            if state_str in ("ABORTED", "PARTIAL_FAILURE_ABORTED", "FAILED"):
                raw_items.append({
                    "stage": LineageLifecycleStage.RECOVERY_ROLLBACK,
                    "event_type": "multi_cluster.aborted_or_failed",
                    "source_repository": "multi_cluster_coordinator",
                    "original_event_id": aggregate.plan_id,
                    "timestamp": updated_iso,
                    "sort_time": updated_iso,
                    "status": state_str,
                    "actor": "MultiClusterCanaryCoordinator",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "failure_reason": aggregate.failure_reason,
                    },
                })
            elif state_str == "COMPLETED":
                raw_items.append({
                    "stage": LineageLifecycleStage.ACTUATION,
                    "event_type": "multi_cluster.completed",
                    "source_repository": "multi_cluster_coordinator",
                    "original_event_id": aggregate.plan_id,
                    "timestamp": updated_iso,
                    "sort_time": updated_iso,
                    "status": "COMPLETED",
                    "actor": "MultiClusterCanaryCoordinator",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {"all_clusters_completed": True},
                })

        else:
            # Reconstruct from historical child rollouts / approvals
            first_ts = format_iso(child_rollouts[0].created_at) if child_rollouts else now_iso
            raw_items.append({
                "stage": LineageLifecycleStage.PLAN,
                "event_type": "multi_cluster.plan_reconstructed",
                "source_repository": "canary_rollouts",
                "original_event_id": plan_id,
                "timestamp": first_ts,
                "sort_time": first_ts,
                "status": "historical_reconstructed",
                "actor": "AuditLineageService",
                "evidence_availability": EvidenceAvailability.DERIVED,
                "details": {
                    "child_rollout_count": len(child_rollouts),
                    "clusters": [r.cluster for r in child_rollouts],
                },
            })
            for r in child_rollouts:
                r_ts = format_iso(r.updated_at)
                raw_items.append({
                    "stage": LineageLifecycleStage.ACTUATION,
                    "event_type": "multi_cluster.child_rollout_historical",
                    "source_repository": "canary_rollouts",
                    "original_event_id": r.rollout_id,
                    "timestamp": r_ts,
                    "sort_time": r_ts,
                    "status": r.current_state,
                    "actor": "CanaryRolloutCoordinator",
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "cluster": r.cluster,
                        "rollout_id": r.rollout_id,
                        "verified_weight": r.verified_weight,
                    },
                })
                related_entities.append({
                    "entity_type": "child_canary_rollout",
                    "entity_id": r.rollout_id,
                    "cluster": r.cluster,
                    "status": r.current_state,
                })

            for appr in approvals:
                appr_ts = format_iso(appr.decided_at or appr.created_at)
                raw_items.append({
                    "stage": LineageLifecycleStage.APPROVAL,
                    "event_type": f"approval.historical_{appr.status.lower()}",
                    "source_repository": "approvals",
                    "original_event_id": appr.approval_id,
                    "timestamp": appr_ts,
                    "sort_time": appr_ts,
                    "status": appr.status,
                    "actor": appr.approver_id or appr.requester_id,
                    "evidence_availability": EvidenceAvailability.RECORDED,
                    "details": {
                        "approval_id": appr.approval_id,
                        "status": appr.status,
                        "reason": appr.reason,
                    },
                })
                related_entities.append({
                    "entity_type": "approval",
                    "entity_id": appr.approval_id,
                    "status": appr.status,
                })
            limitations.append("Multi-cluster aggregate is no longer active in memory; reconstructed from persisted child rollouts and approvals.")

        steps, integrity = self._assemble_steps(raw_items)
        recorded_stages = sorted(list({s.stage for s in steps if s.evidence_availability == EvidenceAvailability.RECORDED}))
        missing_stages = sorted(list({s.stage for s in steps if s.evidence_availability in (EvidenceAvailability.MISSING, EvidenceAvailability.UNAVAILABLE)}))

        retrieval_status = LineageRetrievalStatus.COMPLETE if not missing_stages else LineageRetrievalStatus.PARTIAL
        if not steps:
            retrieval_status = LineageRetrievalStatus.EMPTY

        return AuditLineageGraph(
            root_entity_type="multi_cluster_plan",
            root_entity_id=plan_id,
            tenant_id=tenant_id,
            retrieval_status=retrieval_status,
            steps=steps,
            recorded_stages=recorded_stages,
            missing_stages=missing_stages,
            related_entities=related_entities,
            limitations=limitations,
            integrity=integrity,
        )

    # -------------------------------------------------------------------------
    # 4. EXPORT LINEAGE
    # -------------------------------------------------------------------------

    def export_lineage(
        self,
        entity_type: str,
        entity_id: str,
        tenant_id: str,
    ) -> AuditLineageExportPackage:
        """
        Export unified audit lineage for an entity strictly scoped to authenticated tenant.

        1. Validates entity_type against strict allowlist.
        2. Validates entity_id against safe identifier whitelist.
        3. Retrieves authoritative lineage graph.
        4. Normalizes volatile fields in graph to maintain determinism.
        5. Computes SHA-256 manifest over canonical payload bytes.
        6. Returns AuditLineageExportPackage.
        """
        canon_type = normalize_and_validate_export_entity_type(entity_type)
        safe_id = validate_entity_identifier(entity_id)

        if canon_type == "task":
            graph = self.get_task_lineage(safe_id, tenant_id=tenant_id)
        elif canon_type == "canary":
            graph = self.get_canary_lineage(safe_id, tenant_id=tenant_id)
        elif canon_type == "multi-cluster":
            graph = self.get_multi_cluster_lineage(safe_id, tenant_id=tenant_id)
        else:
            raise ValueError(f"Unhandled canonical entity type '{canon_type}'.")

        # Exclude volatile runtime timestamp from export graph payload so repeated
        # exports of unchanged source data produce identical byte streams and hashes.
        graph.generated_at = None

        payload = LineageExportPayload(
            export_schema_version="1.0.0",
            entity_type=canon_type,
            entity_id=safe_id,
            tenant_id=tenant_id,
            lineage_graph=graph,
        )

        canonical_bytes = canonical_json_bytes(payload.model_dump())
        payload_sha256 = hashlib.sha256(canonical_bytes).hexdigest()

        # Optional Ed25519 signing (M9 Phase 6 Slice C)
        signature = None
        signature_algorithm = None
        public_key_id = None

        signing_key, configured_key_id = load_signing_key_from_env()
        if signing_key is not None:
            assert configured_key_id is not None
            signature, signature_algorithm, public_key_id = sign_export_digest(
                payload_sha256,
                signing_key,
                configured_key_id,
            )

        manifest = ExportManifest(
            algorithm="SHA-256",
            canonicalization="canonical_json_v1",
            payload_sha256=payload_sha256,
            signature=signature,
            signature_algorithm=signature_algorithm,
            public_key_id=public_key_id,
        )

        return AuditLineageExportPackage(
            export_schema_version="1.0.0",
            exported_at=datetime.now(timezone.utc).isoformat(),
            manifest=manifest,
            payload=payload,
        )
