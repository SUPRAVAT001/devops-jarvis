"""
Incident Memory and Post-Incident Learning Domain Models for DevOps Jarvis (M4 Phase 2).

Defines typed, immutable domain models for:
- Incident timeline entries (structured, append-only, tenant-isolated)
- Incident evidence snapshots (references, fingerprints, summaries)
- Remediation outcome records (tracking proposal -> approval -> execution -> verification -> final outcome)
- Post-incident learning records (symptoms, root cause, remediation efficacy, lessons, recurrence indicators)
- Deterministic incident signatures / fingerprints
- Structured similarity and historical advisory models
- Operator feedback records

CORE INVARIANTS:
1. Memory != Execution: Memory records historical facts and advisory knowledge.
2. Memory != Authorization: Memory NEVER directly authorizes operations, executes commands,
   or bypasses Risk, Policy, Approval, Simulation, or ExecutionController.
3. Historical data is strictly ADVISORY and must be marked as untrusted context.
4. Tenant isolation is enforced across all memory entities.
5. Credentials and secrets are strictly excluded from memory models.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
import hashlib
import json
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


class IncidentTimelineEventType(StrEnum):
    """Authoritative event types for the structured incident timeline."""

    INCIDENT_CREATED = "incident_created"
    EVIDENCE_ATTACHED = "evidence_attached"
    CORRELATION_UPDATED = "correlation_updated"
    RCA_STARTED = "rca_started"
    RCA_COMPLETED = "rca_completed"
    ROOT_CAUSE_IDENTIFIED = "root_cause_identified"
    REMEDIATION_PROPOSED = "remediation_proposed"
    RISK_ASSESSED = "risk_assessed"
    POLICY_CHECKED = "policy_checked"
    APPROVAL_REQUESTED = "approval_requested"
    APPROVAL_GRANTED = "approval_granted"
    APPROVAL_REJECTED = "approval_rejected"
    SIMULATION_STARTED = "simulation_started"
    EXECUTION_STARTED = "execution_started"
    EXECUTION_COMPLETED = "execution_completed"
    VERIFICATION_STARTED = "verification_started"
    VERIFICATION_COMPLETED = "verification_completed"
    ROLLBACK_STARTED = "rollback_started"
    ROLLBACK_COMPLETED = "rollback_completed"
    INCIDENT_RESOLVED = "incident_resolved"
    LEARNING_RECORDED = "learning_recorded"
    OPERATOR_FEEDBACK_RECORDED = "operator_feedback_recorded"
    STATUS_CHANGED = "status_changed"
    RECURRENCE_DETECTED = "recurrence_detected"


def compute_incident_signature(
    *,
    tenant_id: str,
    environment: str,
    service: str | None = None,
    workload: str | None = None,
    namespace: str | None = None,
    fault_category: str | None = None,
    symptoms: list[str] | dict[str, Any] | None = None,
    topology: list[str] | None = None,
) -> tuple[str, str]:
    """
    Computes a deterministic, explainable incident signature (fingerprint).

    Uses canonical JSON serialization and SHA-256 cryptographic hashing over
    stable infrastructure and symptom attributes.

    Returns:
        tuple[str, str]: (signature_hash, human_readable_summary)
    """
    norm_symptoms: list[str] = []
    if isinstance(symptoms, list):
        norm_symptoms = sorted(str(s).strip().lower() for s in symptoms if s)
    elif isinstance(symptoms, dict):
        norm_symptoms = sorted(f"{k.strip().lower()}={str(v).strip().lower()}" for k, v in symptoms.items() if k)

    norm_topology = sorted(str(t).strip().lower() for t in (topology or []) if t)

    canonical_data = {
        "tenant_id": (tenant_id or "").strip().lower(),
        "environment": (environment or "").strip().lower(),
        "service": (service or "").strip().lower(),
        "workload": (workload or "").strip().lower(),
        "namespace": (namespace or "").strip().lower(),
        "fault_category": (fault_category or "").strip().upper(),
        "symptoms": norm_symptoms,
        "topology": norm_topology,
    }

    serialized = json.dumps(canonical_data, sort_keys=True, separators=(",", ":"))
    sig_hash = hashlib.sha256(serialized.encode("utf-8")).hexdigest()

    # Human-readable descriptor
    svc_desc = service or workload or namespace or "system"
    fault_desc = fault_category or "INCIDENT"
    env_desc = environment or "env"
    human_summary = f"{env_desc}:{svc_desc}:{fault_desc}:{sig_hash[:8]}"

    return sig_hash, human_summary


class IncidentTimelineEntry(BaseModel):
    """
    A single immutable transition or observation in the structured incident timeline.
    """

    model_config = ConfigDict(extra="forbid")

    timeline_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this timeline entry.",
    )
    incident_id: str = Field(
        ...,
        description="Target incident identifier.",
    )
    tenant_id: str = Field(
        ...,
        description="Authoritative tenant isolation boundary.",
    )
    event_type: IncidentTimelineEventType = Field(
        ...,
        description="Structured timeline event classification.",
    )
    source: str = Field(
        ...,
        description="Component or actor emitting this timeline event.",
    )
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when the event occurred in UTC.",
    )
    correlation_id: str | None = Field(
        default=None,
        description="Optional correlation identifier linking to broader task or trace.",
    )
    causation_id: str | None = Field(
        default=None,
        description="Optional causal parent event identifier.",
    )
    task_id: str | None = Field(
        default=None,
        description="Optional linked M1 task ID.",
    )
    proposal_id: str | None = Field(
        default=None,
        description="Optional linked remediation proposal ID.",
    )
    rca_analysis_id: str | None = Field(
        default=None,
        description="Optional linked RCA analysis ID.",
    )
    payload: dict[str, Any] = Field(
        default_factory=dict,
        description="Sanitized, credential-free structured details.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Persistence timestamp in UTC.",
    )

    @field_validator("timestamp", "created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class EvidenceSnapshotItem(BaseModel):
    """
    Lightweight, summarized reference to an operational evidence item.
    Avoids duplicating massive telemetry payloads into long-term memory records.
    """

    model_config = ConfigDict(extra="forbid")

    event_id: str
    event_type: str
    source: str
    timestamp: str
    summary: str
    relevance_score: float = 1.0
    role: str = "supporting"
    fingerprint: str = ""


class IncidentEvidenceSnapshot(BaseModel):
    """
    Durable snapshot of the evidence set that materially informed an incident diagnosis.
    """

    model_config = ConfigDict(extra="forbid")

    snapshot_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this evidence snapshot.",
    )
    incident_id: str
    tenant_id: str
    fingerprint: str = Field(
        ...,
        description="Cryptographic hash summarizing the evidence item set.",
    )
    item_count: int = Field(default=0, ge=0)
    evidence_items: list[EvidenceSnapshotItem] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class RemediationOutcomeRecord(BaseModel):
    """
    Complete lifecycle tracking of a remediation proposal:
    What was proposed -> what was authorized -> what was simulated -> what was executed -> what happened after.
    """

    model_config = ConfigDict(extra="forbid")

    outcome_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this remediation outcome record.",
    )
    tenant_id: str
    incident_id: str
    proposal_id: str
    rca_analysis_id: str | None = None
    action_type: str
    target_service: str
    target_workload: str | None = None
    target_environment: str = "production"
    target_namespace: str | None = None
    target_cluster_id: str | None = None
    proposed_intent: dict[str, Any] | None = None
    risk_level: str | None = None
    risk_assessment: dict[str, Any] | None = None
    policy_status: str | None = None
    policy_evaluation: dict[str, Any] | None = None
    requires_approval: bool = False
    approval_status: str | None = None  # approved, rejected, expired, bypassed
    simulation_passed: bool | None = None
    simulation_result: dict[str, Any] | None = None
    task_id: str | None = None
    execution_status: str | None = None  # succeeded, failed, skipped
    execution_result: dict[str, Any] | None = None
    verification_status: str | None = None  # verified_healthy, verified_unhealthy, timed_out
    verification_result: dict[str, Any] | None = None
    rollback_occurred: bool = False
    rollback_result: dict[str, Any] | None = None
    final_outcome: str = "PROPOSED"  # SUCCEEDED, FAILED, REJECTED, ROLLED_BACK, AWAITING_APPROVAL, EXPIRED
    recovery_duration_seconds: float | None = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at", "updated_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class PostIncidentLearningRecord(BaseModel):
    """
    First-class organizational memory record synthesized upon incident resolution.
    Captures symptoms, root cause, remediation effectiveness, and prevention lessons.
    """

    model_config = ConfigDict(extra="forbid")

    learning_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this post-incident learning record.",
    )
    tenant_id: str
    incident_id: str
    incident_signature: str
    signature_summary: str
    environment: str = "production"
    cluster_id: str = "minikube"
    namespace: str | None = None
    service: str | None = None
    workload: str | None = None
    fault_category: str | None = None
    symptoms: list[str] = Field(default_factory=list)
    evidence_summary: list[str] = Field(default_factory=list)
    root_cause_summary: str | None = None
    contributing_factors: list[str] = Field(default_factory=list)
    successful_remediations: list[dict[str, Any]] = Field(default_factory=list)
    unsuccessful_remediations: list[dict[str, Any]] = Field(default_factory=list)
    final_remediation_outcome: str | None = None
    verification_result: str | None = None
    rollback_required: bool = False
    recovery_duration_seconds: float | None = None
    operator_interventions: list[str] = Field(default_factory=list)
    lessons_learned: list[str] = Field(default_factory=list)
    prevention_recommendations: list[str] = Field(default_factory=list)
    is_recurrence: bool = False
    recurrence_count: int = 0
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at", "updated_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class OperatorFeedback(BaseModel):
    """
    Structured, auditable human operator feedback on an incident or diagnosis.
    """

    model_config = ConfigDict(extra="forbid")

    feedback_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this feedback entry.",
    )
    tenant_id: str
    incident_id: str
    user_id: str
    feedback_type: str = Field(
        ...,
        description="Classification (root_cause_confirmed, root_cause_rejected, remediation_accepted, remediation_rejected, lesson_added, classification_corrected).",
    )
    root_cause_accurate: bool | None = None
    remediation_effective: bool | None = None
    corrected_root_cause: str | None = None
    corrected_fault_category: str | None = None
    lesson: str | None = None
    comments: str | None = None
    metadata_json: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class SimilarityReason(BaseModel):
    """Deterministic reason why two incidents are considered similar."""

    model_config = ConfigDict(extra="forbid")

    dimension: str  # workload, service, fault_category, namespace, environment, symptoms
    description: str
    weight: float


class SimilarIncidentMatch(BaseModel):
    """
    A historically similar incident match with explainable scoring.
    """

    model_config = ConfigDict(extra="forbid")

    incident_id: str
    tenant_id: str
    incident_signature: str
    similarity_score: float = Field(..., ge=0.0, le=1.0)
    reasons: list[SimilarityReason] = Field(default_factory=list)
    title: str
    environment: str
    service: str | None = None
    workload: str | None = None
    fault_category: str | None = None
    root_cause_summary: str | None = None
    successful_action: str | None = None
    outcome: str | None = None
    recovery_duration_seconds: float | None = None
    resolved_at: str | None = None
    is_probable_recurrence: bool = False


class HistoricalIncidentAdvisory(BaseModel):
    """
    Bounded, advisory context package passed into RCA from organizational memory.
    Clearly partitions historical reference data from current evidence.
    """

    model_config = ConfigDict(extra="forbid")

    matches: list[SimilarIncidentMatch] = Field(default_factory=list)
    is_probable_recurrence: bool = False
    recurrence_count: int = 0
    common_root_causes: list[str] = Field(default_factory=list)
    proven_remediations: list[str] = Field(default_factory=list)
    disproven_remediations: list[str] = Field(default_factory=list)
    advisory_notice: str = (
        "ADVISORY ONLY: Historical records do NOT authorize actions or determine current root cause. "
        "Current evidence remains the sole source of truth."
    )
