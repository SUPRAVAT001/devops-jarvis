"""
Signed Audit Lineage and Cryptographic Verification for Host Operations (M10.1D).

Integrates with the existing Ed25519 signing architecture in src/jarvis/audit/signing.py.
Enforces deterministic JSON canonicalization, cryptographic signing of host operational evidence,
tamper detection, key-identifier validation, and binding to execution requests.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
import hashlib
import json
import logging
from typing import Any
from cryptography.hazmat.primitives.asymmetric import ed25519
from pydantic import BaseModel, Field

from jarvis.audit.signing import (
    DEFAULT_PUBLIC_KEY_ID,
    DEFAULT_SIGNATURE_ALGORITHM,
    compute_signing_input,
    sign_export_digest,
    validate_public_key_id,
    verify_ed25519_signature,
)
from jarvis.host.pre_dispatch import PreDispatchContractRequest

logger = logging.getLogger("jarvis.host.audit")

HOST_AUDIT_SCHEMA_VERSION = "jarvis-host-audit-v1"

_REQUIRED_HOST_AUDIT_FIELDS = frozenset({
    "schema_version",
    "timestamp",
    "task_id",
    "action_id",
    "action_type",
    "service_name",
    "tenant_id",
    "principal",
    "resolved_host",
    "risk_assessment",
    "policy_decision",
    "authorization_decision",
    "actuation_gate",
    "pre_dispatch_status",
})


class HostAuditVerificationStatus(StrEnum):
    """Specific status outcomes for host audit signature verification."""

    VALID = "VALID"
    SIGNATURE_INVALID = "SIGNATURE_INVALID"
    PAYLOAD_TAMPERED = "PAYLOAD_TAMPERED"
    MISSING_REQUIRED_FIELDS = "MISSING_REQUIRED_FIELDS"
    UNSUPPORTED_ALGORITHM = "UNSUPPORTED_ALGORITHM"
    KEY_ID_MISMATCH = "KEY_ID_MISMATCH"
    VERSION_MISMATCH = "VERSION_MISMATCH"
    IDENTITY_MISMATCH = "IDENTITY_MISMATCH"


def _canonical_json_default(obj: Any) -> Any:
    if isinstance(obj, datetime):
        return obj.isoformat()
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def canonicalize_host_audit_payload(payload: dict[str, Any]) -> tuple[bytes, str]:
    """
    Produce unambiguous deterministic canonical JSON bytes and SHA-256 digest.

    Uses UTF-8 encoded, sorted keys with no trailing spaces, ensuring exact reproducibility.
    Returns:
        (canonical_bytes, sha256_hex)
    """
    canonical_json = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        default=_canonical_json_default,
    )
    canonical_bytes = canonical_json.encode("utf-8")
    payload_sha256 = hashlib.sha256(canonical_bytes).hexdigest().lower()
    return canonical_bytes, payload_sha256


class HostAuditSignatureEnvelope(BaseModel):
    """Cryptographic envelope encapsulating host audit payload and Ed25519 signature."""

    payload: dict[str, Any] = Field(..., description="Canonical host audit lineage dictionary.")
    payload_sha256: str = Field(..., min_length=64, max_length=64, description="Hex SHA-256 digest of payload.")
    signature_algorithm: str = Field(
        default=DEFAULT_SIGNATURE_ALGORITHM,
        description="Signature algorithm (ed25519).",
    )
    public_key_id: str = Field(..., description="Identifier of the key used to sign.")
    signature: str = Field(..., min_length=128, max_length=128, description="128-hex character signature.")
    signed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp when signature was generated.",
    )


class HostAuditVerificationResult(BaseModel):
    """Result of host audit lineage cryptographic verification."""

    is_valid: bool = Field(..., description="Whether signature and all bindings are cryptographically valid.")
    status: HostAuditVerificationStatus = Field(..., description="Classification outcome of verification.")
    reasons: list[str] = Field(default_factory=list, description="Explanatory notes on verification outcome.")
    verified_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp of verification evaluation.",
    )


class HostAuditLineageSigner:
    """Signs host audit lineage evidence using Ed25519."""

    @staticmethod
    def sign(
        payload: dict[str, Any],
        private_key: ed25519.Ed25519PrivateKey,
        public_key_id: str = DEFAULT_PUBLIC_KEY_ID,
    ) -> HostAuditSignatureEnvelope:
        """
        Sign a host audit lineage payload.

        Raises:
            ValueError: If required security fields are missing.
        """
        # Validate required fields
        missing = _REQUIRED_HOST_AUDIT_FIELDS - set(payload.keys())
        if missing:
            raise ValueError(f"Host audit payload is missing required fields: {sorted(missing)}")

        if payload.get("schema_version") != HOST_AUDIT_SCHEMA_VERSION:
            raise ValueError(
                f"Unsupported schema_version '{payload.get('schema_version')}'; expected '{HOST_AUDIT_SCHEMA_VERSION}'."
            )

        safe_key_id = validate_public_key_id(public_key_id)
        _, payload_sha256 = canonicalize_host_audit_payload(payload)

        sig_hex, sig_algo, key_id = sign_export_digest(
            payload_sha256=payload_sha256,
            private_key=private_key,
            public_key_id=safe_key_id,
        )

        return HostAuditSignatureEnvelope(
            payload=payload,
            payload_sha256=payload_sha256,
            signature_algorithm=sig_algo,
            public_key_id=key_id,
            signature=sig_hex,
            signed_at=datetime.now(timezone.utc),
        )


class HostAuditLineageVerifier:
    """Verifies cryptographic integrity and identity bindings of signed host audit envelopes."""

    @staticmethod
    def verify(
        envelope: HostAuditSignatureEnvelope,
        trusted_public_key: Any,
        expected_key_id: str | None = None,
        expected_request: PreDispatchContractRequest | None = None,
    ) -> HostAuditVerificationResult:
        reasons: list[str] = []

        # 1. Algorithm check
        if envelope.signature_algorithm != DEFAULT_SIGNATURE_ALGORITHM:
            reasons.append(
                f"Unsupported signature algorithm '{envelope.signature_algorithm}' (expected '{DEFAULT_SIGNATURE_ALGORITHM}')."
            )
            return HostAuditVerificationResult(
                is_valid=False,
                status=HostAuditVerificationStatus.UNSUPPORTED_ALGORITHM,
                reasons=reasons,
            )

        # 2. Key ID check
        if expected_key_id is not None:
            if envelope.public_key_id != expected_key_id:
                reasons.append(
                    f"Public key identifier '{envelope.public_key_id}' does not match expected '{expected_key_id}'."
                )
                return HostAuditVerificationResult(
                    is_valid=False,
                    status=HostAuditVerificationStatus.KEY_ID_MISMATCH,
                    reasons=reasons,
                )

        # 3. Schema version check
        schema_version = envelope.payload.get("schema_version")
        if schema_version != HOST_AUDIT_SCHEMA_VERSION:
            reasons.append(
                f"Payload schema_version '{schema_version}' does not match expected '{HOST_AUDIT_SCHEMA_VERSION}'."
            )
            return HostAuditVerificationResult(
                is_valid=False,
                status=HostAuditVerificationStatus.VERSION_MISMATCH,
                reasons=reasons,
            )

        # 4. Required fields completeness
        missing = _REQUIRED_HOST_AUDIT_FIELDS - set(envelope.payload.keys())
        if missing:
            reasons.append(f"Payload is missing required fields: {sorted(missing)}")
            return HostAuditVerificationResult(
                is_valid=False,
                status=HostAuditVerificationStatus.MISSING_REQUIRED_FIELDS,
                reasons=reasons,
            )

        # 5. Tamper detection / checksum validation
        _, recomputed_sha256 = canonicalize_host_audit_payload(envelope.payload)
        if recomputed_sha256 != envelope.payload_sha256.lower():
            reasons.append(
                f"Payload checksum mismatch: declared '{envelope.payload_sha256}', "
                f"recomputed '{recomputed_sha256}'. Payload has been altered."
            )
            return HostAuditVerificationResult(
                is_valid=False,
                status=HostAuditVerificationStatus.PAYLOAD_TAMPERED,
                reasons=reasons,
            )

        # 6. Cryptographic Ed25519 signature verification
        is_sig_valid = verify_ed25519_signature(
            payload_sha256=envelope.payload_sha256,
            public_key_id=envelope.public_key_id,
            signature_hex=envelope.signature,
            trusted_public_key=trusted_public_key,
        )
        if not is_sig_valid:
            reasons.append("Cryptographic signature verification failed against trusted public key.")
            return HostAuditVerificationResult(
                is_valid=False,
                status=HostAuditVerificationStatus.SIGNATURE_INVALID,
                reasons=reasons,
            )

        # 7. Request and governance binding
        if expected_request is not None:
            p = envelope.payload
            binding_mismatches: list[str] = []

            if p.get("task_id") != expected_request.task_id:
                binding_mismatches.append(f"task_id '{p.get('task_id')}' != '{expected_request.task_id}'")
            if p.get("action_id") != expected_request.action.action_id:
                binding_mismatches.append(f"action_id '{p.get('action_id')}' != '{expected_request.action.action_id}'")
            if p.get("tenant_id") != expected_request.principal.tenant_id:
                binding_mismatches.append(f"tenant_id '{p.get('tenant_id')}' != '{expected_request.principal.tenant_id}'")

            resolved_host = p.get("resolved_host") or {}
            if resolved_host.get("host_id") != expected_request.action.host_id:
                binding_mismatches.append(f"host_id '{resolved_host.get('host_id')}' != '{expected_request.action.host_id}'")

            if expected_request.approval_id:
                appr = p.get("approval") or {}
                if appr.get("approval_id") != expected_request.approval_id:
                    binding_mismatches.append(f"approval_id '{appr.get('approval_id')}' != '{expected_request.approval_id}'")

            if binding_mismatches:
                reasons.append(f"Audit record identity binding failed: {', '.join(binding_mismatches)}.")
                return HostAuditVerificationResult(
                    is_valid=False,
                    status=HostAuditVerificationStatus.IDENTITY_MISMATCH,
                    reasons=reasons,
                )

        reasons.append("Signature, canonical checksum, and identity bindings verified successfully.")
        return HostAuditVerificationResult(
            is_valid=True,
            status=HostAuditVerificationStatus.VALID,
            reasons=reasons,
        )
