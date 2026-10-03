"""
Recovery and Closed-Loop Self-Healing Domain Models for DevOps Jarvis (M2 Phase 5).

Defines typed, immutable domain models for post-remediation observation,
deterministic recovery evaluation, recurrence fingerprinting, and flapping protection.
"""

from datetime import datetime, timezone
from enum import StrEnum
import hashlib
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field


class RecoveryStatus(StrEnum):
    """Deterministic states for post-remediation recovery observation."""

    OBSERVING = "observing"
    RECOVERING = "recovering"
    RECOVERED = "recovered"
    STILL_FAILING = "still_failing"
    RECURRENCE_DETECTED = "recurrence_detected"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"
    ESCALATED = "escalated"


class RecoverySignalType(StrEnum):
    """Types of telemetry verification signals evaluated during the recovery window."""

    WORKLOAD_READY = "workload_ready"
    PODS_HEALTHY = "pods_healthy"
    NO_RESTART_INCREMENT = "no_restart_increment"
    NO_ERROR_LOGS = "no_error_logs"
    NO_WARNING_EVENTS = "no_warning_events"
    NO_FAULT_SIGNATURE = "no_fault_signature"


def compute_recurrence_fingerprint(
    *,
    tenant_id: str,
    environment: str,
    namespace: str | None,
    service: str | None,
    workload: str | None,
    fault_category: str | None = None,
    trigger_signature: str | None = None,
) -> str:
    """
    Computes a stable, deterministic recurrence fingerprint for an incident/fault signature.

    If an equivalent fault recurs for the same workload and category within
    the observation or cooldown window, it matches this fingerprint.
    """
    canonical = (
        f"{tenant_id.strip().lower()}:"
        f"{environment.strip().lower()}:"
        f"{(namespace or '').strip().lower()}:"
        f"{(service or '').strip().lower()}:"
        f"{(workload or '').strip().lower()}:"
        f"{(fault_category or '').strip().lower()}:"
        f"{(trigger_signature or '').strip().lower()}"
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


class RecoveryObservation(BaseModel):
    """
    Durable post-remediation observation state.

    Remembers complete pre-remediation and post-remediation telemetry evidence,
    attempt tracking, recurrence fingerprint, and observation deadlines across
    process restarts.
    """

    model_config = ConfigDict(extra="forbid")

    observation_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this recovery observation cycle.",
    )
    incident_id: str = Field(
        ...,
        description="Target incident under post-remediation observation.",
    )
    tenant_id: str = Field(
        ...,
        description="Tenant isolation boundary.",
    )
    proposal_id: str = Field(
        ...,
        description="Originating RemediationProposal identifier.",
    )
    task_id: str = Field(
        ...,
        description="Executed M1 control plane Task identifier.",
    )
    status: RecoveryStatus = Field(
        default=RecoveryStatus.OBSERVING,
        description="Current recovery observation status.",
    )
    attempt_number: int = Field(
        default=1,
        ge=1,
        description="Remediation attempt number (1-indexed).",
    )
    max_attempts: int = Field(
        default=3,
        ge=1,
        description="Maximum permitted remediation attempts before escalation.",
    )
    observation_window_seconds: int = Field(
        default=300,
        ge=1,
        description="Configured observation window duration in seconds.",
    )
    cooldown_seconds: int = Field(
        default=60,
        ge=0,
        description="Cooldown duration before subsequent autonomous attempts are permitted.",
    )
    started_at: datetime = Field(
        ...,
        description="Timestamp when post-remediation observation began.",
    )
    deadline: datetime = Field(
        ...,
        description="Timestamp when sustained recovery window elapses.",
    )
    cooldown_deadline: datetime | None = Field(
        default=None,
        description="Timestamp before which new autonomous remediations are blocked.",
    )
    recurrence_fingerprint: str = Field(
        ...,
        description="Deterministic fingerprint used for recurrence detection.",
    )
    expected_recovery_signals: list[str] = Field(
        default_factory=list,
        description="Expected telemetry conditions to verify sustained recovery.",
    )
    baseline_evidence: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Pre-remediation evidence snapshot for differential analysis.",
    )
    post_remediation_evidence: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Telemetry collected during the observation window.",
    )
    last_evaluated_at: datetime | None = Field(
        default=None,
        description="Timestamp of the most recent recovery evaluation.",
    )
    evaluation_summary: str | None = Field(
        default=None,
        description="Human-readable summary of the last recovery evaluation.",
    )
    escalation_reason: str | None = Field(
        default=None,
        description="Reason why the incident was escalated if recovery failed.",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Arbitrary structured context and metrics.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Creation timestamp.",
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Last update timestamp.",
    )


class RecoveryEvaluationResult(BaseModel):
    """Structured deterministic outcome of a recovery evaluation pass."""

    model_config = ConfigDict(extra="forbid")

    observation_id: str
    incident_id: str
    tenant_id: str
    status: RecoveryStatus
    elapsed_seconds: float
    remaining_seconds: float
    is_window_elapsed: bool
    is_recovered: bool
    is_recurrence: bool
    is_escalated: bool
    signals_verified: list[str] = Field(default_factory=list)
    signals_failed: list[str] = Field(default_factory=list)
    summary: str
    evaluated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
