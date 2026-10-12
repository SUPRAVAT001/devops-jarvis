"""
M3 Phase 4 — Control Loop Event Types and Envelope.

Defines all typed control-loop events and the durable ControlLoopEvent envelope.

Security invariants:
- Payload MUST NOT contain credentials, secrets, or kubeconfig data.
- Payload MUST be schema-validated before persistence.
- event_type MUST be a member of ControlLoopEventType (no arbitrary strings).
- causation_id links events to their parent event for full audit chain reconstruction.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from enum import IntEnum, StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field, field_validator, model_validator


# ---------------------------------------------------------------------------
# Typed Event Types — authoritative control-loop vocabulary
# ---------------------------------------------------------------------------


class ControlLoopEventType(StrEnum):
    """Typed vocabulary for all internal control-loop events.

    Do NOT add arbitrary event types.  Any new type must correspond to a
    concrete stage in the SRE control loop and must have a handler in the
    ControlLoopWorker.
    """

    # Ingestion
    OPERATIONAL_EVENT_RECEIVED = "OPERATIONAL_EVENT_RECEIVED"

    # Incident lifecycle
    INCIDENT_CREATED = "INCIDENT_CREATED"
    INCIDENT_UPDATED = "INCIDENT_UPDATED"

    # Diagnosis
    RCA_REQUESTED = "RCA_REQUESTED"
    RCA_COMPLETED = "RCA_COMPLETED"
    RCA_FAILED = "RCA_FAILED"

    # Remediation proposal
    REMEDIATION_PROPOSED = "REMEDIATION_PROPOSED"
    REMEDIATION_REJECTED = "REMEDIATION_REJECTED"
    REMEDIATION_UNSUPPORTED = "REMEDIATION_UNSUPPORTED"

    # Routing
    ROUTING_EVALUATED = "ROUTING_EVALUATED"

    # Risk & Policy
    RISK_ASSESSED = "RISK_ASSESSED"
    POLICY_EVALUATED = "POLICY_EVALUATED"

    # Approval
    APPROVAL_REQUIRED = "APPROVAL_REQUIRED"
    APPROVAL_GRANTED = "APPROVAL_GRANTED"
    APPROVAL_REJECTED = "APPROVAL_REJECTED"

    # Simulation
    SIMULATION_COMPLETED = "SIMULATION_COMPLETED"
    SIMULATION_FAILED = "SIMULATION_FAILED"

    # Execution
    EXECUTION_STARTED = "EXECUTION_STARTED"
    EXECUTION_COMPLETED = "EXECUTION_COMPLETED"
    EXECUTION_FAILED = "EXECUTION_FAILED"

    # Verification
    VERIFICATION_COMPLETED = "VERIFICATION_COMPLETED"
    VERIFICATION_FAILED = "VERIFICATION_FAILED"

    # Recovery & feedback
    RECOVERY_OBSERVED = "RECOVERY_OBSERVED"
    FAILOVER_COMPLETED = "FAILOVER_COMPLETED"
    FAILOVER_FAILED = "FAILOVER_FAILED"

    # Terminal feedback signals (close the loop)
    EXECUTION_SUCCEEDED = "EXECUTION_SUCCEEDED"
    RECOVERY_SUCCEEDED = "RECOVERY_SUCCEEDED"
    RECOVERY_FAILED = "RECOVERY_FAILED"
    FAILOVER_SUCCEEDED = "FAILOVER_SUCCEEDED"

    # Administrative
    LOOP_PROTECTION_TRIGGERED = "LOOP_PROTECTION_TRIGGERED"
    DEAD_LETTERED = "DEAD_LETTERED"

    # M4 Phase 3 — Health Intelligence
    HEALTH_SCAN_REQUESTED = "HEALTH_SCAN_REQUESTED"
    HEALTH_FINDING_DETECTED = "HEALTH_FINDING_DETECTED"
    DRIFT_FINDING_DETECTED = "DRIFT_FINDING_DETECTED"

    # M6 Phase 3 — Post-Change Learning & Observation
    POST_CHANGE_OBSERVATION_SCHEDULED = "POST_CHANGE_OBSERVATION_SCHEDULED"
    POST_CHANGE_HORIZON_EVALUATED = "POST_CHANGE_HORIZON_EVALUATED"

    # M7 Phase 3 — Governed Progressive Delivery & Rollout Orchestration
    CANARY_OBSERVATION_SCHEDULED = "CANARY_OBSERVATION_SCHEDULED"
    CANARY_STAGE_EVALUATED = "CANARY_STAGE_EVALUATED"
    CANARY_RECOVERY_REQUESTED = "CANARY_RECOVERY_REQUESTED"
    CANARY_ROLLOUT_COMPLETED = "CANARY_ROLLOUT_COMPLETED"
    CANARY_ROLLOUT_ABORTED = "CANARY_ROLLOUT_ABORTED"



class ControlLoopEventStatus(StrEnum):
    """Lifecycle status of a single ControlLoopEvent in the durable queue."""

    PENDING = "PENDING"
    CLAIMED = "CLAIMED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    DEAD_LETTERED = "DEAD_LETTERED"


# ---------------------------------------------------------------------------
# Event Priority — Capability 8
# ---------------------------------------------------------------------------


class EventPriority(IntEnum):
    """Scheduling priority for control-loop events.

    Priority affects scheduling order ONLY:
    CRITICAL (0) > HIGH (1) > MEDIUM (2) > LOW (3)

    M4 Invariant: Priority MUST NOT bypass:
    - RiskEngine
    - PolicyEngine
    - Approval
    - Simulation
    - ExecutionController
    """

    CRITICAL = 0
    HIGH = 1
    MEDIUM = 2
    LOW = 3


def default_priority_for_type(event_type: ControlLoopEventType) -> EventPriority:
    """Return deterministic default priority based on event category."""
    if event_type in {
        ControlLoopEventType.FAILOVER_FAILED,
        ControlLoopEventType.LOOP_PROTECTION_TRIGGERED,
        ControlLoopEventType.RECOVERY_FAILED,
        ControlLoopEventType.EXECUTION_FAILED,
    }:
        return EventPriority.CRITICAL
    if event_type in {
        ControlLoopEventType.INCIDENT_CREATED,
        ControlLoopEventType.EXECUTION_STARTED,
        ControlLoopEventType.APPROVAL_REQUIRED,
        ControlLoopEventType.APPROVAL_GRANTED,
        ControlLoopEventType.FAILOVER_COMPLETED,
        ControlLoopEventType.FAILOVER_SUCCEEDED,
    }:
        return EventPriority.HIGH
    if event_type in {
        ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED,
        ControlLoopEventType.RCA_COMPLETED,
        ControlLoopEventType.REMEDIATION_PROPOSED,
        ControlLoopEventType.SIMULATION_COMPLETED,
        ControlLoopEventType.EXECUTION_COMPLETED,
        ControlLoopEventType.EXECUTION_SUCCEEDED,
        ControlLoopEventType.VERIFICATION_COMPLETED,
        ControlLoopEventType.RECOVERY_OBSERVED,
        ControlLoopEventType.RECOVERY_SUCCEEDED,
        # Health findings with critical/error severity are promoted to HIGH
        ControlLoopEventType.HEALTH_FINDING_DETECTED,
        ControlLoopEventType.DRIFT_FINDING_DETECTED,
    }:
        return EventPriority.MEDIUM
    if event_type in {
        ControlLoopEventType.HEALTH_SCAN_REQUESTED,
    }:
        return EventPriority.LOW
    return EventPriority.LOW


# ---------------------------------------------------------------------------
# Forbidden payload patterns — security scan for credential/injection content
# ---------------------------------------------------------------------------

_FORBIDDEN_PAYLOAD_PATTERNS: list[re.Pattern[str]] = [
    re.compile(r"password", re.IGNORECASE),
    re.compile(r"secret", re.IGNORECASE),
    re.compile(r"token\s*[:=]", re.IGNORECASE),
    re.compile(r"kubeconfig", re.IGNORECASE),
    re.compile(r"private[-_]?key", re.IGNORECASE),
    re.compile(r"aws[-_]secret", re.IGNORECASE),
    re.compile(r"api[-_]?key\s*[:=]", re.IGNORECASE),
    re.compile(r"\beval\b", re.IGNORECASE),
    re.compile(r"\bexec\b.*\bshell\b", re.IGNORECASE),
]

_FORBIDDEN_PAYLOAD_KEYS: frozenset[str] = frozenset(
    {
        "password",
        "secret",
        "token",
        "api_key",
        "kubeconfig",
        "private_key",
        "aws_secret_access_key",
        "credential",
        "credentials",
        "auth_token",
        "bearer_token",
    }
)


def _scan_payload_for_forbidden_content(payload: dict[str, Any]) -> None:
    """Scan event payload for forbidden credential/injection content.

    Raises ValueError if any forbidden key or value pattern is found.
    This is a defence-in-depth measure; credentials must never enter the queue.
    """
    for key in payload:
        if key.lower() in _FORBIDDEN_PAYLOAD_KEYS:
            raise ValueError(
                f"Forbidden key in control-loop event payload: '{key}'. "
                "Credentials and secrets must never be stored in event payloads."
            )

    payload_str = str(payload)
    for pattern in _FORBIDDEN_PAYLOAD_PATTERNS:
        if pattern.search(payload_str):
            raise ValueError(
                f"Forbidden content pattern detected in event payload: {pattern.pattern!r}. "
                "Credentials, secrets, and injection patterns are prohibited."
            )


# ---------------------------------------------------------------------------
# ControlLoopEvent — durable event envelope
# ---------------------------------------------------------------------------


class ControlLoopEvent(BaseModel):
    """Durable, typed event envelope for the continuous SRE control loop.

    Every transition in the control loop is represented as a ControlLoopEvent.
    Events are persisted in PostgreSQL via the OperationalWorkQueue before
    processing begins, ensuring durability and crash-recovery.

    Security invariants:
    - payload MUST NOT contain credentials, secrets, or kubeconfig data.
    - event_type MUST be a ControlLoopEventType member.
    - tenant_id MUST be present and non-empty.
    - schema_version enables forward-compatible evolution.
    """

    event_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Globally unique event identifier.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Owning tenant — strict isolation boundary.",
    )
    event_type: ControlLoopEventType = Field(
        ...,
        description="Typed control-loop event kind.",
    )
    aggregate_id: str = Field(
        ...,
        min_length=1,
        description="Primary entity this event concerns (incident_id, task_id, etc.).",
    )
    correlation_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Links all events in one end-to-end control-loop execution.",
    )
    causation_id: str | None = Field(
        default=None,
        description="event_id of the event that directly caused this one.",
    )
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC creation timestamp.",
    )
    schema_version: int = Field(
        default=1,
        description="Schema version for forward-compatible deserialization.",
    )
    payload: dict[str, Any] = Field(
        default_factory=dict,
        description="Typed event-specific data. MUST NOT contain credentials.",
    )
    retry_count: int = Field(
        default=0,
        ge=0,
        description="Number of processing attempts so far.",
    )
    status: ControlLoopEventStatus = Field(
        default=ControlLoopEventStatus.PENDING,
        description="Current queue lifecycle status.",
    )
    worker_id: str | None = Field(
        default=None,
        description="ID of the worker that claimed this event.",
    )
    claimed_at: datetime | None = Field(
        default=None,
        description="Timestamp when a worker claimed this event.",
    )
    next_retry_at: datetime | None = Field(
        default=None,
        description="Earliest timestamp for the next retry attempt.",
    )
    last_error: str | None = Field(
        default=None,
        description="Last processing error message (no credentials).",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Immutable creation timestamp.",
    )

    # -----------------------------------------------------------------------
    # M4 Phase 1 additions — Durable Work Leases, Heartbeat, Priority, SLO
    # -----------------------------------------------------------------------
    lease_expires_at: datetime | None = Field(
        default=None,
        description="Expiry of the current work lease (crash recovery boundary).",
    )
    heartbeat_at: datetime | None = Field(
        default=None,
        description="Last heartbeat from the claiming worker.",
    )
    processing_attempt: int = Field(
        default=0,
        ge=0,
        description="Attempt count for this lease epoch.",
    )
    priority: int = Field(
        default=EventPriority.MEDIUM,
        description="Scheduling priority: CRITICAL=0, HIGH=1, MEDIUM=2, LOW=3.",
    )
    dead_lettered_at: datetime | None = Field(
        default=None,
        description="Timestamp when event was dead-lettered.",
    )
    completed_at: datetime | None = Field(
        default=None,
        description="Timestamp when event completed successfully.",
    )
    slo_breach_at: datetime | None = Field(
        default=None,
        description="Timestamp when processing breached an SLO target.",
    )
    enqueued_at: datetime | None = Field(
        default=None,
        description="Immutable ingestion timestamp for queue wait calculation.",
    )

    model_config = {"use_enum_values": False}

    @field_validator("tenant_id")
    @classmethod
    def validate_tenant_id(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("tenant_id must be a non-empty string.")
        return v.strip()

    @field_validator("payload")
    @classmethod
    def validate_payload(cls, v: dict[str, Any]) -> dict[str, Any]:
        _scan_payload_for_forbidden_content(v)
        return v

    @model_validator(mode="after")
    def validate_timestamps(self) -> "ControlLoopEvent":
        if self.timestamp.tzinfo is None:
            self.timestamp = self.timestamp.replace(tzinfo=timezone.utc)
        if self.created_at.tzinfo is None:
            self.created_at = self.created_at.replace(tzinfo=timezone.utc)
        if self.enqueued_at is None:
            self.enqueued_at = self.created_at
        return self

    def is_terminal(self) -> bool:
        return self.status in {
            ControlLoopEventStatus.COMPLETED,
            ControlLoopEventStatus.DEAD_LETTERED,
        }

    def make_child(
        self,
        event_type: ControlLoopEventType,
        aggregate_id: str,
        payload: dict[str, Any] | None = None,
        priority: int | None = None,
    ) -> "ControlLoopEvent":
        """Create a child event caused by this event, inheriting correlation_id."""
        if priority is None:
            priority = int(default_priority_for_type(event_type))
        return ControlLoopEvent(
            tenant_id=self.tenant_id,
            event_type=event_type,
            aggregate_id=aggregate_id,
            correlation_id=self.correlation_id,
            causation_id=self.event_id,
            priority=priority,
            payload=payload or {},
        )
