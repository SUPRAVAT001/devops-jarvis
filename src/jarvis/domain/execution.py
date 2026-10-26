from datetime import datetime, timezone
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field

from jarvis.domain.actions import (
    AbortCanaryAction,
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    DeploymentAction,
    HostRollbackAction,
    HostServiceAction,
    PromoteCanaryAction,
    RollbackAction,
)
from jarvis.domain.policy import PolicyDecision


class ExecutionStatus(StrEnum):
    """Lifecycle states of an infrastructure execution."""

    PENDING = "pending"
    VALIDATING = "validating"
    AUTHORIZED = "authorized"
    EXECUTING = "executing"
    VERIFYING = "verifying"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class ExecutionRequest(BaseModel):
    """
    Context required by the Execution Controller to execute an action.

    The controller must validate this request before infrastructure
    execution is permitted.
    """

    task_id: str = Field(
        ...,
        description="Task associated with the execution.",
    )

    tenant_id: str = Field(
        ...,
        description="Tenant that owns the execution.",
    )

    action: (
        DeploymentAction
        | RollbackAction
        | DeployCanaryAction
        | ConfigureTrafficRoutingAction
        | PromoteCanaryAction
        | AbortCanaryAction
        | HostServiceAction
        | HostRollbackAction
    ) = Field(
        ...,
        description="Typed infrastructure action to execute.",
    )

    policy_decision: PolicyDecision = Field(
        ...,
        description="Policy decision governing the execution.",
    )

    principal: Any | None = Field(
        default=None,
        description="Authenticated invoking principal.",
    )

    approval_id: str | None = Field(
        default=None,
        description="Approval identifier associated with the request.",
    )

    owner_id: str | None = Field(
        default=None,
        description="Worker identity owning this execution.",
    )


class ExecutionResult(BaseModel):
    """
    Structured result returned by the Execution Controller.
    """

    task_id: str = Field(
        ...,
        description="Task associated with the execution.",
    )

    action_id: str = Field(
        ...,
        description="Action that was executed.",
    )

    status: ExecutionStatus = Field(
        ...,
        description="Final execution status.",
    )

    message: str = Field(
        ...,
        description="Human-readable execution result.",
    )

    retryable: bool = Field(
        default=False,
        description="Whether the execution failure may be safely retried.",
    )
    timed_out: bool = Field(
        default=False,
        description="Whether execution ended because it exceeded its timeout.",
    )
    observed_state: str | None = Field(
        default=None,
        description="Observed steady-state of the target resource or service.",
    )
    is_simulated: bool = Field(
        default=False,
        description="Whether this execution was simulated rather than live.",
    )
    signed_audit_envelope: Any | None = Field(
        default=None,
        description="Cryptographically signed audit lineage envelope if produced.",
    )


class LeaseStatus(StrEnum):
    """Lifecycle status of a distributed execution lease."""

    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"


class LeaseAcquisitionStatus(StrEnum):
    """Outcome of attempting to acquire a distributed execution lease."""

    ACQUIRED = "acquired"
    ALREADY_COMPLETED = "already_completed"
    CONFLICT_IN_PROGRESS = "conflict_in_progress"
    CONFLICT_PAYLOAD_MISMATCH = "conflict_payload_mismatch"


class ExecutionLease(BaseModel):
    """Represents an active or historic execution lease with fencing token."""

    tenant_id: str
    idempotency_key: str
    owner_id: str | None = None
    fencing_token: int = 1
    status: LeaseStatus = LeaseStatus.IN_PROGRESS
    lease_expires_at: datetime | None = None
    payload_hash: str | None = None
    task_id: str | None = None
    action_id: str | None = None
    action_type: str | None = None
    result: ExecutionResult | None = None
    created_at: datetime
    updated_at: datetime | None = None

    @property
    def is_expired(self) -> bool:
        if self.lease_expires_at is None:
            return False
        return datetime.now(timezone.utc) > self.lease_expires_at

    @property
    def expires_at(self) -> datetime | None:
        """Alias for lease_expires_at."""
        return self.lease_expires_at


class LeaseAcquisitionResult(BaseModel):
    """Structured outcome of a lease acquisition attempt."""

    status: LeaseAcquisitionStatus
    lease: ExecutionLease | None = None
    cached_result: ExecutionResult | None = None
    fencing_token: int | None = None
    message: str | None = None


# ---------------------------------------------------------------------------
# Concurrency & Lease Exceptions
# ---------------------------------------------------------------------------


class ExecutionLeaseError(Exception):
    """Base exception for distributed execution lease errors."""
    pass


class ConcurrentExecutionConflictError(ExecutionLeaseError):
    """Raised when an operation cannot proceed because another worker holds an active lease."""
    pass


class ConflictingIdempotencyPayloadError(ExecutionLeaseError):
    """Raised when an idempotency key is reused with a different action payload."""
    pass


class StaleFencingTokenError(ExecutionLeaseError):
    """Raised when attempting to commit, renew, or release a lease with a stale fencing token."""
    pass
 