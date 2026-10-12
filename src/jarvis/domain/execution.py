from datetime import datetime, timezone
from enum import StrEnum

from pydantic import BaseModel, Field

from jarvis.domain.actions import (
    AbortCanaryAction,
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    DeploymentAction,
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
    ) = Field(
        ...,
        description="Typed infrastructure action to execute.",
    )

    policy_decision: PolicyDecision = Field(
        ...,
        description="Policy decision governing the execution.",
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
 