from enum import StrEnum

from pydantic import BaseModel, Field

from jarvis.domain.actions import DeploymentAction,RollbackAction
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

    action: DeploymentAction | RollbackAction = Field(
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