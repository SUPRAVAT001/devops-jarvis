from enum import StrEnum
from datetime import datetime

from pydantic import BaseModel, Field


class ApprovalStatus(StrEnum):
    """Lifecycle states for an approval request."""

    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    EXPIRED = "expired"


class ApprovalRequest(BaseModel):
    """
    Request for human approval of a specific Jarvis action.

    An approval is bound to a specific task, action, and tenant so that
    approval cannot accidentally be reused for another operation.
    """

    approval_id: str = Field(
        ...,
        description="Unique identifier for the approval request.",
    )

    task_id: str = Field(
        ...,
        description="Task requiring approval.",
    )

    action_id: str = Field(
        ...,
        description="Specific action requiring approval.",
    )

    tenant_id: str = Field(
        ...,
        description="Tenant that owns the task and action.",
    )

    requester_id: str = Field(
        ...,
        description="User who originally requested the operation.",
    )

    reason: str = Field(
        ...,
        min_length=1,
        description="Reason why human approval is required.",
    )

    status: ApprovalStatus = Field(
        default=ApprovalStatus.PENDING,
        description="Current approval lifecycle state.",
    )

    expires_at: datetime = Field(
        ...,
        description="Time after which the approval request can no longer be decided.",
    )


class ApprovalDecision(BaseModel):
    """
    Human decision applied to an approval request.
    """

    approval_id: str = Field(
        ...,
        description="Approval request being decided.",
    )

    approver_id: str = Field(
        ...,
        description="Authenticated user making the decision.",
    )

    decision: ApprovalStatus = Field(
        ...,
        description="Decision applied to the approval request.",
    )

    comment: str = Field(
        default="",
        description="Optional explanation from the approver.",
    )
