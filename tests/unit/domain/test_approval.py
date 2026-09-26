import pytest
from pydantic import ValidationError
from datetime import datetime, timezone, timedelta

from jarvis.domain.approval import (
    ApprovalDecision,
    ApprovalRequest,
    ApprovalStatus,
)


def test_approval_request_defaults_to_pending():
    approval = ApprovalRequest(
        approval_id="approval-001",
        task_id="task-001",
        action_id="action-001",
        tenant_id="tenant-001",
        requester_id="user-001",
        reason="Production deployment requires human approval.",
        expires_at=datetime.now(timezone.utc) + timedelta(hours=4),
    )
    
    assert approval.status == ApprovalStatus.PENDING


def test_approved_decision_can_be_created():
    decision = ApprovalDecision(
        approval_id="approval-001",
        approver_id="admin-001",
        decision=ApprovalStatus.APPROVED,
        comment="Approved after review.",
    )

    assert decision.decision == ApprovalStatus.APPROVED


def test_rejected_decision_can_be_created():
    decision = ApprovalDecision(
        approval_id="approval-001",
        approver_id="admin-001",
        decision=ApprovalStatus.REJECTED,
        comment="Change requires further review.",
    )

    assert decision.decision == ApprovalStatus.REJECTED


def test_approval_request_requires_reason():
    with pytest.raises(ValidationError):
        ApprovalRequest(
            approval_id="approval-001",
            task_id="task-001",
            action_id="action-001",
            tenant_id="tenant-001",
            requester_id="user-001",
            reason="",
            expires_at=datetime.now(timezone.utc) + timedelta(hours=4),

        )



def test_approval_decision_rejects_unknown_status():
    with pytest.raises(ValidationError):
        ApprovalDecision(
            approval_id="approval-001",
            approver_id="admin-001",
            decision="invalid",
        )
