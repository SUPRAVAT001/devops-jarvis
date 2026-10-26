import pytest
from datetime import datetime, timedelta, timezone
from jarvis.approval.service import ApprovalService
from jarvis.domain.actions import (
    ActionType,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.domain.approval import ApprovalStatus
from jarvis.risk.engine import RiskEngine


def test_host_action_approval_workflow_integration():
    """Verify end-to-end compatibility between HostServiceAction, RiskEngine, and ApprovalService."""
    action = HostServiceAction(
        action_id="act-host-stop-01",
        task_id="task-host-stop-01",
        idempotency_key="idemp-stop-01",
        action_type=ActionType.HOST_SERVICE_STOP,
        host_id="prod-srv-01",
        service_name="nginx",
        target_state=ServiceTargetState.INACTIVE,
        timeout_seconds=30,
        tenant_id="tenant-acme",
    )

    # 1. RiskEngine assesses production STOP -> requires approval
    risk_engine = RiskEngine()
    assessment = risk_engine.assess_host_action(action, environment="production")
    assert assessment.requires_approval is True

    # 2. ApprovalService creates request for host action
    approval_service = ApprovalService()
    request = approval_service.create_request(
        task_id=action.task_id,
        action_id=action.action_id,
        tenant_id=action.tenant_id,
        requester_id="operator-alice",
        reason="Scheduled maintenance: stopping nginx on prod-srv-01",
    )

    assert request.status == ApprovalStatus.PENDING
    assert request.task_id == "task-host-stop-01"
    assert request.action_id == action.action_id
    assert request.tenant_id == "tenant-acme"

    # 3. Approver approves the request
    approved = approval_service.approve(
        approval_id=request.approval_id,
        approver_id="manager-bob",
        comment="Approved for 02:00 maintenance window.",
        tenant_id="tenant-acme",
    )
    assert approved.status == ApprovalStatus.APPROVED


def test_host_action_approval_rejection():
    """Verify that a host action approval request can be rejected."""
    action = HostServiceAction(
        action_id="act-host-restart-02",
        task_id="task-host-restart-02",
        idempotency_key="idemp-restart-02",
        action_type=ActionType.HOST_SERVICE_RESTART,
        host_id="prod-srv-02",
        service_name="payment-worker",
        target_state=ServiceTargetState.ACTIVE,
        timeout_seconds=60,
        tenant_id="tenant-fintech",
    )

    approval_service = ApprovalService()
    request = approval_service.create_request(
        task_id=action.task_id,
        action_id=action.action_id,
        tenant_id=action.tenant_id,
        requester_id="dev-charlie",
        reason="Restarting payment worker due to memory leak",
    )

    rejected = approval_service.reject(
        approval_id=request.approval_id,
        approver_id="lead-dana",
        comment="Blackout period active. Rejected.",
        tenant_id="tenant-fintech",
    )
    assert rejected.status == ApprovalStatus.REJECTED


def test_host_action_approval_tenant_isolation():
    """Verify that tenant isolation prevents cross-tenant approval of host actions."""
    action = HostServiceAction(
        action_id="act-host-start-03",
        task_id="task-host-start-03",
        idempotency_key="idemp-start-03",
        action_type=ActionType.HOST_SERVICE_START,
        host_id="prod-srv-03",
        service_name="redis",
        target_state=ServiceTargetState.ACTIVE,
        timeout_seconds=30,
        tenant_id="tenant-alpha",
    )

    approval_service = ApprovalService()
    request = approval_service.create_request(
        task_id=action.task_id,
        action_id=action.action_id,
        tenant_id=action.tenant_id,
        requester_id="user-1",
        reason="Starting redis service",
    )

    # Different tenant cannot find or approve the request
    with pytest.raises(KeyError, match="Approval not found"):
        approval_service.get(request.approval_id, tenant_id="tenant-beta")

    with pytest.raises(KeyError, match="Approval not found"):
        approval_service.approve(
            approval_id=request.approval_id,
            approver_id="admin-beta",
            tenant_id="tenant-beta",
        )


def test_host_action_approval_expiry():
    """Verify that an expired approval request cannot be approved for host actions."""
    approval_service = ApprovalService()
    request = approval_service.create_request(
        task_id="task-host-04",
        action_id="act-host-04",
        tenant_id="tenant-delta",
        requester_id="user-4",
        reason="Host restart",
    )

    # Force expiration
    request.expires_at = datetime.now(timezone.utc) - timedelta(minutes=1)

    with pytest.raises(ValueError, match="expired"):
        approval_service.approve(
            approval_id=request.approval_id,
            approver_id="admin-delta",
            tenant_id="tenant-delta",
        )
