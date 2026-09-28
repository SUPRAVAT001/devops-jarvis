import pytest
from jarvis.execution.idempotency import InMemoryIdempotencyStore

from jarvis.approval.service import ApprovalService
from jarvis.domain.approval import ApprovalStatus


def make_service() -> ApprovalService:
    return ApprovalService()



def create_pending_approval(service: ApprovalService):
    return service.create_request(
        task_id="task-001",
        action_id="action-001",
        tenant_id="tenant-001",
        requester_id="user-001",
        reason="Production deployment requires approval.",
       
    )


def test_create_request_starts_pending():
    service = make_service()

    approval = create_pending_approval(service)

    assert approval.status == ApprovalStatus.PENDING
    assert approval.task_id == "task-001"
    assert approval.action_id == "action-001"
    tenant_id="tenant-001",


def test_pending_request_can_be_approved():
    service = make_service()
    approval = create_pending_approval(service)

    result = service.approve(
        approval_id=approval.approval_id,
        approver_id="admin-001",
        comment="Reviewed and approved.",
        tenant_id="tenant-001",
    )

    assert result.status == ApprovalStatus.APPROVED


def test_pending_request_can_be_rejected():
    service = make_service()
    approval = create_pending_approval(service)

    result = service.reject(
        approval_id=approval.approval_id,
        approver_id="admin-001",
        comment="Change needs further review.",
        tenant_id="tenant-001",
    )

    assert result.status == ApprovalStatus.REJECTED


def test_approved_request_cannot_be_rejected():
    service = make_service()
    approval = create_pending_approval(service)

    service.approve(
        approval_id=approval.approval_id,
        approver_id="admin-001",
        tenant_id="tenant-001",
    )

    with pytest.raises(ValueError, match="not pending"):
        service.reject(
            approval_id=approval.approval_id,
            approver_id="admin-002",
            tenant_id="tenant-001",
        )


def test_rejected_request_cannot_be_approved():
    service = make_service()
    approval = create_pending_approval(service)

    service.reject(
        approval_id=approval.approval_id,
        approver_id="admin-001",
        tenant_id="tenant-001",
    )

    with pytest.raises(ValueError, match="not pending"):
        service.approve(
            approval_id=approval.approval_id,
            approver_id="admin-002",
            tenant_id="tenant-001",
        )


def test_unknown_approval_cannot_be_approved():
    service = make_service()

    with pytest.raises(KeyError):
        service.approve(
            approval_id="does-not-exist",
            approver_id="admin-001",
            tenant_id="tenant-001",
        )


def test_get_returns_existing_approval():
    service = make_service()
    approval = create_pending_approval(service)

    result = service.get(
        approval.approval_id,
        tenant_id="tenant-001",
    )

    assert result.approval_id == approval.approval_id


def test_get_unknown_approval_raises_key_error():
    service = make_service()

    with pytest.raises(KeyError):
        service.get(
            "does-not-exist",
            tenant_id="tenant-001",
        )
def test_expired_request_cannot_be_approved():
    service = make_service()
    approval = create_pending_approval(service)

    approval.expires_at = approval.expires_at.replace(
        year=approval.expires_at.year - 1
    )

    with pytest.raises(ValueError, match="expired"):
        service.approve(
            approval_id=approval.approval_id,
            approver_id="admin-001",
            tenant_id="tenant-001",
        )

    assert approval.status == ApprovalStatus.EXPIRED


def test_approve_rejects_wrong_tenant():
    service = make_service()
    approval = create_pending_approval(service)

    with pytest.raises(KeyError):
        service.approve(
            approval_id=approval.approval_id,
            approver_id="admin-001",
            tenant_id="wrong-tenant",
        )


def test_reject_rejects_wrong_tenant():
    service = make_service()
    approval = create_pending_approval(service)

    with pytest.raises(KeyError):
        service.reject(
            approval_id=approval.approval_id,
            approver_id="admin-001",
            tenant_id="wrong-tenant",
        )


def test_duplicate_approval_is_rejected():
    service = make_service()
    approval = create_pending_approval(service)

    service.approve(
        approval_id=approval.approval_id,
        approver_id="admin-001",
        tenant_id="tenant-001",
    )

    with pytest.raises(ValueError, match="not pending"):
        service.approve(
            approval_id=approval.approval_id,
            approver_id="admin-002",
            tenant_id="tenant-001",
        )


def test_approval_after_reject_is_rejected():
    service = make_service()
    approval = create_pending_approval(service)

    service.reject(
        approval_id=approval.approval_id,
        approver_id="admin-001",
        tenant_id="tenant-001",
    )

    with pytest.raises(ValueError, match="not pending"):
        service.approve(
            approval_id=approval.approval_id,
            approver_id="admin-002",
            tenant_id="tenant-001",
        )
