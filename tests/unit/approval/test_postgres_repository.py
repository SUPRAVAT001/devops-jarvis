import pytest
from sqlalchemy import text

from jarvis.approval.postgres_repository import PostgresApprovalRepository
from jarvis.db.session import SessionLocal
from jarvis.domain.approval import (
    ApprovalDecision,
    ApprovalRequest,
    ApprovalStatus,
)


@pytest.fixture(autouse=True)
def clean_database():
    with SessionLocal() as session:
        session.execute(text("TRUNCATE TABLE approvals CASCADE"))
        session.commit()

    yield

    with SessionLocal() as session:
        session.execute(text("TRUNCATE TABLE approvals CASCADE"))
        session.commit()


@pytest.fixture
def repository():
    return PostgresApprovalRepository()


def make_approval(
    approval_id: str = "approval-pg-1",
    tenant_id: str = "tenant-001",
) -> ApprovalRequest:
    from datetime import datetime, timedelta, timezone

    return ApprovalRequest(
        approval_id=approval_id,
        task_id="task-001",
        action_id="action-001",
        tenant_id=tenant_id,
        requester_id="user-001",
        reason="Production deployment requires approval.",
        expires_at=datetime.now(timezone.utc) + timedelta(hours=4),
    )


def test_create_and_get_approval(repository):
    approval = make_approval()

    created = repository.create(approval)
    stored = repository.get(
        approval.approval_id,
        tenant_id=approval.tenant_id,
    )

    assert created.approval_id == approval.approval_id
    assert stored.approval_id == approval.approval_id
    assert stored.tenant_id == approval.tenant_id
    assert stored.task_id == approval.task_id
    assert stored.action_id == approval.action_id
    assert stored.status == ApprovalStatus.PENDING


def test_get_rejects_wrong_tenant(repository):
    approval = make_approval()
    repository.create(approval)

    with pytest.raises(KeyError, match="Approval not found"):
        repository.get(
            approval.approval_id,
            tenant_id="tenant-002",
        )


def test_duplicate_approval_is_rejected(repository):
    approval = make_approval()
    repository.create(approval)

    with pytest.raises(ValueError, match="Approval already exists"):
        repository.create(approval)


def test_approved_decision_is_persisted(repository):
    approval = make_approval()
    repository.create(approval)

    approval.status = ApprovalStatus.APPROVED

    decision = ApprovalDecision(
        approval_id=approval.approval_id,
        approver_id="admin-001",
        decision=ApprovalStatus.APPROVED,
        comment="Reviewed and approved.",
    )

    repository.update(
        approval,
        decision=decision,
    )

    stored = repository.get(
        approval.approval_id,
        tenant_id=approval.tenant_id,
    )

    assert stored.status == ApprovalStatus.APPROVED


def test_rejected_decision_is_persisted(repository):
    approval = make_approval()
    repository.create(approval)

    approval.status = ApprovalStatus.REJECTED

    decision = ApprovalDecision(
        approval_id=approval.approval_id,
        approver_id="admin-001",
        decision=ApprovalStatus.REJECTED,
        comment="Needs further review.",
    )

    repository.update(
        approval,
        decision=decision,
    )

    stored = repository.get(
        approval.approval_id,
        tenant_id=approval.tenant_id,
    )

    assert stored.status == ApprovalStatus.REJECTED


def test_expiry_is_persisted(repository):
    approval = make_approval()
    repository.create(approval)

    approval.status = ApprovalStatus.EXPIRED

    repository.update(approval)

    stored = repository.get(
        approval.approval_id,
        tenant_id=approval.tenant_id,
    )

    assert stored.status == ApprovalStatus.EXPIRED


def test_approval_survives_repository_instance_boundary():
    approval = make_approval()

    first_repository = PostgresApprovalRepository()
    first_repository.create(approval)

    second_repository = PostgresApprovalRepository()

    stored = second_repository.get(
        approval.approval_id,
        tenant_id=approval.tenant_id,
    )

    assert stored.approval_id == approval.approval_id
    assert stored.tenant_id == approval.tenant_id
    assert stored.status == ApprovalStatus.PENDING