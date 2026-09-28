from datetime import datetime, timezone

from sqlalchemy import select

from jarvis.db.models import ApprovalModel
from jarvis.db.session import SessionLocal
from jarvis.domain.approval import (
    ApprovalDecision,
    ApprovalRequest,
    ApprovalStatus,
)


class PostgresApprovalRepository:
    """PostgreSQL-backed approval repository."""

    def create(self, approval: ApprovalRequest) -> ApprovalRequest:
        now = datetime.now(timezone.utc)

        with SessionLocal() as session:
            statement = select(ApprovalModel).where(
                ApprovalModel.approval_id == approval.approval_id,
                ApprovalModel.tenant_id == approval.tenant_id,
            )

            model = session.execute(statement).scalar_one_or_none()

            if model is not None:
                raise ValueError(
                    f"Approval already exists: {approval.approval_id}"
                )

            model = ApprovalModel(
                approval_id=approval.approval_id,
                task_id=approval.task_id,
                action_id=approval.action_id,
                tenant_id=approval.tenant_id,
                requester_id=approval.requester_id,
                reason=approval.reason,
                status=approval.status.value,
                expires_at=approval.expires_at,
                created_at=now,
            )

            session.add(model)
            session.commit()

        return approval

    def get(
        self,
        approval_id: str,
        *,
        tenant_id: str,
    ) -> ApprovalRequest:
        with SessionLocal() as session:
            statement = select(ApprovalModel).where(
                ApprovalModel.approval_id == approval_id,
                ApprovalModel.tenant_id == tenant_id,
            )

            model = session.execute(statement).scalar_one_or_none()

            if model is None:
                raise KeyError(
                    f"Approval not found: {approval_id}"
                )

            return self._to_domain(model)

    def update(
        self,
        approval: ApprovalRequest,
        *,
        decision: ApprovalDecision | None = None,
    ) -> ApprovalRequest:
        with SessionLocal() as session:
            statement = select(ApprovalModel).where(
                ApprovalModel.approval_id == approval.approval_id,
                ApprovalModel.tenant_id == approval.tenant_id,
            )

            model = session.execute(statement).scalar_one_or_none()

            if model is None:
                raise KeyError(
                    f"Approval not found: {approval.approval_id}"
                )

            model.status = approval.status.value

            if decision is not None:
                model.decided_at = datetime.now(timezone.utc)
                model.approver_id = decision.approver_id
                model.decision_comment = decision.comment

            session.commit()

        return approval

    def list_pending(
        self,
        *,
        tenant_id: str,
    ) -> list[ApprovalRequest]:
        with SessionLocal() as session:
            statement = (
                select(ApprovalModel)
                .where(
                    ApprovalModel.tenant_id == tenant_id,
                    ApprovalModel.status == ApprovalStatus.PENDING.value,
                )
                .order_by(ApprovalModel.created_at.desc())
            )
            models = session.execute(statement).scalars().all()
            return [self._to_domain(m) for m in models]

    @staticmethod
    def _to_domain(model: ApprovalModel) -> ApprovalRequest:
        return ApprovalRequest(
            approval_id=model.approval_id,
            task_id=model.task_id,
            action_id=model.action_id,
            tenant_id=model.tenant_id,
            requester_id=model.requester_id,
            reason=model.reason,
            status=ApprovalStatus(model.status),
            expires_at=model.expires_at,
        )