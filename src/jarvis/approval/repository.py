from datetime import datetime, timezone
from typing import Protocol

from sqlalchemy import select

from jarvis.db.models import ApprovalModel
from jarvis.db.session import SessionLocal
from jarvis.domain.approval import (
    ApprovalDecision,
    ApprovalRequest,
    ApprovalStatus,
)


class ApprovalRepository(Protocol):
    """Storage contract for approval requests."""

    def create(self, approval: ApprovalRequest) -> ApprovalRequest:
        ...

    def get(
        self,
        approval_id: str,
        *,
        tenant_id: str,
    ) -> ApprovalRequest:
        ...

    def update(
        self,
        approval: ApprovalRequest,
        *,
        decision: ApprovalDecision | None = None,
    ) -> ApprovalRequest:
        ...

    def list_pending(
        self,
        *,
        tenant_id: str,
    ) -> list[ApprovalRequest]:
        ...


class InMemoryApprovalRepository:
    """In-memory approval repository for tests and local development."""

    def __init__(self) -> None:
        self._requests: dict[tuple[str, str], ApprovalRequest] = {}

    def create(self, approval: ApprovalRequest) -> ApprovalRequest:
        key = (approval.tenant_id, approval.approval_id)

        if key in self._requests:
            raise ValueError(
                f"Approval already exists: {approval.approval_id}"
            )

        self._requests[key] = approval
        return approval

    def get(
        self,
        approval_id: str,
        *,
        tenant_id: str,
    ) -> ApprovalRequest:
        try:
            return self._requests[(tenant_id, approval_id)]
        except KeyError:
            raise KeyError(
                f"Approval not found: {approval_id}"
            ) from None

    def update(
        self,
        approval: ApprovalRequest,
        *,
        decision: ApprovalDecision | None = None,
    ) -> ApprovalRequest:
        key = (approval.tenant_id, approval.approval_id)

        if key not in self._requests:
            raise KeyError(
                f"Approval not found: {approval.approval_id}"
            )

        self._requests[key] = approval
        return approval

    def list_pending(
        self,
        *,
        tenant_id: str,
    ) -> list[ApprovalRequest]:
        return [
            req
            for (t_id, _), req in self._requests.items()
            if t_id == tenant_id and req.status == ApprovalStatus.PENDING
        ]