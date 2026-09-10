from uuid import uuid4

from jarvis.domain.approval import (
    ApprovalDecision,
    ApprovalRequest,
    ApprovalStatus,
)


class ApprovalService:
    """
    In-memory approval workflow for M1.

    Responsible for managing approval state transitions.
    It does not decide whether an approver is authorized.
    """

    def __init__(self) -> None:
        self._requests: dict[str, ApprovalRequest] = {}

    def create_request(
        self,
        *,
        task_id: str,
        action_id: str,
        tenant_id: str,
        requester_id: str,
        reason: str,
    ) -> ApprovalRequest:
        """Create a new pending approval request."""

        approval = ApprovalRequest(
            approval_id=f"approval-{uuid4()}",
            task_id=task_id,
            action_id=action_id,
            tenant_id=tenant_id,
            requester_id=requester_id,
            reason=reason,
        )

        self._requests[approval.approval_id] = approval

        return approval

    def get(self, approval_id: str) -> ApprovalRequest:
        """Return an existing approval request."""

        try:
            return self._requests[approval_id]
        except KeyError:
            raise KeyError(
                f"Approval not found: {approval_id}"
            ) from None

    def approve(
        self,
        *,
        approval_id: str,
        approver_id: str,
        comment: str = "",
    ) -> ApprovalRequest:
        """Approve a pending request."""

        approval = self.get(approval_id)

        self._ensure_pending(approval)

        decision = ApprovalDecision(
            approval_id=approval_id,
            approver_id=approver_id,
            decision=ApprovalStatus.APPROVED,
            comment=comment,
        )

        return self._apply_decision(approval, decision)

    def reject(
        self,
        *,
        approval_id: str,
        approver_id: str,
        comment: str = "",
    ) -> ApprovalRequest:
        """Reject a pending request."""

        approval = self.get(approval_id)

        self._ensure_pending(approval)

        decision = ApprovalDecision(
            approval_id=approval_id,
            approver_id=approver_id,
            decision=ApprovalStatus.REJECTED,
            comment=comment,
        )

        return self._apply_decision(approval, decision)

    @staticmethod
    def _ensure_pending(approval: ApprovalRequest) -> None:
        if approval.status != ApprovalStatus.PENDING:
            raise ValueError(
                f"Approval {approval.approval_id} is not pending."
            )

    def _apply_decision(
        self,
        approval: ApprovalRequest,
        decision: ApprovalDecision,
    ) -> ApprovalRequest:
        """
        Apply a validated decision to the stored approval request.

        The decision must refer to the same approval request.
        """

        if decision.approval_id != approval.approval_id:
            raise ValueError(
                "Approval decision does not match the approval request."
            )

        approval.status = decision.decision
        self._requests[approval.approval_id] = approval

        return approval
