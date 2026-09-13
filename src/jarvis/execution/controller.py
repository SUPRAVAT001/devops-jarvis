from typing import Protocol

from jarvis.domain.actions import ActionType, DeploymentAction
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.execution import ExecutionRequest, ExecutionResult
from jarvis.domain.policy import PolicyDecisionType
from jarvis.execution.idempotency import IdempotencyStore


class ActionExecutor(Protocol):
    """Interface implemented by infrastructure-specific executors."""

    def execute(self, action: DeploymentAction) -> ExecutionResult:
        """Execute a validated deployment action."""
        ...


class ExecutionController:
    """
    Final deterministic control boundary before infrastructure execution.

    No infrastructure executor is called until all controller checks pass.
    """

    ALLOWED_ACTION_TYPES = {
        ActionType.DEPLOY_WORKLOAD,
    }

    def __init__(
        self,
        executor: ActionExecutor,
        idempotency_store: IdempotencyStore,
    ) -> None:
        self._executor = executor
        self._idempotency_store = idempotency_store

    def execute(
        self,
        request: ExecutionRequest,
        *,
        approval: ApprovalRequest | None = None,
    ) -> ExecutionResult:
        self._validate_action_type(request)
        self._validate_tenant(request)
        self._validate_task(request)
        self._validate_policy(request)
        self._validate_approval(request, approval)
        cached_result = self._idempotency_store.get(
            request.action.idempotency_key
        )

        if cached_result is not None:
            return cached_result

        result = self._executor.execute(request.action)

        self._idempotency_store.save(
            request.action.idempotency_key,
            result,
        )

        return result
        return self._executor.execute(request.action)

    @classmethod
    def _validate_action_type(cls, request: ExecutionRequest) -> None:
        if request.action.action_type not in cls.ALLOWED_ACTION_TYPES:
            raise PermissionError(
                f"Action type '{request.action.action_type}' "
                "is not allowed by the execution controller."
            )

    @staticmethod
    def _validate_tenant(request: ExecutionRequest) -> None:
        if request.action.tenant_id != request.tenant_id:
            raise ValueError(
                "Execution request tenant does not match action tenant."
            )

    @staticmethod
    def _validate_task(request: ExecutionRequest) -> None:
        if request.action.task_id != request.task_id:
            raise ValueError(
                "Execution request task does not match action task."
            )

    @staticmethod
    def _validate_policy(request: ExecutionRequest) -> None:
        if request.policy_decision.decision == PolicyDecisionType.DENY:
            raise PermissionError(
                "Execution denied by policy."
            )

    @staticmethod
    def _validate_approval(
        request: ExecutionRequest,
        approval: ApprovalRequest | None,
    ) -> None:
        if request.policy_decision.decision != PolicyDecisionType.REQUIRE_APPROVAL:
            return

        if approval is None:
            raise PermissionError(
                "Execution requires approval."
            )

        if approval.status != ApprovalStatus.APPROVED:
            raise PermissionError(
                "Execution requires an approved approval request."
            )

        if approval.task_id != request.task_id:
            raise ValueError(
                "Approval task does not match execution task."
            )

        if approval.action_id != request.action.action_id:
            raise ValueError(
                "Approval action does not match execution action."
            )

        if approval.tenant_id != request.tenant_id:
            raise ValueError(
                "Approval tenant does not match execution tenant."
            )
