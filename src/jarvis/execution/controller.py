from typing import Protocol
import re
import time

from aiohttp import request
from jarvis.domain.task import TaskState
from jarvis.tasks.repository import TaskRepository


from jarvis.domain.actions import ActionType, DeploymentAction,RollbackAction
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.execution import ExecutionRequest, ExecutionResult
from jarvis.domain.policy import PolicyDecisionType
from jarvis.execution.idempotency import IdempotencyStore
from jarvis.domain.execution import (
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
)


class ActionExecutor(Protocol):
    """Interface implemented by infrastructure-specific executors."""

    def execute(self, action: DeploymentAction | RollbackAction) -> ExecutionResult:
        """Execute a validated deployment action."""
        ...


class ExecutionController:
    """
    Final deterministic control boundary before infrastructure execution.

    No infrastructure executor is called until all controller checks pass.
    """

    ALLOWED_ACTION_TYPES = {
        ActionType.DEPLOY_WORKLOAD,
        ActionType.ROLLBACK_WORKLOAD,
    }

    ALLOWED_CLUSTERS = {
        "minikube",
    }

    ALLOWED_NAMESPACES = {
        "development",
        "staging",
        "jarvis-test",
    }

    ALLOWED_IMAGE_REPOSITORIES = {
        "payment-service",
        "nginx",
        "jarvis-demo",
    }

    MAX_REPLICAS = 5
    MAX_EXECUTION_ATTEMPTS = 3
    EXECUTION_TIMEOUT_SECONDS = 600

    IMAGE_TAG_PATTERN = re.compile(
        r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$"
    )

    def __init__(
        self,
        executor: ActionExecutor,
        idempotency_store: IdempotencyStore,
        task_repository: TaskRepository,
    ) -> None:
        self._executor = executor
        self._idempotency_store = idempotency_store
        self._task_repository = task_repository

    def execute(
        self,
        request: ExecutionRequest,
        *,
        approval: ApprovalRequest | None = None,
    ) -> ExecutionResult:
        self._validate_action_type(request)
        self._validate_tenant(request)
        self._validate_task(request)
        self._validate_target(request)
        self._validate_resources(request)

        cached_result = self._idempotency_store.get(
            request.action.idempotency_key,
            tenant_id=request.tenant_id,
        )

        if cached_result is not None:
            return cached_result

        self._validate_task_state(request)
        self._validate_policy(request)
        self._validate_approval(request, approval)

        result = None
        execution_deadline = (
            time.monotonic() + self.EXECUTION_TIMEOUT_SECONDS
        )

        for attempt in range(self.MAX_EXECUTION_ATTEMPTS):
            if time.monotonic() >= execution_deadline:
                break

            result = self._executor.execute(request.action)

            if result.status == ExecutionStatus.SUCCEEDED:
                break

            if not result.retryable:
                break

            if time.monotonic() >= execution_deadline:
                break

        self._idempotency_store.save(
            request.action.idempotency_key,
            result,
            tenant_id=request.tenant_id,
        )

        return result

    @classmethod
    def _validate_action_type(cls, request: ExecutionRequest) -> None:
        from jarvis.execution.registry import ActionRegistry

        if (
            request.action.action_type not in cls.ALLOWED_ACTION_TYPES
            or not ActionRegistry.is_registered(request.action.action_type)
        ):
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

    def _validate_task_state(self, request: ExecutionRequest) -> None:
        task = self._task_repository.get(
            request.task_id,
            tenant_id=request.tenant_id,
        )

        if isinstance(request.action, RollbackAction):
            allowed_states = {TaskState.ROLLING_BACK}
        else:
            allowed_states = {TaskState.EXECUTING}

        if task.state not in allowed_states:
            raise PermissionError(
                f"Task '{request.task_id}' is not in an executable state."
            )

    @classmethod
    def _validate_target(cls, request: ExecutionRequest) -> None:
        action = request.action

        if action.cluster not in cls.ALLOWED_CLUSTERS:
            raise PermissionError(
                f"Cluster '{action.cluster}' is not allowed "
                "by the execution controller."
            )

        if action.namespace not in cls.ALLOWED_NAMESPACES:
            raise PermissionError(
                f"Namespace '{action.namespace}' is not allowed "
                "by the execution controller."
            )


    @classmethod
    def _validate_resources(cls, request: ExecutionRequest) -> None:
        action = request.action

        if isinstance(action, RollbackAction):
            if not action.source_action_id:
                raise ValueError("Rollback source action is required.")

            if not action.rollback_state_ref:
                raise ValueError("Rollback state reference is required.")

            return

        if not isinstance(action, DeploymentAction):
            raise TypeError("Unsupported action type.")

        if action.image_repository not in cls.ALLOWED_IMAGE_REPOSITORIES:
            raise PermissionError(
                f"Image repository '{action.image_repository}' "
                "is not allowed by the execution controller."
            )

        if not cls.IMAGE_TAG_PATTERN.fullmatch(action.image_tag):
            raise ValueError(
                f"Invalid image tag '{action.image_tag}'."
            )

        if action.replicas > cls.MAX_REPLICAS:
            raise ValueError(
                f"Requested replicas '{action.replicas}' exceed "
                f"the maximum allowed value of {cls.MAX_REPLICAS}."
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
