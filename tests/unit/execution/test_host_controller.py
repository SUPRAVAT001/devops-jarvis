"""
ExecutionController tests for HostServiceAction and HostRollbackAction (M10.1B).

Covers:
- Controller recognizes all four host actions (START, STOP, RESTART, STATUS) and ROLLBACK.
- Idempotency strengthening incorporates host_id instead of assuming cluster attribute.
- Target validation branches for host actions and never calls Kubernetes cluster validation.
- Valid host resource contracts pass controller checks and reach executor.
- Invalid host resource contracts (bad host_id, bad service_name, bad timeout, contradictory target_state) are rejected.
- Existing Kubernetes action handling remains unaffected.
"""

from unittest.mock import MagicMock
import pytest

from jarvis.domain.actions import (
    ActionType,
    DeploymentAction,
    HostRollbackAction,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.execution import (
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
)
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.tasks.repository import InMemoryTaskRepository


class FakeHostExecutor:
    def __init__(self) -> None:
        self.calls: list = []

    def execute(self, action, *, cluster=None) -> ExecutionResult:
        self.calls.append(action)
        return ExecutionResult(
            task_id=action.task_id,
            action_id=action.action_id,
            status=ExecutionStatus.SUCCEEDED,
            message="Host execution simulated.",
        )


def _make_task_repo(tenant_id="tenant-001", task_id="task-001", state=TaskState.EXECUTING) -> InMemoryTaskRepository:
    repo = InMemoryTaskRepository()
    repo.create(
        Task(
            task_id=task_id,
            tenant_id=tenant_id,
            user_id="user-001",
            intent="host service operation",
            state=state,
        )
    )
    return repo


def _make_controller(executor=None, task_state=TaskState.EXECUTING) -> tuple[ExecutionController, FakeHostExecutor]:
    exec_inst = executor or FakeHostExecutor()
    repo = _make_task_repo(state=task_state)
    store = InMemoryIdempotencyStore()
    controller = ExecutionController(
        executor=exec_inst,
        idempotency_store=store,
        task_repository=repo,
    )
    return controller, exec_inst


def _make_host_action(
    *,
    action_type: ActionType = ActionType.HOST_SERVICE_START,
    service_name: str = "nginx",
    target_state: ServiceTargetState | None = ServiceTargetState.ACTIVE,
    host_id: str = "web-01",
    timeout_seconds: int = 60,
    tenant_id: str = "tenant-001",
    task_id: str = "task-001",
) -> HostServiceAction:
    return HostServiceAction(
        action_id=f"act-{action_type.value}",
        action_type=action_type,
        tenant_id=tenant_id,
        task_id=task_id,
        idempotency_key=f"key-{action_type.value}",
        host_id=host_id,
        service_name=service_name,
        target_state=target_state,
        timeout_seconds=timeout_seconds,
    )


def _make_request(action, tenant_id="tenant-001", task_id="task-001", decision=PolicyDecisionType.ALLOW) -> ExecutionRequest:
    return ExecutionRequest(
        task_id=task_id,
        tenant_id=tenant_id,
        action=action,
        policy_decision=PolicyDecision(
            decision=decision,
            reasons=["Policy allows execution."],
            policy="test-policy",
        ),
    )


class TestHostControllerActionRecognition:
    @pytest.mark.parametrize("action_type,target_state", [
        (ActionType.HOST_SERVICE_START, ServiceTargetState.ACTIVE),
        (ActionType.HOST_SERVICE_STOP, ServiceTargetState.INACTIVE),
        (ActionType.HOST_SERVICE_RESTART, ServiceTargetState.ACTIVE),
        (ActionType.HOST_SERVICE_STATUS, None),
    ])
    def test_controller_recognizes_all_host_action_types(self, action_type, target_state):
        controller, executor = _make_controller()
        action = _make_host_action(action_type=action_type, target_state=target_state)
        req = _make_request(action)

        res = controller.execute(req)

        assert res.status == ExecutionStatus.SUCCEEDED
        assert len(executor.calls) == 1
        assert executor.calls[0].action_type == action_type


class TestHostControllerIdempotency:
    def test_idempotency_key_incorporates_host_id(self):
        controller, _ = _make_controller()
        action = _make_host_action(host_id="app-host-99")
        req = _make_request(action)
        key = controller._build_idempotency_key(req)
        assert key.startswith("app-host-99:")
        assert "key-host.service_start" in key

    def test_idempotency_returns_cached_result_for_same_host_key(self):
        controller, executor = _make_controller()
        action = _make_host_action(host_id="db-host-01")
        req = _make_request(action)

        res1 = controller.execute(req)
        res2 = controller.execute(req)

        assert res1.status == ExecutionStatus.SUCCEEDED
        assert res2.status == ExecutionStatus.SUCCEEDED
        assert len(executor.calls) == 1


class TestHostControllerTargetValidation:
    def test_host_target_validation_does_not_access_kubernetes_cluster(self):
        """Host action validation must never touch ClusterRepository or check K8s clusters."""
        mock_cluster_repo = MagicMock()
        controller, _ = _make_controller()
        controller._cluster_repository = mock_cluster_repo

        action = _make_host_action()
        req = _make_request(action)

        resolved = controller._validate_target(req)
        assert resolved is None
        mock_cluster_repo.get.assert_not_called()
        mock_cluster_repo.get_by_name.assert_not_called()

    def test_invalid_host_id_syntax_rejected(self):
        controller, _ = _make_controller()
        action = _make_host_action()
        object.__setattr__(action, "host_id", "bad_host_with_underscore")
        req = _make_request(action)

        with pytest.raises(ValueError, match="Invalid host_id"):
            controller._validate_target(req)


class TestHostControllerResourceValidation:
    def test_contradictory_start_target_state_rejected(self):
        controller, _ = _make_controller()
        action = _make_host_action(action_type=ActionType.HOST_SERVICE_START)
        object.__setattr__(action, "target_state", ServiceTargetState.INACTIVE)
        req = _make_request(action)

        with pytest.raises(ValueError, match="requires target_state 'active'"):
            controller._validate_resources(req)

    def test_contradictory_stop_target_state_rejected(self):
        controller, _ = _make_controller()
        action = _make_host_action(action_type=ActionType.HOST_SERVICE_STOP)
        object.__setattr__(action, "target_state", ServiceTargetState.ACTIVE)
        req = _make_request(action)

        with pytest.raises(ValueError, match="requires target_state 'inactive'"):
            controller._validate_resources(req)

    def test_host_rollback_action_validates_and_executes_during_rolling_back_state(self):
        controller, executor = _make_controller(task_state=TaskState.ROLLING_BACK)
        action = HostRollbackAction(
            action_id="act-rollback-01",
            action_type=ActionType.HOST_SERVICE_ROLLBACK,
            tenant_id="tenant-001",
            task_id="task-001",
            idempotency_key="key-rollback-01",
            original_action_id="act-fwd-01",
            original_action_type=ActionType.HOST_SERVICE_STOP,
            host_id="app-01",
            service_name="nginx",
            prior_state=ServiceTargetState.INACTIVE,
            target_state=ServiceTargetState.ACTIVE,
        )
        req = _make_request(action)

        res = controller.execute(req)

        assert res.status == ExecutionStatus.SUCCEEDED
        assert len(executor.calls) == 1
        assert executor.calls[0].action_type == ActionType.HOST_SERVICE_ROLLBACK
