import pytest
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.domain.task import Task, TaskState
from jarvis.tasks import repository
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.domain.actions import DeploymentAction
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.execution import (
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
)
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.execution.controller import ExecutionController


class FakeExecutor:
    def __init__(self) -> None:
        self.calls = 0

    def execute(self, action: DeploymentAction) -> ExecutionResult:
        self.calls += 1

        return ExecutionResult(
            task_id=action.task_id,
            action_id=action.action_id,
            status=ExecutionStatus.SUCCEEDED,
            message="Fake execution succeeded.",
        )


class FailingExecutor(FakeExecutor):
    def execute(self, action: DeploymentAction) -> ExecutionResult:
        self.calls += 1

        return ExecutionResult(
            task_id=action.task_id,
            action_id=action.action_id,
            status=ExecutionStatus.FAILED,
            message="Fake execution failed.",
        )


def make_action(
    tenant_id: str = "tenant-001",
    task_id: str = "task-001",
) -> DeploymentAction:
    return DeploymentAction(

        action_id="action-001",
        action_type="kubernetes.deploy_workload",
        tenant_id=tenant_id,
        task_id=task_id,
        schema_version="1.0",
        idempotency_key=f"{task_id}:action-001",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        image_repository="payment-service",
        image_tag="1.0.0",
        replicas=1,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

def make_controller(
    executor: FakeExecutor,
    task_repository: InMemoryTaskRepository | None = None,
) -> ExecutionController:
    repository = task_repository or InMemoryTaskRepository()

    if not repository.exists(
        "task-001",
        tenant_id="tenant-001",
    ):
        repository.create(
            Task(
                task_id="task-001",
                tenant_id="tenant-001",
                user_id="user-001",
                state=TaskState.EXECUTING,
            )
        )

    return ExecutionController(
        executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=repository,
    )

def make_request(
    *,
    tenant_id: str = "tenant-001",
    task_id: str = "task-001",
    policy: PolicyDecisionType = PolicyDecisionType.ALLOW,
) -> ExecutionRequest:
    return ExecutionRequest(
        task_id=task_id,
        tenant_id=tenant_id,
        action=make_action(
            tenant_id=tenant_id,
            task_id=task_id,
        ),
        policy_decision=PolicyDecision(
            decision=policy,
            reasons=["Test policy decision."],
            policy="test-policy",
        ),
    )


def test_allowed_request_reaches_executor():
    executor = FakeExecutor()
    controller = make_controller(executor)

    result = controller.execute(make_request())

    assert result.status == ExecutionStatus.SUCCEEDED
    assert executor.calls == 1


def test_wrong_tenant_is_rejected_before_execution():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request()

    request.tenant_id = "tenant-other"

    with pytest.raises(ValueError, match="tenant"):
        controller.execute(request)

    assert executor.calls == 0


def test_wrong_task_is_rejected_before_execution():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request()

    request.action.task_id = "task-other"

    with pytest.raises(ValueError, match="task"):
        controller.execute(request)

    assert executor.calls == 0


def test_denied_policy_is_rejected_before_execution():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request(policy=PolicyDecisionType.DENY)

    with pytest.raises(PermissionError, match="denied"):
        controller.execute(request)

    assert executor.calls == 0


def test_approval_required_without_approval_is_rejected():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request(
        policy=PolicyDecisionType.REQUIRE_APPROVAL,
    )

    with pytest.raises(PermissionError, match="approval"):
        controller.execute(request)

    assert executor.calls == 0


def test_approved_request_can_execute():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request(
        policy=PolicyDecisionType.REQUIRE_APPROVAL,
    )

    approval = ApprovalRequest(
        approval_id="approval-001",
        task_id="task-001",
        action_id="action-001",
        tenant_id="tenant-001",
        requester_id="user-001",
        reason="Approved test operation.",
        status=ApprovalStatus.APPROVED,
    )

    result = controller.execute(
        request,
        approval=approval,
    )

    assert result.status == ExecutionStatus.SUCCEEDED
    assert executor.calls == 1


def test_wrong_approval_task_is_rejected():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request(
        policy=PolicyDecisionType.REQUIRE_APPROVAL,
    )

    approval = ApprovalRequest(
        approval_id="approval-001",
        task_id="task-other",
        action_id="action-001",
        tenant_id="tenant-001",
        requester_id="user-001",
        reason="Wrong task.",
        status=ApprovalStatus.APPROVED,
    )

    with pytest.raises(ValueError, match="task"):
        controller.execute(
            request,
            approval=approval,
        )

    assert executor.calls == 0


def test_wrong_approval_action_is_rejected():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request(
        policy=PolicyDecisionType.REQUIRE_APPROVAL,
    )

    approval = ApprovalRequest(
        approval_id="approval-001",
        task_id="task-001",
        action_id="action-other",
        tenant_id="tenant-001",
        requester_id="user-001",
        reason="Wrong action.",
        status=ApprovalStatus.APPROVED,
    )

    with pytest.raises(ValueError, match="action"):
        controller.execute(
            request,
            approval=approval,
        )

    assert executor.calls == 0
def test_unsupported_action_type_is_rejected_before_execution():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request()

    request.action.action_type = "unsupported"

    with pytest.raises(PermissionError, match="not allowed"):
        controller.execute(request)

    assert executor.calls == 0
def test_same_idempotency_key_returns_cached_result():
    executor = FakeExecutor()

    repository = InMemoryTaskRepository()
    repository.create(
        Task(
            task_id="task-001",
            tenant_id="tenant-001",
            user_id="user-001",
            state=TaskState.EXECUTING,
        )
    )

    store = InMemoryIdempotencyStore()

    controller = ExecutionController(
        executor,
        idempotency_store=store,
        task_repository=repository,
    )

    request = make_request()

    first_result = controller.execute(request)
    second_result = controller.execute(request)

    assert first_result == second_result
    assert executor.calls == 1


def test_different_idempotency_keys_can_execute():
    executor = FakeExecutor()

    repository = InMemoryTaskRepository()

    repository.create(
        Task(
            task_id="task-001",
            tenant_id="tenant-001",
            user_id="user-001",
            state=TaskState.EXECUTING,
        )
    )

    repository.create(
        Task(
            task_id="task-002",
            tenant_id="tenant-001",
            user_id="user-001",
            state=TaskState.EXECUTING,
        )
    )

    store = InMemoryIdempotencyStore()

    controller = ExecutionController(
        executor,
        idempotency_store=store,
        task_repository=repository,
    )

    first_request = make_request(task_id="task-001")
    second_request = make_request(task_id="task-002")

    first_result = controller.execute(first_request)
    second_result = controller.execute(second_request)

    assert first_result.status == ExecutionStatus.SUCCEEDED
    assert second_result.status == ExecutionStatus.SUCCEEDED
    assert executor.calls == 2


def test_failed_execution_result_is_cached():
    failing_executor = FailingExecutor()

    repository = InMemoryTaskRepository()
    repository.create(
        Task(
            task_id="task-001",
            tenant_id="tenant-001",
            user_id="user-001",
            state=TaskState.EXECUTING,
        )
    )

    store = InMemoryIdempotencyStore()

    controller = ExecutionController(
        failing_executor,
        idempotency_store=store,
        task_repository=repository,
    )

    request = make_request()

    first_result = controller.execute(request)
    second_result = controller.execute(request)

    assert first_result.status == ExecutionStatus.FAILED
    assert second_result == first_result
    assert failing_executor.calls == 1

def test_unsupported_cluster_is_rejected_before_execution():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request()
    request.action.cluster = "unknown-cluster"

    with pytest.raises(PermissionError, match="cluster"):
        controller.execute(request)

    assert executor.calls == 0


def test_unsupported_namespace_is_rejected_before_execution():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request()
    request.action.namespace = "unknown-namespace"

    with pytest.raises(PermissionError, match="namespace"):
        controller.execute(request)

    assert executor.calls == 0


def test_unsupported_image_repository_is_rejected_before_execution():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request()
    request.action.image_repository = "untrusted-image"

    with pytest.raises(PermissionError, match="Image repository"):
        controller.execute(request)

    assert executor.calls == 0


def test_invalid_image_tag_is_rejected_before_execution():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request()
    request.action.image_tag = "bad tag"

    with pytest.raises(ValueError, match="image tag"):
        controller.execute(request)

    assert executor.calls == 0


def test_excessive_replicas_are_rejected_before_execution():
    executor = FakeExecutor()
    controller = make_controller(executor)

    request = make_request()
    request.action.replicas = 6

    with pytest.raises(ValueError, match="replicas"):
        controller.execute(request)

    assert executor.calls == 0

def test_non_executable_task_state_is_rejected_before_execution():
    executor = FakeExecutor()
    repository = InMemoryTaskRepository()

    repository.create(
        Task(
            task_id="task-001",
            tenant_id="tenant-001",
            user_id="user-001",
            state=TaskState.CANCELLED,
        )
    )

    controller = make_controller(
        executor,
        task_repository=repository,
    )

    with pytest.raises(PermissionError, match="state"):
        controller.execute(make_request())

    assert executor.calls == 0


def test_executing_task_state_is_allowed():
    executor = FakeExecutor()
    repository = InMemoryTaskRepository()

    repository.create(
        Task(
            task_id="task-001",
            tenant_id="tenant-001",
            user_id="user-001",
            state=TaskState.EXECUTING,
        )
    )

    controller = make_controller(
        executor,
        task_repository=repository,
    )

    result = controller.execute(make_request())

    assert result.status == ExecutionStatus.SUCCEEDED
    assert executor.calls == 1