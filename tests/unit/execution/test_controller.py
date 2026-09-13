import pytest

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
    controller = ExecutionController(executor)

    result = controller.execute(make_request())

    assert result.status == ExecutionStatus.SUCCEEDED
    assert executor.calls == 1


def test_wrong_tenant_is_rejected_before_execution():
    executor = FakeExecutor()
    controller = ExecutionController(executor)

    request = make_request()

    request.tenant_id = "tenant-other"

    with pytest.raises(ValueError, match="tenant"):
        controller.execute(request)

    assert executor.calls == 0


def test_wrong_task_is_rejected_before_execution():
    executor = FakeExecutor()
    controller = ExecutionController(executor)

    request = make_request()

    request.action.task_id = "task-other"

    with pytest.raises(ValueError, match="task"):
        controller.execute(request)

    assert executor.calls == 0


def test_denied_policy_is_rejected_before_execution():
    executor = FakeExecutor()
    controller = ExecutionController(executor)

    request = make_request(policy=PolicyDecisionType.DENY)

    with pytest.raises(PermissionError, match="denied"):
        controller.execute(request)

    assert executor.calls == 0


def test_approval_required_without_approval_is_rejected():
    executor = FakeExecutor()
    controller = ExecutionController(executor)

    request = make_request(
        policy=PolicyDecisionType.REQUIRE_APPROVAL,
    )

    with pytest.raises(PermissionError, match="approval"):
        controller.execute(request)

    assert executor.calls == 0


def test_approved_request_can_execute():
    executor = FakeExecutor()
    controller = ExecutionController(executor)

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
    controller = ExecutionController(executor)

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
    controller = ExecutionController(executor)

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
    controller = ExecutionController(executor)

    request = make_request()

    request.action.action_type = "unsupported"

    with pytest.raises(PermissionError, match="not allowed"):
        controller.execute(request)

    assert executor.calls == 0