import pytest
from pydantic import ValidationError

from jarvis.domain.actions import DeploymentAction
from jarvis.domain.execution import (
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
)
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType


def make_action() -> DeploymentAction:
    return DeploymentAction(
        action_id="action-001",
        schema_version="1.0",
        action_type="kubernetes.deploy_workload",
        idempotency_key="task-001:action-001",
        tenant_id="tenant-001",
        task_id="task-001",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        image_repository="payment-service",
        image_tag="1.0.0",
        replicas=1,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )


def make_policy() -> PolicyDecision:
    return PolicyDecision(
        decision=PolicyDecisionType.ALLOW,
        reasons=["Low-risk development deployment is permitted."],
        policy="development-autonomous-deployment",
    )


def test_execution_request_can_be_created():
    request = ExecutionRequest(
        task_id="task-001",
        tenant_id="tenant-001",
        action=make_action(),
        policy_decision=make_policy(),
    )

    assert request.task_id == "task-001"
    assert request.tenant_id == "tenant-001"
    assert request.action.action_id == "action-001"


def test_execution_result_can_be_created():
    result = ExecutionResult(
        task_id="task-001",
        action_id="action-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployment completed successfully.",
    )

    assert result.status == ExecutionStatus.SUCCEEDED


def test_execution_status_rejects_unknown_value():
    with pytest.raises(ValidationError):
        ExecutionResult(
            task_id="task-001",
            action_id="action-001",
            status="unknown",
            message="Invalid status.",
        )


def test_execution_request_requires_tenant():
    with pytest.raises(ValidationError):
        ExecutionRequest(
            task_id="task-001",
            action=make_action(),
            policy_decision=make_policy(),
        )


def test_execution_result_requires_message():
    with pytest.raises(ValidationError):
        ExecutionResult(
            task_id="task-001",
            action_id="action-001",
            status=ExecutionStatus.FAILED,
        )
