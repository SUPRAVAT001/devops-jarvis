from jarvis.domain.actions import DeploymentAction, RollbackAction
from jarvis.domain.execution_step import ExecutionStep


def make_deployment_action() -> DeploymentAction:
    return DeploymentAction(
        schema_version="1.0",
        action_id="deployment-1",
        action_type="kubernetes.deploy_workload",
        tenant_id="tenant-1",
        task_id="task-1",
        idempotency_key="task-1:deployment",
        cluster="minikube",
        namespace="development",
        workload_name="orders",
        image_repository="orders",
        image_tag="v1",
        replicas=2,
        strategy="ROLLING",
        max_surge=1,
        max_unavailable=0,
        requested_by="11111111-1111-1111-1111-111111111111",
    )


def make_rollback_action() -> RollbackAction:
    return RollbackAction(
        schema_version="1.0",
        action_id="rollback-1",
        action_type="kubernetes.rollback_workload",
        tenant_id="tenant-1",
        task_id="task-1",
        idempotency_key="task-1:deployment-1:rollback",
        cluster="minikube",
        namespace="development",
        workload_name="orders",
        source_action_id="deployment-1",
        rollback_state_ref="task-1:deployment-1:rollback-state",
    )


def test_execution_step_keeps_forward_and_rollback_actions() -> None:
    deployment = make_deployment_action()
    rollback = make_rollback_action()

    step = ExecutionStep(
        task_id="task-1",
        tenant_id="tenant-1",
        action=deployment,
        rollback_action=rollback,
    )

    assert step.task_id == "task-1"
    assert step.tenant_id == "tenant-1"
    assert step.action == deployment
    assert step.rollback_action == rollback


def test_execution_step_requires_matching_rollback_source_action() -> None:
    deployment = make_deployment_action()
    rollback = make_rollback_action()

    step = ExecutionStep(
        task_id="task-1",
        tenant_id="tenant-1",
        action=deployment,
        rollback_action=rollback,
    )

    assert step.rollback_action.source_action_id == step.action.action_id


def test_execution_step_exposes_rollback_state_reference() -> None:
    step = ExecutionStep(
        task_id="task-1",
        tenant_id="tenant-1",
        action=make_deployment_action(),
        rollback_action=make_rollback_action(),
    )

    assert (
        step.rollback_action.rollback_state_ref
        == "task-1:deployment-1:rollback-state"
    )
