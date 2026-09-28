from uuid import uuid4

from jarvis.domain.actions import (
    DeploymentAction,
    RollbackAction,
)
from jarvis.domain.policy import (
    PolicyDecision,
    PolicyDecisionType,
)
from jarvis.domain.task import ExecutionContext


def test_execution_context_reconstructs_m1_action_types():
    action = DeploymentAction(
        action_id="action-deploy-1",
        task_id="task-1",
        tenant_id="tenant-1",
        idempotency_key="idem-deploy-1",
        cluster="minikube",
        namespace="development",
        workload_name="demo-service",
        image_repository="nginx",
        image_tag="1.27",
        requested_by=uuid4(),
    )

    rollback = RollbackAction(
        action_id="action-rollback-1",
        task_id="task-1",
        tenant_id="tenant-1",
        idempotency_key="idem-rollback-1",
        cluster="minikube",
        namespace="development",
        workload_name="demo-service",
        source_action_id=action.action_id,
        rollback_state_ref="task-1:action-deploy-1:rollback-state",
    )

    context = ExecutionContext(
        actions=[action],
        rollback_plan=[rollback],
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.REQUIRE_APPROVAL,
            reasons=["approval required"],
            policy="m1-production-approval",
        ),
    )

    raw = context.model_dump(mode="json")
    restored = ExecutionContext.model_validate(raw)

    assert isinstance(restored.actions[0], DeploymentAction)
    assert isinstance(restored.rollback_plan[0], RollbackAction)

    assert restored.actions[0].action_id == action.action_id
    assert restored.rollback_plan[0].source_action_id == action.action_id
    assert (
        restored.policy_decision.decision
        == PolicyDecisionType.REQUIRE_APPROVAL
    )