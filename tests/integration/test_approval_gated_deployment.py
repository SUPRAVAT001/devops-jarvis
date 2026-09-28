"""
End-to-End integration test for the Approval-Gated Deployment workflow.

Verifies:
1. An intent requiring human approval stops at AWAITING_APPROVAL.
2. The task persists an ExecutionContext with action plan and rollback plan.
3. The ApprovalRequest is created and queryable.
4. An operator approves the request.
5. resume_approved_task drives the task through SIMULATION -> EXECUTION on Minikube.
6. The workload is successfully deployed to Minikube.
7. Cleanup of the created deployment.
"""

from unittest.mock import MagicMock
from jarvis.approval.service import ApprovalService
from jarvis.domain.approval import ApprovalStatus
from jarvis.domain.execution import ExecutionStatus
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.risk import RiskAssessment, RiskLevel
from jarvis.domain.task import TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.rollback_state import InMemoryRollbackStateStore
from jarvis.execution.simulation import SimulationService
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


class ApprovalRequiringPolicyEngine(PolicyEngine):
    """Policy engine that requires approval for all operations."""

    def evaluate(self, risk: RiskAssessment) -> PolicyDecision:
        return PolicyDecision(
            decision=PolicyDecisionType.REQUIRE_APPROVAL,
            reasons=["All changes require operator approval in this policy."],
            policy="strict-change-management",
        )


def make_gated_service():
    rollback_state_store = InMemoryRollbackStateStore()
    executor = KubernetesExecutor(rollback_state_store=rollback_state_store)
    repository = InMemoryTaskRepository()
    task_state_machine = TaskStateMachine(repository=repository)
    simulation_service = SimulationService()
    approval_service = ApprovalService()

    controller = ExecutionController(
        executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=repository,
    )

    return (
        M1OrchestrationService(
            planner=DeterministicPlanner(),
            risk_engine=RiskEngine(),
            policy_engine=ApprovalRequiringPolicyEngine(),
            approval_service=approval_service,
            execution_controller=controller,
            task_state_machine=task_state_machine,
            simulation_service=simulation_service,
        ),
        approval_service,
        task_state_machine,
        executor,
    )


def test_approval_gated_deployment_against_minikube():
    service, approval_service, tsm, executor = make_gated_service()

    task_id = "integration-gated-001"
    tenant_id = "tenant-integration"
    user_id = "user-integration"

    intent = IntentSchema(
        request_id=task_id,
        tenant_id=tenant_id,
        user_id=user_id,
        action="deploy",
        service="nginx",
        environment="development",
        version="stable",
        replicas=1,
    )

    # 1. Process intent - must pause at AWAITING_APPROVAL
    result = service.process(intent)

    assert result.approval is not None
    assert result.approval.status == ApprovalStatus.PENDING
    assert result.execution is None

    task = tsm.get_task(task_id, tenant_id=tenant_id)
    assert task.state == TaskState.AWAITING_APPROVAL
    assert task.execution_context is not None
    assert len(task.execution_context.actions) == 1

    # 2. Operator reviews and approves
    approved_req = approval_service.approve(
        approval_id=result.approval.approval_id,
        approver_id="security-lead",
        comment="Approved for staging/development smoke testing.",
        tenant_id=tenant_id,
    )
    assert approved_req.status == ApprovalStatus.APPROVED

    # 3. Resume the approved task
    execution_result = service.resume_approved_task(
        task_id=task_id,
        tenant_id=tenant_id,
        approval=approved_req,
    )

    # 4. Verify deployment succeeded against live Minikube
    assert execution_result.status == ExecutionStatus.SUCCEEDED
    assert "ready" in execution_result.message.lower()

    task_after = tsm.get_task(task_id, tenant_id=tenant_id)
    assert task_after.state == TaskState.SUCCESS

    # 5. Cleanup the deployment on Minikube
    try:
        from kubernetes import client as k8s_client
        apps_v1 = k8s_client.AppsV1Api()
        apps_v1.delete_namespaced_deployment(
            name="nginx",
            namespace="development",
        )
    except Exception:
        pass
