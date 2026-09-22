from jarvis.approval.service import ApprovalService
from jarvis.domain.execution import ExecutionStatus
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecisionType
from jarvis.domain.risk import RiskLevel
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.simulation import SimulationService
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.state_machine import TaskStateMachine
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.execution.rollback_state import InMemoryRollbackStateStore
def make_controller(
    executor: KubernetesExecutor,
    repository: InMemoryTaskRepository,
) -> ExecutionController:
    return ExecutionController(
        executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=repository,
    )


def make_service() -> M1OrchestrationService:
    rollback_state_store = InMemoryRollbackStateStore()
    executor = KubernetesExecutor(
        rollback_state_store=rollback_state_store,
    )

    repository = InMemoryTaskRepository()
    task_state_machine = TaskStateMachine(repository=repository)
    simulation_service = SimulationService()

    controller = make_controller(executor, repository)

    return M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=controller,
        task_state_machine=task_state_machine,
        simulation_service=simulation_service,
    )

def test_m1_deployment_pipeline_against_minikube():
    intent = IntentSchema(
        request_id="integration-001",
        tenant_id="tenant-integration",
        user_id="user-integration",
        action="deploy",
        service="nginx",
        environment="development",
        version="stable",
        replicas=1,
    )

    service = make_service()

    result = service.process(intent)

    assert len(result.actions) == 1
    assert result.actions[0].workload_name == "nginx"

    assert result.intent_risk.level.value == "low"
    assert result.plan_risk.overall_risk_level == RiskLevel.LOW
    assert result.policy.decision == PolicyDecisionType.ALLOW

    assert result.approval is None

    assert result.execution is not None
    assert result.execution.status == ExecutionStatus.SUCCEEDED
    assert "ready" in result.execution.message.lower()
