from jarvis.approval.service import ApprovalService
from jarvis.execution.postgres_idempotency import PostgresIdempotencyStore
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.approval.postgres_repository import PostgresApprovalRepository
from jarvis.tasks.postgres_repository import PostgresTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine
from jarvis.execution.simulation import SimulationService
from jarvis.execution.postgres_rollback_state import PostgresRollbackStateStore
def create_m1_service() -> M1OrchestrationService:
    rollback_state_store = PostgresRollbackStateStore()
    executor = KubernetesExecutor(
        rollback_state_store=rollback_state_store,
    )
    task_repository = PostgresTaskRepository()

    task_state_machine = TaskStateMachine(
        repository=task_repository,
    )
    simulationService = SimulationService()
    

    controller = ExecutionController(
        executor,
        idempotency_store=PostgresIdempotencyStore(),
        task_repository=task_repository,
    )

    return M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(
            repository=PostgresApprovalRepository(),
        ),
        execution_controller=controller,
        task_state_machine=task_state_machine,
        simulation_service=simulationService,
    )