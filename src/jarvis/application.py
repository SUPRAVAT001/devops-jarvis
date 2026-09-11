from jarvis.approval.service import ApprovalService
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.postgres_repository import PostgresTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


def create_m1_service() -> M1OrchestrationService:
    executor = KubernetesExecutor()
    controller = ExecutionController(executor)

    task_repository = PostgresTaskRepository()
    task_state_machine = TaskStateMachine(
        repository=task_repository,
    )

    return M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=controller,
        task_state_machine=task_state_machine,
    )