from unittest.mock import MagicMock
from jarvis.execution import controller
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.approval.service import ApprovalService
from jarvis.domain.approval import ApprovalStatus
from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecisionType
from jarvis.execution.controller import ExecutionController
from jarvis.execution.simulation import SimulationService
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
import pytest
from jarvis.planning.planner import PlanningError
from jarvis.domain.task import TaskState
from jarvis.tasks.state_machine import TaskStateMachine
from jarvis.tasks.repository import InMemoryTaskRepository
def make_intent(
    *,
    environment: str = "development",
    replicas: int = 1,
) -> IntentSchema:
    return IntentSchema(
        request_id="request-001",
        tenant_id="tenant-001",
        user_id="user-001",
        action="deploy",
        service="jarvis-demo",
        environment=environment,
        version="stable",
        replicas=replicas,
    )


def make_service(
    fake_executor: MagicMock,
    task_state_machine: TaskStateMachine,
) -> M1OrchestrationService:
    execution_controller = ExecutionController(
        fake_executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=task_state_machine._repository,
    )

    return M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=execution_controller,
        task_state_machine=task_state_machine,
        simulation_service=SimulationService(),
    )

def make_success_result() -> ExecutionResult:
    return ExecutionResult(
        task_id="request-001",
        action_id="request-001-deployment",
        tenant_id="tenant-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployment is ready.",
    )


def test_low_risk_request_executes():
    executor = MagicMock()
    executor.execute.return_value = make_success_result()

    task_state_machine = TaskStateMachine()
    service = make_service(executor, task_state_machine)

    result = service.process(make_intent(environment="development"))

    assert result.policy.decision == PolicyDecisionType.ALLOW
    assert result.approval is None
    assert result.execution is not None
    assert result.execution.status == ExecutionStatus.SUCCEEDED

    executor.execute.assert_called_once()


def test_staging_request_executes():
    executor = MagicMock()
    executor.execute.return_value = make_success_result()

    task_state_machine = TaskStateMachine()
    service = make_service(executor, task_state_machine)

    result = service.process(make_intent(environment="staging"))

    assert result.intent_risk.level.value == "medium"
    assert result.plan_risk.level.value == "low"
    assert result.policy.decision == PolicyDecisionType.ALLOW
    assert result.approval is None
    assert result.execution is not None
    assert result.execution.status == ExecutionStatus.SUCCEEDED

    executor.execute.assert_called_once()

def test_production_request_is_rejected_by_m1_planner():
    executor = MagicMock()

    task_state_machine = TaskStateMachine()
    service = make_service(executor, task_state_machine)

    with pytest.raises(
        PlanningError,
        match="Production deployment planning is not enabled in M1",
    ):
        service.process(make_intent(environment="production"))

    executor.execute.assert_not_called()

'''def test_high_risk_plan_requires_approval():
    executor = MagicMock()

    service = make_service(executor)

    result = service.process(
        make_intent(
            environment="development",
            replicas=10,
        )
    )

    assert result.plan_risk.level.value == "medium"
    assert result.policy.decision == PolicyDecisionType.ALLOW
    assert result.execution is not None

    executor.execute.assert_not_called()
'''
def test_successful_request_reaches_task_success_state():
    executor = MagicMock()
    executor.execute.return_value = make_success_result()

    task_state_machine = TaskStateMachine()
    service = make_service(executor, task_state_machine)

    result = service.process(
        make_intent(environment="development")
    )

    task = task_state_machine.get_task(result.intent.request_id, tenant_id=result.intent.tenant_id  )

    assert task.state == TaskState.SUCCESS

def test_simulation_passes_before_execution():
    executor = MagicMock()
    executor.execute.return_value = make_success_result()

    simulation_service = MagicMock()
    simulation_service.simulate.return_value = MagicMock(
        passed=True,
        action_id="request-001-deployment",
        message="Simulation passed.",
    )

    task_state_machine = TaskStateMachine()
    repository = task_state_machine._repository

    service = M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=ExecutionController(
            executor,
            idempotency_store=InMemoryIdempotencyStore(),
            task_repository=repository,
        ),
        task_state_machine=task_state_machine,
        simulation_service=simulation_service,
    )

    result = service.process(make_intent())

    simulation_service.simulate.assert_called_once()
    executor.execute.assert_called_once()

    task = task_state_machine.get_task(
        result.intent.request_id,
        tenant_id=result.intent.tenant_id,
    )

    assert task.state == TaskState.SUCCESS


def test_simulation_failure_prevents_execution():
    executor = MagicMock()

    simulation_service = MagicMock()

    simulation_service.simulate.return_value = MagicMock(
        passed=False,
        action_id="request-001-deployment",
        message="Simulation failed.",
    )

    task_state_machine = TaskStateMachine()
    repository = task_state_machine._repository

    service = M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=ExecutionController(
            executor,
            idempotency_store=InMemoryIdempotencyStore(),
            task_repository=repository,
        ),
        task_state_machine=task_state_machine,
        simulation_service=simulation_service,
    )

    result = service.process(make_intent())

    simulation_service.simulate.assert_called_once()
    executor.execute.assert_not_called()

    task = task_state_machine.get_task(
        result.intent.request_id,
        tenant_id=result.intent.tenant_id,
    )

    assert task.state == TaskState.SIMULATION_FAILED
    assert result.execution is None
