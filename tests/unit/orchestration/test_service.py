from unittest import result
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
from jarvis.domain.risk import RiskAssessment, RiskLevel , StepRisk , PlanRiskAssessment
from jarvis.planning.planner import PlanningError
from jarvis.domain.actions import DeploymentAction
from jarvis.planning.planner import user_id_to_uuid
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
    recovery_evaluator: Any | None = None,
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
        recovery_evaluator=recovery_evaluator,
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
    assert result.execution_step is not None
    assert result.execution_step.action == result.actions[0]
    assert (
        result.execution_step.rollback_action
        == result.plan_risk.rollback_plan[0]
    )
    assert (
        result.execution_step.rollback_action.source_action_id
        == result.execution_step.action.action_id
    )
    executor.execute.assert_called_once()


def test_staging_request_executes():
    executor = MagicMock()
    executor.execute.return_value = make_success_result()

    task_state_machine = TaskStateMachine()
    service = make_service(executor, task_state_machine)

    result = service.process(make_intent(environment="staging"))

    assert result.intent_risk.level.value == "medium"
    assert result.plan_risk.overall_risk_level == RiskLevel.LOW
    assert result.policy.decision == PolicyDecisionType.ALLOW
    assert result.approval is None
    assert result.execution is not None
    assert result.execution.status == ExecutionStatus.SUCCEEDED

    executor.execute.assert_called_once()

def test_production_request_is_rejected_by_stage_two_risk():
    executor = MagicMock()

    task_state_machine = TaskStateMachine()
    service = make_service(executor, task_state_machine)

    result = service.process(
        make_intent(environment="production")
    )

    assert result.intent_risk.level == RiskLevel.HIGH
    assert result.intent_risk.requires_approval is True

    assert result.plan_risk is not None
    assert result.plan_risk.overall_risk_level == RiskLevel.CRITICAL
    assert result.plan_risk.plan_matches_intent is True
    assert result.plan_risk.requires_approval is True

    assert result.policy is None
    assert result.approval is None
    assert result.execution is None
    assert result.simulation is None

    executor.execute.assert_not_called()

    task = task_state_machine.get_task(
        "request-001",
        tenant_id="tenant-001",
    )

    assert task.state == TaskState.REJECTED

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

def test_failed_execution_triggers_rollback():
    executor = MagicMock()

    failed_forward = ExecutionResult(
        task_id="request-123",
        action_id="request-123-deployment",
        status=ExecutionStatus.FAILED,
        message="Deployment failed.",
    )

    successful_rollback = ExecutionResult(
        task_id="request-123",
        action_id="request-123-deployment-rollback",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployment restored successfully.",
    )

    executor.execute.side_effect = [
        failed_forward,
        successful_rollback,
    ]

    task_state_machine = TaskStateMachine()

    service = make_service(
        executor,
        task_state_machine,
    )

    result = service.process(make_intent())

    assert result.execution == successful_rollback
    assert result.execution_step is not None

    assert executor.execute.call_count == 2

    first_request = executor.execute.call_args_list[0].args[0]
    second_request = executor.execute.call_args_list[1].args[0]

    assert first_request.action_type.value == "kubernetes.deploy_workload"
    assert second_request.action_type.value == "kubernetes.rollback_workload"

    assert second_request.source_action_id == first_request.action_id

    task = task_state_machine.get_task(
        result.intent.request_id,
        tenant_id=result.intent.tenant_id,
    )

    assert task.state == TaskState.ROLLED_BACK

def test_execution_timeout_transitions_to_timeout_before_rollback():
    executor = MagicMock()

    timed_out_forward = ExecutionResult(
        task_id="request-123",
        action_id="request-123-deployment",
        status=ExecutionStatus.FAILED,
        message="Execution timed out.",
        timed_out=True,
    )

    successful_rollback = ExecutionResult(
        task_id="request-123",
        action_id="request-123-deployment-rollback",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployment restored successfully.",
    )

    executor.execute.side_effect = [
        timed_out_forward,
        successful_rollback,
    ]

    task_state_machine = TaskStateMachine()
    transitions = []

    original_transition = task_state_machine.transition



    def recording_transition(
        task_id,
        new_state,
        *,
        tenant_id,
        reason=None,
        **kwargs,
    ):
        transitions.append(new_state)
        return original_transition(
            task_id,
            new_state,
            tenant_id=tenant_id,
            reason=reason,
            **kwargs,
        )

    task_state_machine.transition = recording_transition

    service = make_service(
        executor,
        task_state_machine,
    )

    result = service.process(make_intent())

    assert result.execution == successful_rollback
    assert executor.execute.call_count == 2

    task = task_state_machine.get_task(
        result.intent.request_id,
        tenant_id=result.intent.tenant_id,
    )

    assert task.state == TaskState.ROLLED_BACK
    assert TaskState.EXECUTION_TIMED_OUT in transitions
    assert TaskState.ROLLING_BACK in transitions
    assert transitions.index(TaskState.EXECUTION_TIMED_OUT) < transitions.index(
        TaskState.ROLLING_BACK
    )

def test_rollback_timeout_marks_task_as_rollback_timed_out():
    executor = MagicMock()

    failed_forward = ExecutionResult(
        task_id="request-123",
        action_id="request-123-deployment",
        status=ExecutionStatus.FAILED,
        message="Execution failed.",
    )

    timed_out_rollback = ExecutionResult(
        task_id="request-123",
        action_id="request-123-deployment-rollback",
        status=ExecutionStatus.FAILED,
        message="Rollback timed out.",
        timed_out=True,
    )

    executor.execute.side_effect = [
        failed_forward,
        timed_out_rollback,
    ]

    task_state_machine = TaskStateMachine()

    service = make_service(
        executor,
        task_state_machine,
    )

    result = service.process(make_intent())

    assert result.execution == timed_out_rollback
    assert executor.execute.call_count == 2

    task = task_state_machine.get_task(
        result.intent.request_id,
        tenant_id=result.intent.tenant_id,
    )

    assert task.state == TaskState.ROLLBACK_TIMED_OUT

def test_failed_execution_marks_rollback_failed_when_rollback_fails():
    executor = MagicMock()

    failed_forward = ExecutionResult(
        task_id="request-123",
        action_id="request-123-deployment",
        status=ExecutionStatus.FAILED,
        message="Deployment failed.",
    )

    failed_rollback = ExecutionResult(
        task_id="request-123",
        action_id="request-123-deployment-rollback",
        status=ExecutionStatus.FAILED,
        message="Rollback failed.",
    )

    executor.execute.side_effect = [
        failed_forward,
        failed_rollback,
    ]

    task_state_machine = TaskStateMachine()

    service = make_service(
        executor,
        task_state_machine,
    )

    result = service.process(make_intent())

    assert result.execution == failed_rollback
    assert result.execution_step is not None
    assert executor.execute.call_count == 2

    task = task_state_machine.get_task(
        result.intent.request_id,
        tenant_id=result.intent.tenant_id,
    )

    assert task.state == TaskState.ROLLBACK_FAILED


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
def test_critical_request_risk_is_blocked_before_planning():
    executor = MagicMock()
    planner = MagicMock()
    task_state_machine = TaskStateMachine()

    risk_engine = MagicMock()
    risk_engine.assess_intent.return_value = RiskAssessment(
        level=RiskLevel.CRITICAL,
        reasons=["Request is prohibited."],
        requires_approval=False,
        block=True,
        autonomous_execution_allowed=False,
    )

    service = M1OrchestrationService(
        planner=planner,
        risk_engine=risk_engine,
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=ExecutionController(
            executor,
            idempotency_store=InMemoryIdempotencyStore(),
            task_repository=task_state_machine._repository,
        ),
        task_state_machine=task_state_machine,
        simulation_service=SimulationService(),
    )

    result = service.process(make_intent())

    assert result.intent_risk.level == RiskLevel.CRITICAL
    assert result.intent_risk.block is True

    planner.create_plan.assert_not_called()
    executor.execute.assert_not_called()

    task = task_state_machine.get_task(
        "request-001",
        tenant_id="tenant-001",
    )

    assert task.state == TaskState.REJECTED


def test_high_request_risk_is_preserved_through_planning():
    executor = MagicMock()
    planner = MagicMock()
    task_state_machine = TaskStateMachine()

    planner.create_plan.return_value = [
        DeploymentAction(
            action_id="request-001-deployment",
            tenant_id="tenant-001",
            task_id="request-001",
            cluster="minikube",
            namespace="staging",
            workload_name="jarvis-demo",
            image_repository="jarvis-demo",
            image_tag="stable",
            replicas=1,
            schema_version="1.0",
            max_surge=1,
            max_unavailable=0,
            strategy="ROLLING",
            requested_by=user_id_to_uuid("user-001"),
            idempotency_key="request-001:deployment",
        )
    ]

    risk_engine = MagicMock()

    risk_engine.assess_intent.return_value = RiskAssessment(
        level=RiskLevel.HIGH,
        reasons=["Production is a high-impact environment."],
        requires_approval=True,
        block=False,
        autonomous_execution_allowed=False,
    )

    risk_engine.assess_plan.return_value = PlanRiskAssessment(
        overall_risk_level=RiskLevel.LOW,
        per_step_risk=[
            StepRisk(
                action_id="request-001-deployment",
                risk_level=RiskLevel.LOW,
                reasons=["Plan is reversible."],
            )
        ],
        requires_approval=False,
        approval_reason=None,
        plan_matches_intent=True,
        rollback_feasible=False,
        rollback_plan=None,
        aggregate_blast_radius="single_workload",
    )

    service = M1OrchestrationService(
        planner=planner,
        risk_engine=risk_engine,
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=ExecutionController(
            executor,
            idempotency_store=InMemoryIdempotencyStore(),
            task_repository=task_state_machine._repository,
        ),
        task_state_machine=task_state_machine,
        simulation_service=SimulationService(),
    )

    result = service.process(make_intent(environment="production"))

    assert result.intent_risk.level == RiskLevel.HIGH
    assert result.intent_risk.requires_approval is True

    assert result.actions
    assert result.plan_risk is not None
    assert result.plan_risk.overall_risk_level == RiskLevel.LOW

    task = task_state_machine.get_task("request-001", tenant_id="tenant-001")
    assert task.state == TaskState.AWAITING_APPROVAL
    assert task.execution_context is not None
    assert len(task.execution_context.actions) == 1
    assert task.execution_context.actions[0].action_id == "request-001-deployment"

    executor.execute.assert_not_called()