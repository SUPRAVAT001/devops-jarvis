"""
Tests for the approval resume flow in M1OrchestrationService.

Covers:
  - resume_approved_task: happy path → SUCCESS
  - resume_approved_task: simulation fails post-approval → SIMULATION_FAILED
  - resume_approved_task: execution fails post-approval → ROLLED_BACK
  - resume_approved_task: wrong state → ValueError
  - resume_approved_task: missing execution_context → ValueError
  - resume_rejected_task: AWAITING_APPROVAL → REJECTED
  - resume_rejected_task: wrong state → ValueError
"""

from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from jarvis.approval.service import ApprovalService
from jarvis.domain.actions import DeploymentAction, RollbackAction
from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.risk import PlanRiskAssessment, RiskAssessment, RiskLevel, StepRisk
from jarvis.domain.task import ExecutionContext, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.simulation import SimulationService
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner, user_id_to_uuid
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------

def _make_deployment_action(task_id: str, tenant_id: str) -> DeploymentAction:
    return DeploymentAction(
        action_id=f"{task_id}-deploy",
        task_id=task_id,
        tenant_id=tenant_id,
        idempotency_key=f"{task_id}:deploy",
        cluster="minikube",
        namespace="development",
        workload_name="demo-service",
        image_repository="nginx",
        image_tag="stable",
        requested_by=user_id_to_uuid("user-resume-001"),
    )


def _make_rollback_action(
    action: DeploymentAction, task_id: str, tenant_id: str
) -> RollbackAction:
    return RollbackAction(
        action_id=f"{task_id}-rollback",
        task_id=task_id,
        tenant_id=tenant_id,
        idempotency_key=f"{task_id}:rollback",
        cluster="minikube",
        namespace="development",
        workload_name="demo-service",
        source_action_id=action.action_id,
        rollback_state_ref=f"{task_id}:{action.action_id}:rollback-state",
    )


def _make_policy() -> PolicyDecision:
    return PolicyDecision(
        decision=PolicyDecisionType.REQUIRE_APPROVAL,
        reasons=["High-risk operation requires human approval."],
        policy="high-risk-requires-approval",
    )


def _make_service(
    executor: MagicMock,
    task_state_machine: TaskStateMachine,
    simulation_service=None,
    recovery_evaluator=None,
) -> M1OrchestrationService:
    repository = task_state_machine._repository
    controller = ExecutionController(
        executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=repository,
    )
    return M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=controller,
        task_state_machine=task_state_machine,
        simulation_service=simulation_service or SimulationService(),
        recovery_evaluator=recovery_evaluator,
    )


def _put_task_awaiting_approval(
    task_state_machine: TaskStateMachine,
    *,
    task_id: str = "task-resume-001",
    tenant_id: str = "tenant-001",
) -> ExecutionContext:
    """Create a task and manually drive it to AWAITING_APPROVAL with a context."""
    task_state_machine.create_task(
        task_id=task_id,
        tenant_id=tenant_id,
        user_id="user-resume-001",
    )

    action = _make_deployment_action(task_id, tenant_id)
    rollback = _make_rollback_action(action, task_id, tenant_id)
    policy = _make_policy()

    ctx = ExecutionContext(
        actions=[action],
        rollback_plan=[rollback],
        policy_decision=policy,
    )

    for state in [
        TaskState.PARSING_INTENT,
        TaskState.INTENT_PARSED,
        TaskState.ASSESSING_REQUEST_RISK,
        TaskState.REQUEST_RISK_ASSESSED,
        TaskState.PLANNING,
        TaskState.PLAN_READY,
        TaskState.ASSESSING_PLAN_RISK,
        TaskState.PLAN_RISK_ASSESSED,
        TaskState.CHECKING_POLICY,
    ]:
        task_state_machine.transition(task_id, state, tenant_id=tenant_id)

    task_state_machine.transition(
        task_id,
        TaskState.AWAITING_APPROVAL,
        tenant_id=tenant_id,
        execution_context=ctx,
    )
    return ctx


# ---------------------------------------------------------------------------
# resume_approved_task — happy path
# ---------------------------------------------------------------------------

def test_resume_approved_task_drives_task_to_success():
    executor = MagicMock()
    executor.execute.return_value = ExecutionResult(
        task_id="task-resume-001",
        action_id="task-resume-001-deploy",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployment ready.",
    )

    tsm = TaskStateMachine()
    _put_task_awaiting_approval(tsm)
    service = _make_service(executor, tsm)

    result = service.resume_approved_task(
        task_id="task-resume-001",
        tenant_id="tenant-001",
    )

    assert result.status == ExecutionStatus.SUCCEEDED

    task = tsm.get_task("task-resume-001", tenant_id="tenant-001")
    assert task.state == TaskState.SUCCESS


def test_resume_approved_task_records_correct_state_sequence():
    executor = MagicMock()
    executor.execute.return_value = ExecutionResult(
        task_id="task-resume-001",
        action_id="task-resume-001-deploy",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployment ready.",
    )

    tsm = TaskStateMachine()
    _put_task_awaiting_approval(tsm)

    seen_states: list[TaskState] = []
    original_transition = tsm.transition

    def recording_transition(task_id, new_state, *, tenant_id, reason=None, **kw):
        seen_states.append(new_state)
        return original_transition(
            task_id, new_state, tenant_id=tenant_id, reason=reason, **kw
        )

    tsm.transition = recording_transition
    service = _make_service(executor, tsm)

    service.resume_approved_task(task_id="task-resume-001", tenant_id="tenant-001")

    assert TaskState.APPROVED in seen_states
    assert TaskState.SIMULATING in seen_states
    assert TaskState.SIMULATION_PASSED in seen_states
    assert TaskState.EXECUTING in seen_states
    assert TaskState.VERIFYING in seen_states
    assert TaskState.SUCCESS in seen_states


# ---------------------------------------------------------------------------
# resume_approved_task — simulation failure post-approval
# ---------------------------------------------------------------------------

def test_resume_approved_task_simulation_failure_blocks_execution():
    executor = MagicMock()
    sim = MagicMock()
    sim.simulate.return_value = MagicMock(
        passed=False,
        message="Namespace not allowed.",
        action_id="task-resume-001-deploy",
    )

    tsm = TaskStateMachine()
    _put_task_awaiting_approval(tsm)
    service = _make_service(executor, tsm, simulation_service=sim)

    result = service.resume_approved_task(
        task_id="task-resume-001",
        tenant_id="tenant-001",
    )

    assert result.status == ExecutionStatus.FAILED
    executor.execute.assert_not_called()

    task = tsm.get_task("task-resume-001", tenant_id="tenant-001")
    assert task.state == TaskState.SIMULATION_FAILED


# ---------------------------------------------------------------------------
# resume_approved_task — execution failure triggers rollback
# ---------------------------------------------------------------------------

def test_resume_approved_task_execution_failure_triggers_rollback():
    executor = MagicMock()
    executor.execute.side_effect = [
        ExecutionResult(
            task_id="task-resume-001",
            action_id="task-resume-001-deploy",
            status=ExecutionStatus.FAILED,
            message="Pod CrashLoopBackOff.",
        ),
        ExecutionResult(
            task_id="task-resume-001",
            action_id="task-resume-001-rollback",
            status=ExecutionStatus.SUCCEEDED,
            message="Rollback complete.",
        ),
    ]

    tsm = TaskStateMachine()
    _put_task_awaiting_approval(tsm)
    service = _make_service(executor, tsm)

    service.resume_approved_task(
        task_id="task-resume-001",
        tenant_id="tenant-001",
    )

    task = tsm.get_task("task-resume-001", tenant_id="tenant-001")
    assert task.state == TaskState.ROLLED_BACK
    assert executor.execute.call_count == 2


# ---------------------------------------------------------------------------
# resume_approved_task — guard conditions
# ---------------------------------------------------------------------------

def test_resume_approved_task_raises_for_wrong_state():
    executor = MagicMock()
    tsm = TaskStateMachine()
    tsm.create_task(
        task_id="task-resume-002",
        tenant_id="tenant-001",
        user_id="user-001",
    )
    service = _make_service(executor, tsm)

    with pytest.raises(ValueError, match="not awaiting approval"):
        service.resume_approved_task(
            task_id="task-resume-002",
            tenant_id="tenant-001",
        )


def test_resume_approved_task_raises_when_no_execution_context():
    executor = MagicMock()
    tsm = TaskStateMachine()
    tsm.create_task(
        task_id="task-resume-003",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    # Drive to AWAITING_APPROVAL manually WITHOUT an execution_context
    for state in [
        TaskState.PARSING_INTENT,
        TaskState.INTENT_PARSED,
        TaskState.ASSESSING_REQUEST_RISK,
        TaskState.REQUEST_RISK_ASSESSED,
        TaskState.PLANNING,
        TaskState.PLAN_READY,
        TaskState.ASSESSING_PLAN_RISK,
        TaskState.PLAN_RISK_ASSESSED,
        TaskState.CHECKING_POLICY,
        TaskState.AWAITING_APPROVAL,
    ]:
        tsm.transition("task-resume-003", state, tenant_id="tenant-001")

    service = _make_service(executor, tsm)

    with pytest.raises(ValueError, match="no persisted execution context"):
        service.resume_approved_task(
            task_id="task-resume-003",
            tenant_id="tenant-001",
        )


# ---------------------------------------------------------------------------
# resume_rejected_task
# ---------------------------------------------------------------------------

def test_resume_rejected_task_drives_task_to_rejected():
    executor = MagicMock()
    tsm = TaskStateMachine()
    _put_task_awaiting_approval(tsm)
    service = _make_service(executor, tsm)

    service.resume_rejected_task(
        task_id="task-resume-001",
        tenant_id="tenant-001",
        reason="Not approved by security team.",
    )

    task = tsm.get_task("task-resume-001", tenant_id="tenant-001")
    assert task.state == TaskState.REJECTED
    executor.execute.assert_not_called()


def test_resume_rejected_task_raises_for_wrong_state():
    executor = MagicMock()
    tsm = TaskStateMachine()
    tsm.create_task(
        task_id="task-resume-004",
        tenant_id="tenant-001",
        user_id="user-001",
    )
    service = _make_service(executor, tsm)

    with pytest.raises(ValueError, match="not awaiting approval"):
        service.resume_rejected_task(
            task_id="task-resume-004",
            tenant_id="tenant-001",
            reason="Test rejection.",
        )
