"""
Unit tests for Post-Execution Verification Gap closure in M1OrchestrationService.

Verifies:
1. Verified successful outcome permits transition from VERIFYING to SUCCESS.
2. Failed post-execution verification does NOT produce false success (triggers rollback).
3. Inconclusive or unavailable verification (UNKNOWN status) does NOT produce false success.
4. Recovery requiring intervention (rollback failure) transitions to ROLLBACK_FAILED.
5. Recovery evaluation is not duplicated through competing authorities (RecoveryEvaluator is sole authority).
6. Delayed or repeated recovery events do not corrupt terminal task state.
7. Existing approval-gated execution enforces post-execution verification upon resume.
8. Dependency degradation detected by RecoveryEvaluator triggers rollback.
9. Idempotency and execution controller governance remain intact.
"""

from unittest.mock import MagicMock
import pytest

from jarvis.approval.service import ApprovalService
from jarvis.domain.actions import DeploymentAction, RollbackAction
from jarvis.domain.approval import ApprovalStatus
from jarvis.domain.dependency_safety import (
    DependencyHealthStatus,
    DependencyNodeRef,
    DependencySafetyContext,
    DependencyVerificationResult,
)
from jarvis.domain.execution import ExecutionRequest, ExecutionResult, ExecutionStatus
from jarvis.domain.graph import NodeType
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.task import ExecutionContext, InvalidTaskTransition, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.simulation import SimulationService
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner, user_id_to_uuid
from jarvis.policy.engine import PolicyEngine
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


def _make_intent(
    *,
    request_id: str = "req-verify-001",
    environment: str = "development",
    service: str = "payment-service",
) -> IntentSchema:
    return IntentSchema(
        request_id=request_id,
        tenant_id="tenant-verify-001",
        user_id="user-verify-001",
        action="deploy",
        service=service,
        environment=environment,
        version="stable",
        replicas=1,
    )


def _make_service_with_evaluator(
    executor: MagicMock,
    tsm: TaskStateMachine,
    recovery_evaluator: RecoveryEvaluator,
) -> M1OrchestrationService:
    controller = ExecutionController(
        executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=tsm._repository,
    )
    return M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=controller,
        task_state_machine=tsm,
        simulation_service=SimulationService(),
        recovery_evaluator=recovery_evaluator,
    )


# ---------------------------------------------------------------------------
# 1. Verified successful outcome permits SUCCESS transition
# ---------------------------------------------------------------------------

def test_verified_successful_outcome_transitions_to_success():
    """Actuator succeeds AND RecoveryEvaluator verifies healthy -> TaskState.SUCCESS."""
    executor = MagicMock()
    executor.execute.return_value = ExecutionResult(
        task_id="req-verify-001",
        action_id="req-verify-001-deploy",
        tenant_id="tenant-verify-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployment applied.",
    )

    evaluator = RecoveryEvaluator(
        workload_checker=lambda name, ns: {
            "exists": True,
            "healthy": True,
            "spec_replicas": 1,
            "ready_replicas": 1,
            "available_replicas": 1,
            "has_crashes": False,
        }
    )

    tsm = TaskStateMachine()
    service = _make_service_with_evaluator(executor, tsm, evaluator)

    intent = _make_intent()
    result = service.process(intent)

    task = tsm.get_task(intent.request_id, tenant_id=intent.tenant_id)
    assert task.state == TaskState.SUCCESS
    assert result.verification is not None
    assert result.verification.passed is True
    assert result.verification.target_status == DependencyHealthStatus.HEALTHY


# ---------------------------------------------------------------------------
# 2. Failed post-execution verification does not produce false success
# ---------------------------------------------------------------------------

def test_failed_verification_triggers_rollback_not_success():
    """Actuator returned 0, but workload has crashes/unready pods -> rolls back, NEVER SUCCESS."""
    executor = MagicMock()
    # 1st call: forward deploy (succeeded actuator), 2nd call: rollback (succeeded)
    executor.execute.side_effect = [
        ExecutionResult(
            task_id="req-verify-002",
            action_id="req-verify-002-deploy",
            tenant_id="tenant-verify-001",
            status=ExecutionStatus.SUCCEEDED,
            message="Actuator command exited 0.",
        ),
        ExecutionResult(
            task_id="req-verify-002",
            action_id="req-verify-002-deploy-rollback",
            tenant_id="tenant-verify-001",
            status=ExecutionStatus.SUCCEEDED,
            message="Rollback succeeded.",
        ),
    ]

    # Outcome authority reports unhealthy (CrashLoopBackOff)
    evaluator = RecoveryEvaluator(
        workload_checker=lambda name, ns: {
            "exists": True,
            "healthy": False,
            "spec_replicas": 1,
            "ready_replicas": 0,
            "available_replicas": 0,
            "has_crashes": True,
        }
    )

    tsm = TaskStateMachine()
    seen_states: list[TaskState] = []
    orig_transition = tsm.transition

    def record_trans(task_id, new_state, *, tenant_id, reason=None, **kw):
        seen_states.append(new_state)
        return orig_transition(task_id, new_state, tenant_id=tenant_id, reason=reason, **kw)

    tsm.transition = record_trans
    service = _make_service_with_evaluator(executor, tsm, evaluator)

    intent = _make_intent(request_id="req-verify-002")
    result = service.process(intent)

    task = tsm.get_task(intent.request_id, tenant_id=intent.tenant_id)
    # INVARIANT: Must NEVER reach SUCCESS
    assert TaskState.SUCCESS not in seen_states
    assert TaskState.VERIFYING in seen_states
    assert TaskState.ROLLING_BACK in seen_states
    assert task.state == TaskState.ROLLED_BACK
    assert executor.execute.call_count == 2
    assert result.verification is not None
    assert result.verification.passed is False


# ---------------------------------------------------------------------------
# 3. Pending / inconclusive verification does not produce false success
# ---------------------------------------------------------------------------

def test_inconclusive_verification_fails_closed_to_rollback():
    """Cluster query returns error/unavailable (UNKNOWN status) -> fails closed, never SUCCESS."""
    executor = MagicMock()
    executor.execute.side_effect = [
        ExecutionResult(
            task_id="req-verify-003",
            action_id="req-verify-003-deploy",
            tenant_id="tenant-verify-001",
            status=ExecutionStatus.SUCCEEDED,
            message="Deployment applied.",
        ),
        ExecutionResult(
            task_id="req-verify-003",
            action_id="req-verify-003-deploy-rollback",
            tenant_id="tenant-verify-001",
            status=ExecutionStatus.SUCCEEDED,
            message="Rollback completed.",
        ),
    ]

    # Workload checker simulates cluster connectivity error
    evaluator = RecoveryEvaluator(
        workload_checker=lambda name, ns: {
            "exists": False,
            "healthy": False,
            "error": "dial tcp: connection refused",
        }
    )

    tsm = TaskStateMachine()
    service = _make_service_with_evaluator(executor, tsm, evaluator)

    intent = _make_intent(request_id="req-verify-003")
    result = service.process(intent)

    task = tsm.get_task(intent.request_id, tenant_id=intent.tenant_id)
    assert task.state == TaskState.ROLLED_BACK
    assert result.verification.passed is False
    assert result.verification.target_status == DependencyHealthStatus.UNKNOWN


# ---------------------------------------------------------------------------
# 4. Recovery requiring intervention is represented correctly
# ---------------------------------------------------------------------------

def test_verification_failure_with_failed_rollback_reaches_rollback_failed():
    """When verification fails and rollback execution also fails -> ROLLBACK_FAILED (intervention)."""
    executor = MagicMock()
    executor.execute.side_effect = [
        ExecutionResult(
            task_id="req-verify-004",
            action_id="req-verify-004-deploy",
            tenant_id="tenant-verify-001",
            status=ExecutionStatus.SUCCEEDED,
            message="Forward execution succeeded.",
        ),
        ExecutionResult(
            task_id="req-verify-004",
            action_id="req-verify-004-deploy-rollback",
            tenant_id="tenant-verify-001",
            status=ExecutionStatus.FAILED,
            message="Rollback command failed: resource conflict.",
        ),
    ]

    evaluator = RecoveryEvaluator(
        workload_checker=lambda name, ns: {
            "exists": True,
            "healthy": False,
            "has_crashes": True,
        }
    )

    tsm = TaskStateMachine()
    service = _make_service_with_evaluator(executor, tsm, evaluator)

    intent = _make_intent(request_id="req-verify-004")
    result = service.process(intent)

    task = tsm.get_task(intent.request_id, tenant_id=intent.tenant_id)
    assert task.state == TaskState.ROLLBACK_FAILED
    assert result.execution.status == ExecutionStatus.FAILED


# ---------------------------------------------------------------------------
# 5. Recovery evaluation is not duplicated through competing authorities
# ---------------------------------------------------------------------------

def test_recovery_evaluator_is_sole_authority():
    """Confirms RecoveryEvaluator.verify_dependencies controls the terminal transition."""
    executor = MagicMock()
    executor.execute.return_value = ExecutionResult(
        task_id="req-verify-005",
        action_id="req-verify-005-deploy",
        tenant_id="tenant-verify-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Actuator claimed success.",
    )

    mock_evaluator = MagicMock(spec=RecoveryEvaluator)
    mock_evaluator.verify_dependencies.return_value = DependencyVerificationResult(
        tenant_id="tenant-verify-001",
        action_id="req-verify-005-deploy",
        passed=True,
        target_status=DependencyHealthStatus.HEALTHY,
        upstream_status=DependencyHealthStatus.HEALTHY,
        downstream_status=DependencyHealthStatus.HEALTHY,
        unexpected_degradation=False,
        verification_failures=[],
    )

    tsm = TaskStateMachine()
    service = _make_service_with_evaluator(executor, tsm, mock_evaluator)

    intent = _make_intent(request_id="req-verify-005")
    service.process(intent)

    # RecoveryEvaluator must be called with tenant, workload, and namespace
    mock_evaluator.verify_dependencies.assert_called_once()
    call_kwargs = mock_evaluator.verify_dependencies.call_args.kwargs
    assert call_kwargs["tenant_id"] == "tenant-verify-001"
    assert call_kwargs["target_workload"] == "payment-service"


# ---------------------------------------------------------------------------
# 6. Delayed or repeated recovery events do not corrupt terminal state
# ---------------------------------------------------------------------------

def test_delayed_events_cannot_corrupt_terminal_state():
    """Once terminal state (SUCCESS or ROLLED_BACK) is reached, state machine blocks transitions."""
    executor = MagicMock()
    executor.execute.return_value = ExecutionResult(
        task_id="req-verify-006",
        action_id="req-verify-006-deploy",
        tenant_id="tenant-verify-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployed.",
    )

    evaluator = RecoveryEvaluator(
        workload_checker=lambda name, ns: {"exists": True, "healthy": True}
    )

    tsm = TaskStateMachine()
    service = _make_service_with_evaluator(executor, tsm, evaluator)

    intent = _make_intent(request_id="req-verify-006")
    service.process(intent)

    task = tsm.get_task(intent.request_id, tenant_id=intent.tenant_id)
    assert task.state == TaskState.SUCCESS

    # Attempting to re-transition from terminal SUCCESS raises InvalidTaskTransition
    with pytest.raises(InvalidTaskTransition):
        tsm.transition(intent.request_id, TaskState.ROLLING_BACK, tenant_id=intent.tenant_id)

    with pytest.raises(InvalidTaskTransition):
        tsm.transition(intent.request_id, TaskState.FAILED, tenant_id=intent.tenant_id)


# ---------------------------------------------------------------------------
# 7. Approval-gated execution enforces verification upon resume
# ---------------------------------------------------------------------------

def test_resume_approved_task_enforces_post_execution_verification():
    """resume_approved_task must verify outcome via RecoveryEvaluator before SUCCESS."""
    task_id = "task-resume-verify-001"
    tenant_id = "tenant-verify-001"

    deploy_action = DeploymentAction(
        action_id=f"{task_id}-deploy",
        task_id=task_id,
        tenant_id=tenant_id,
        idempotency_key=f"{task_id}:deploy",
        cluster="minikube",
        namespace="development",
        workload_name="demo-service",
        image_repository="nginx",
        image_tag="stable",
        requested_by=user_id_to_uuid("user-001"),
    )

    rollback_action = RollbackAction(
        action_id=f"{task_id}-rollback",
        task_id=task_id,
        tenant_id=tenant_id,
        idempotency_key=f"{task_id}:rollback",
        cluster="minikube",
        namespace="development",
        workload_name="demo-service",
        source_action_id=deploy_action.action_id,
        rollback_state_ref=f"{task_id}:rollback-ref",
    )

    exec_ctx = ExecutionContext(
        actions=[deploy_action],
        rollback_plan=[rollback_action],
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.REQUIRE_APPROVAL,
            reasons=["Human approval required."],
            policy="strict-policy",
        ),
    )

    # Scenario A: Verification fails post-approval
    executor = MagicMock()
    executor.execute.side_effect = [
        ExecutionResult(
            task_id=task_id,
            action_id=deploy_action.action_id,
            status=ExecutionStatus.SUCCEEDED,
            message="Actuator finished.",
        ),
        ExecutionResult(
            task_id=task_id,
            action_id=rollback_action.action_id,
            status=ExecutionStatus.SUCCEEDED,
            message="Rollback finished.",
        ),
    ]

    failing_evaluator = RecoveryEvaluator(
        workload_checker=lambda name, ns: {"exists": True, "healthy": False}
    )

    tsm = TaskStateMachine()
    task = tsm.create_task(task_id=task_id, tenant_id=tenant_id, user_id="user-001")
    task.state = TaskState.AWAITING_APPROVAL
    task.execution_context = exec_ctx

    service = _make_service_with_evaluator(executor, tsm, failing_evaluator)
    res = service.resume_approved_task(task_id=task_id, tenant_id=tenant_id)

    task_after = tsm.get_task(task_id, tenant_id=tenant_id)
    assert task_after.state == TaskState.ROLLED_BACK
    assert executor.execute.call_count == 2


# ---------------------------------------------------------------------------
# 8. Downstream degradation fails verification and triggers rollback
# ---------------------------------------------------------------------------

def test_downstream_degradation_fails_verification_and_triggers_rollback():
    """Target workload healthy, but downstream dependent degraded -> verification fails -> rollback."""
    executor = MagicMock()
    executor.execute.side_effect = [
        ExecutionResult(
            task_id="req-verify-008",
            action_id="req-verify-008-deploy",
            tenant_id="tenant-verify-001",
            status=ExecutionStatus.SUCCEEDED,
            message="Deployment applied.",
        ),
        ExecutionResult(
            task_id="req-verify-008",
            action_id="req-verify-008-deploy-rollback",
            tenant_id="tenant-verify-001",
            status=ExecutionStatus.SUCCEEDED,
            message="Rollback complete.",
        ),
    ]

    # Target is healthy, but web-frontend downstream is degraded
    def mock_checker(name, ns):
        if name == "web-frontend":
            return {"exists": True, "healthy": False}
        return {"exists": True, "healthy": True}

    evaluator = RecoveryEvaluator(workload_checker=mock_checker)

    downstream_ref = DependencyNodeRef(
        node_id="n-down-1",
        name="web-frontend",
        node_type=NodeType.WORKLOAD,
        namespace="development",
        relationship_type="routes_to",
        depth=1,
        is_direct=True,
        health_status=DependencyHealthStatus.HEALTHY,  # was healthy before
    )
    dep_ctx = DependencySafetyContext(
        tenant_id="tenant-verify-001",
        target_resource="payment-service",
        target_workload="payment-service",
        direct_downstream_dependents=[downstream_ref],
    )

    tsm = TaskStateMachine()
    service = _make_service_with_evaluator(executor, tsm, evaluator)

    intent = _make_intent(request_id="req-verify-008")
    result = service.process(intent, dependency_context=dep_ctx)

    task = tsm.get_task(intent.request_id, tenant_id=intent.tenant_id)
    assert task.state == TaskState.ROLLED_BACK
    assert result.verification.passed is False
    assert result.verification.unexpected_degradation is True
