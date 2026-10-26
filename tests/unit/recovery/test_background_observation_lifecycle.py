"""
Tests for Background SRE Verification & Task Lifecycle Integration.

Covers the 10 required regression scenarios:
1. Tasks without extended observation retain their established successful completion behavior.
2. Tasks requiring extended observation do not become successful prematurely.
3. Successful background observation produces the appropriate final lifecycle outcome.
4. Confirmed observation failure follows the established recovery policy.
5. Inconclusive or unavailable observation cannot produce false success.
6. Duplicate completion events are handled idempotently.
7. Delayed events cannot corrupt terminal task states.
8. Tenant or task identity mismatches cannot update another task.
9. Observation failures do not bypass ExecutionController for infrastructure mutations.
10. Existing worker, reconciliation, and approval-resume flows remain compatible.
"""

from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, Mock

import pytest

from jarvis.approval.service import ApprovalService
from jarvis.control_loop.events import ControlLoopEvent, ControlLoopEventType
from jarvis.control_loop.reconciliation import WorkflowReconciliationService
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.intent import IntentSchema
from jarvis.domain.observability import EventSeverity
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.reconciliation import ReconciliationOutcome
from jarvis.domain.recovery import (
    RecoveryEvaluationResult,
    RecoveryObservation,
    RecoveryStatus,
)
from jarvis.domain.task import ExecutionContext, Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.simulation import SimulationResult, SimulationService
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.recovery.autonomous_policy import AutonomousExecutionPolicy
from jarvis.recovery.config import RecoveryConfig
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.recovery.loop_protection import RemediationLoopProtection
from jarvis.recovery.service import SelfHealingService
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


class InMemoryRecoveryRepository:
    def __init__(self):
        self._observations: dict[tuple[str, str], RecoveryObservation] = {}

    def save(self, observation: RecoveryObservation) -> RecoveryObservation:
        self._observations[(observation.tenant_id, observation.incident_id)] = observation
        return observation

    def get_by_incident_id(self, incident_id: str, *, tenant_id: str, for_update: bool = False) -> RecoveryObservation | None:
        return self._observations.get((tenant_id, incident_id))

    def update_evaluation(
        self,
        observation_id: str,
        *,
        tenant_id: str,
        status: RecoveryStatus,
        summary: str | None = None,
        signals_verified: list[str] | None = None,
        signals_failed: list[str] | None = None,
        escalation_reason: str | None = None,
    ) -> RecoveryObservation:
        for (t_id, inc_id), obs in self._observations.items():
            if t_id == tenant_id and obs.observation_id == observation_id:
                obs.status = status
                obs.evaluation_summary = summary
                obs.last_evaluated_at = datetime.now(timezone.utc)
                if escalation_reason is not None:
                    obs.escalation_reason = escalation_reason
                meta = dict(obs.metadata)
                if signals_verified is not None:
                    meta["signals_verified"] = signals_verified
                if signals_failed is not None:
                    meta["signals_failed"] = signals_failed
                obs.metadata = meta
                return obs
        raise ValueError(f"Observation '{observation_id}' not found for tenant '{tenant_id}'.")


class InMemoryIncidentRepository:
    def __init__(self):
        self._incidents: dict[tuple[str, str], Incident] = {}

    def save(self, incident: Incident) -> Incident:
        self._incidents[(incident.tenant_id, incident.incident_id)] = incident
        return incident

    def get_by_id(self, incident_id: str, *, tenant_id: str) -> Incident | None:
        return self._incidents.get((tenant_id, incident_id))

    def update(self, incident: Incident) -> Incident:
        self._incidents[(incident.tenant_id, incident.incident_id)] = incident
        return incident


class InMemoryRCARepository:
    def __init__(self):
        self._rcas = {}

    def get_latest_for_incident(self, tenant_id: str, incident_id: str):
        return None


def make_test_intent(request_id: str = "req-001", tenant_id: str = "tenant-001") -> IntentSchema:
    return IntentSchema(
        request_id=request_id,
        tenant_id=tenant_id,
        user_id="user-001",
        action="deploy",
        service="payment-service",
        environment="development",
        version="v1.2.0",
        replicas=1,
    )


def make_test_incident(
    incident_id: str = "inc-001",
    tenant_id: str = "tenant-001",
    service: str = "payment-service",
    workload: str = "payment-service",
    status: IncidentStatus = IncidentStatus.OPEN,
) -> Incident:
    now = datetime.now(timezone.utc)
    return Incident(
        incident_id=incident_id,
        tenant_id=tenant_id,
        environment="development",
        namespace="development",
        service=service,
        workload=workload,
        severity=EventSeverity.CRITICAL,
        status=status,
        title=f"Incident {incident_id}",
        summary=f"Incident summary for {incident_id}",
        started_at=now,
        last_observed_at=now,
        dedup_key=f"dedup-{incident_id}",
        evidence=[],
    )


def make_test_task(
    task_id: str,
    tenant_id: str,
    state: TaskState = TaskState.VERIFYING,
) -> Task:
    return Task(
        task_id=task_id,
        tenant_id=tenant_id,
        user_id="user-001",
        state=state,
    )


def make_test_orchestration_service(
    task_state_machine: TaskStateMachine,
    executor: Any = None,
    recovery_evaluator: Any = None,
) -> M1OrchestrationService:
    if executor is None:
        executor = Mock()
        executor.execute.return_value = ExecutionResult(
            task_id="test",
            action_id="test-action",
            status=ExecutionStatus.SUCCEEDED,
            message="Action executed successfully",
            tenant_id="tenant-001",
        )
    exec_ctrl = ExecutionController(
        executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=task_state_machine._repository,
    )
    sim_svc = SimulationService()
    sim_svc.simulate = Mock(return_value=SimulationResult(
        action_id="test-action",
        passed=True,
        checks={"schema": True, "policy": True},
        message="Simulation passed",
    ))
    return M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=exec_ctrl,
        task_state_machine=task_state_machine,
        simulation_service=sim_svc,
        recovery_evaluator=recovery_evaluator,
    )


def test_1_tasks_without_extended_observation_retain_successful_completion():
    """Scenario 1: Tasks without extended observation transition immediately to SUCCESS."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    orch_svc = make_test_orchestration_service(tsm)

    intent = make_test_intent("task-one-shot")
    result = orch_svc.process(intent, requires_observation=False)

    assert result.execution is not None
    assert result.execution.status == ExecutionStatus.SUCCEEDED
    task = tsm.get_task("task-one-shot", tenant_id="tenant-001")
    assert task.state == TaskState.SUCCESS


def test_2_tasks_requiring_extended_observation_do_not_become_successful_prematurely():
    """Scenario 2: Tasks requiring extended observation remain in VERIFYING, not SUCCESS."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    orch_svc = make_test_orchestration_service(tsm)

    intent = make_test_intent("task-remediation")
    result = orch_svc.process(
        intent,
        incident_id="inc-100",
        requires_observation=True,
    )

    assert result.execution is not None
    assert result.execution.status == ExecutionStatus.SUCCEEDED
    # Immediate post-execution verification passed:
    assert result.verification is not None
    assert result.verification.passed is True
    # Invariant: task must NOT be marked SUCCESS prematurely!
    task = tsm.get_task("task-remediation", tenant_id="tenant-001")
    assert task.state == TaskState.VERIFYING
    assert task.state != TaskState.SUCCESS


def test_3_successful_background_observation_produces_success_task_outcome():
    """Scenario 3: Successful background observation updates task from VERIFYING to SUCCESS."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    incident_repo = InMemoryIncidentRepository()
    recovery_repo = InMemoryRecoveryRepository()

    now = datetime.now(timezone.utc)
    tenant_id = "tenant-001"
    incident_id = "inc-200"
    task_id = "task-remed-200"

    task = make_test_task(task_id, tenant_id, state=TaskState.VERIFYING)
    task_repo.create(task)

    incident = make_test_incident(incident_id, tenant_id, status=IncidentStatus.OPEN)
    incident_repo.save(incident)

    evaluator = RecoveryEvaluator(workload_checker=lambda w, ns: {
        "exists": True,
        "healthy": True,
        "spec_replicas": 1,
        "ready_replicas": 1,
        "available_replicas": 1,
        "has_crashes": False,
        "pods": [{"name": "pod-1", "ready": True, "restart_count": 0}],
    })

    self_healing_svc = SelfHealingService(
        recovery_repo=recovery_repo,
        incident_repo=incident_repo,
        rca_repo=InMemoryRCARepository(),
        evaluator=evaluator,
        loop_protection=RemediationLoopProtection(),
        autonomous_policy=AutonomousExecutionPolicy(),
        config=RecoveryConfig(observation_window_seconds=10),
        task_state_machine=tsm,
    )

    self_healing_svc.start_observation(
        tenant_id=tenant_id,
        incident_id=incident_id,
        proposal_id="prop-200",
        task_id=task_id,
    )

    # Window elapsed: evaluate recovery
    obs, eval_result = self_healing_svc.evaluate_incident_recovery(
        tenant_id=tenant_id,
        incident_id=incident_id,
        current_time=now + timedelta(seconds=15),
    )

    assert eval_result.status == RecoveryStatus.RECOVERED
    assert eval_result.is_recovered is True
    # Incident resolved
    assert incident.status == IncidentStatus.RESOLVED
    # Task transitioned to SUCCESS!
    task = tsm.get_task(task_id, tenant_id=tenant_id)
    assert task.state == TaskState.SUCCESS


def test_4_confirmed_observation_failure_follows_established_recovery_policy():
    """Scenario 4: Confirmed observation failure that triggers escalation marks task FAILED."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    incident_repo = InMemoryIncidentRepository()
    recovery_repo = InMemoryRecoveryRepository()

    now = datetime.now(timezone.utc)
    tenant_id = "tenant-001"
    incident_id = "inc-400"
    task_id = "task-remed-400"

    task = make_test_task(task_id, tenant_id, state=TaskState.VERIFYING)
    task_repo.create(task)

    incident = make_test_incident(incident_id, tenant_id, status=IncidentStatus.OPEN)
    incident_repo.save(incident)

    # Workload stays unhealthy
    evaluator = RecoveryEvaluator(workload_checker=lambda w, ns: {
        "exists": True,
        "healthy": False,
        "spec_replicas": 1,
        "ready_replicas": 0,
        "available_replicas": 0,
        "has_crashes": True,
        "pods": [{"name": "pod-1", "ready": False, "restart_count": 5}],
    })

    # max_attempts = 1 so failure immediately escalates
    config = RecoveryConfig(observation_window_seconds=10, max_remediation_attempts=1)
    self_healing_svc = SelfHealingService(
        recovery_repo=recovery_repo,
        incident_repo=incident_repo,
        rca_repo=InMemoryRCARepository(),
        evaluator=evaluator,
        loop_protection=RemediationLoopProtection(),
        autonomous_policy=AutonomousExecutionPolicy(),
        config=config,
        task_state_machine=tsm,
    )

    self_healing_svc.start_observation(
        tenant_id=tenant_id,
        incident_id=incident_id,
        proposal_id="prop-400",
        task_id=task_id,
    )

    obs, eval_result = self_healing_svc.evaluate_incident_recovery(
        tenant_id=tenant_id,
        incident_id=incident_id,
        current_time=now + timedelta(seconds=5),
    )

    assert eval_result.status == RecoveryStatus.ESCALATED
    assert incident.status == IncidentStatus.ESCALATED
    task = tsm.get_task(task_id, tenant_id=tenant_id)
    assert task.state == TaskState.FAILED


def test_5_inconclusive_or_unavailable_observation_cannot_produce_false_success():
    """Scenario 5: Inconclusive (missing telemetry) or active observation does not produce success."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    incident_repo = InMemoryIncidentRepository()
    recovery_repo = InMemoryRecoveryRepository()

    now = datetime.now(timezone.utc)
    tenant_id = "tenant-001"
    incident_id = "inc-500"
    task_id = "task-remed-500"

    task = make_test_task(task_id, tenant_id, state=TaskState.VERIFYING)
    task_repo.create(task)

    incident = make_test_incident(incident_id, tenant_id, status=IncidentStatus.OPEN)
    incident_repo.save(incident)

    # Workload query error (unavailable cluster telemetry)
    evaluator = RecoveryEvaluator(workload_checker=lambda w, ns: {
        "exists": False,
        "healthy": False,
        "error": "Cluster API unavailable",
    })

    self_healing_svc = SelfHealingService(
        recovery_repo=recovery_repo,
        incident_repo=incident_repo,
        rca_repo=InMemoryRCARepository(),
        evaluator=evaluator,
        loop_protection=RemediationLoopProtection(),
        autonomous_policy=AutonomousExecutionPolicy(),
        config=RecoveryConfig(observation_window_seconds=30),
        task_state_machine=tsm,
    )

    self_healing_svc.start_observation(
        tenant_id=tenant_id,
        incident_id=incident_id,
        proposal_id="prop-500",
        task_id=task_id,
    )

    obs, eval_result = self_healing_svc.evaluate_incident_recovery(
        tenant_id=tenant_id,
        incident_id=incident_id,
        current_time=now + timedelta(seconds=5),
    )

    assert eval_result.status == RecoveryStatus.INSUFFICIENT_EVIDENCE
    assert eval_result.is_recovered is False
    # Task remains in VERIFYING, never marked SUCCESS
    task = tsm.get_task(task_id, tenant_id=tenant_id)
    assert task.state == TaskState.VERIFYING


def test_6_duplicate_completion_events_handled_idempotently():
    """Scenario 6: Multiple evaluation passes on terminal observation do not corrupt state."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    incident_repo = InMemoryIncidentRepository()
    recovery_repo = InMemoryRecoveryRepository()

    now = datetime.now(timezone.utc)
    tenant_id = "tenant-001"
    incident_id = "inc-600"
    task_id = "task-remed-600"

    task = make_test_task(task_id, tenant_id, state=TaskState.VERIFYING)
    task_repo.create(task)

    incident = make_test_incident(incident_id, tenant_id, status=IncidentStatus.OPEN)
    incident_repo.save(incident)

    evaluator = RecoveryEvaluator(workload_checker=lambda w, ns: {
        "exists": True,
        "healthy": True,
        "spec_replicas": 1,
        "ready_replicas": 1,
        "available_replicas": 1,
        "has_crashes": False,
        "pods": [{"name": "pod-1", "ready": True, "restart_count": 0}],
    })

    self_healing_svc = SelfHealingService(
        recovery_repo=recovery_repo,
        incident_repo=incident_repo,
        rca_repo=InMemoryRCARepository(),
        evaluator=evaluator,
        loop_protection=RemediationLoopProtection(),
        autonomous_policy=AutonomousExecutionPolicy(),
        config=RecoveryConfig(observation_window_seconds=10),
        task_state_machine=tsm,
    )

    self_healing_svc.start_observation(
        tenant_id=tenant_id,
        incident_id=incident_id,
        proposal_id="prop-600",
        task_id=task_id,
    )

    # First pass: transitions to RECOVERED and task to SUCCESS
    obs1, res1 = self_healing_svc.evaluate_incident_recovery(
        tenant_id=tenant_id,
        incident_id=incident_id,
        current_time=now + timedelta(seconds=15),
    )
    assert res1.status == RecoveryStatus.RECOVERED
    assert tsm.get_task(task_id, tenant_id=tenant_id).state == TaskState.SUCCESS

    # Second pass (duplicate call): idempotent return, no exception, state unchanged
    obs2, res2 = self_healing_svc.evaluate_incident_recovery(
        tenant_id=tenant_id,
        incident_id=incident_id,
        current_time=now + timedelta(seconds=20),
    )
    assert res2.status == RecoveryStatus.RECOVERED
    assert tsm.get_task(task_id, tenant_id=tenant_id).state == TaskState.SUCCESS


def test_7_delayed_events_cannot_corrupt_terminal_task_states():
    """Scenario 7: Observation evaluations cannot alter tasks already in terminal states."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    incident_repo = InMemoryIncidentRepository()
    recovery_repo = InMemoryRecoveryRepository()

    now = datetime.now(timezone.utc)
    tenant_id = "tenant-001"
    incident_id = "inc-700"
    task_id = "task-remed-700"

    # Pre-create task already CANCELLED (terminal state)
    task = make_test_task(task_id, tenant_id, state=TaskState.CANCELLED)
    task_repo.create(task)

    incident = make_test_incident(incident_id, tenant_id, status=IncidentStatus.OPEN)
    incident_repo.save(incident)

    evaluator = RecoveryEvaluator(workload_checker=lambda w, ns: {
        "exists": True,
        "healthy": True,
        "spec_replicas": 1,
        "ready_replicas": 1,
        "available_replicas": 1,
        "has_crashes": False,
        "pods": [{"name": "pod-1", "ready": True, "restart_count": 0}],
    })

    self_healing_svc = SelfHealingService(
        recovery_repo=recovery_repo,
        incident_repo=incident_repo,
        rca_repo=InMemoryRCARepository(),
        evaluator=evaluator,
        loop_protection=RemediationLoopProtection(),
        autonomous_policy=AutonomousExecutionPolicy(),
        config=RecoveryConfig(observation_window_seconds=10),
        task_state_machine=tsm,
    )

    self_healing_svc.start_observation(
        tenant_id=tenant_id,
        incident_id=incident_id,
        proposal_id="prop-700",
        task_id=task_id,
    )

    # Observation passes, but task is CANCELLED
    obs, res = self_healing_svc.evaluate_incident_recovery(
        tenant_id=tenant_id,
        incident_id=incident_id,
        current_time=now + timedelta(seconds=15),
    )

    assert res.status == RecoveryStatus.RECOVERED
    # Task state must remain CANCELLED!
    task = tsm.get_task(task_id, tenant_id=tenant_id)
    assert task.state == TaskState.CANCELLED


def test_8_tenant_or_task_identity_mismatches_cannot_update_another_task():
    """Scenario 8: Tenant isolation prevents cross-tenant task state updates."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    incident_repo = InMemoryIncidentRepository()
    recovery_repo = InMemoryRecoveryRepository()

    now = datetime.now(timezone.utc)
    tenant_a = "tenant-alpha"
    tenant_b = "tenant-beta"
    incident_id = "inc-800"
    task_id_b = "task-b"

    # Create task under Tenant B in VERIFYING state
    task_b = make_test_task(task_id_b, tenant_b, state=TaskState.VERIFYING)
    task_repo.create(task_b)

    # Create incident for Tenant A referencing task_id_b (cross-tenant spoof attempt)
    incident = make_test_incident(incident_id, tenant_a, status=IncidentStatus.OPEN)
    incident_repo.save(incident)

    evaluator = RecoveryEvaluator(workload_checker=lambda w, ns: {
        "exists": True,
        "healthy": True,
        "spec_replicas": 1,
        "ready_replicas": 1,
        "available_replicas": 1,
        "has_crashes": False,
        "pods": [{"name": "pod-1", "ready": True, "restart_count": 0}],
    })

    self_healing_svc = SelfHealingService(
        recovery_repo=recovery_repo,
        incident_repo=incident_repo,
        rca_repo=InMemoryRCARepository(),
        evaluator=evaluator,
        loop_protection=RemediationLoopProtection(),
        autonomous_policy=AutonomousExecutionPolicy(),
        config=RecoveryConfig(observation_window_seconds=10),
        task_state_machine=tsm,
    )

    self_healing_svc.start_observation(
        tenant_id=tenant_a,
        incident_id=incident_id,
        proposal_id="prop-800",
        task_id=task_id_b,
    )

    self_healing_svc.evaluate_incident_recovery(
        tenant_id=tenant_a,
        incident_id=incident_id,
        current_time=now + timedelta(seconds=15),
    )

    # Tenant B's task must NOT have been modified by Tenant A's evaluation
    task_b_fresh = tsm.get_task(task_id_b, tenant_id=tenant_b)
    assert task_b_fresh.state == TaskState.VERIFYING
    assert task_b_fresh.state != TaskState.SUCCESS


def test_9_observation_failures_do_not_bypass_execution_controller():
    """Scenario 9: SelfHealingService and Evaluator never execute infrastructure mutations directly."""
    self_healing_svc = SelfHealingService()
    # Verify SelfHealingService has no direct actuator or infrastructure client
    assert not hasattr(self_healing_svc, "_executor")
    assert not hasattr(self_healing_svc, "execute_action")

    evaluator = RecoveryEvaluator()
    assert not hasattr(evaluator, "execute")
    assert not hasattr(evaluator, "_executor")


def test_10_worker_reconciliation_and_approval_resume_compatibility():
    """Scenario 10: Worker, reconciliation, and approval-resume remain fully compatible."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)

    # 1. Approval-resume with requires_observation=True stays in VERIFYING
    fake_executor = Mock()
    fake_executor.execute.return_value = ExecutionResult(
        task_id="resumed-task",
        action_id="act-1",
        status=ExecutionStatus.SUCCEEDED,
        message="Resumed ok",
        tenant_id="tenant-001",
    )
    orch_svc = make_test_orchestration_service(tsm, executor=fake_executor)

    intent = make_test_intent("resumed-task")
    actions = DeterministicPlanner().create_plan(intent)

    task = make_test_task("resumed-task", "tenant-001", state=TaskState.AWAITING_APPROVAL)
    task.execution_context = ExecutionContext(
        actions=actions,
        rollback_plan=actions,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.REQUIRE_APPROVAL,
            reasons=["High risk"],
            policy="test",
        ),
        incident_id="inc-900",
        requires_observation=True,
    )
    task_repo.create(task)

    approval = ApprovalRequest(
        approval_id="app-900",
        task_id="resumed-task",
        action_id=actions[0].action_id,
        tenant_id="tenant-001",
        requester_id="user-001",
        reason="Approved",
        status=ApprovalStatus.APPROVED,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    res = orch_svc.resume_approved_task(
        task_id="resumed-task",
        tenant_id="tenant-001",
        approval=approval,
    )
    assert res.status == ExecutionStatus.SUCCEEDED
    task = tsm.get_task("resumed-task", tenant_id="tenant-001")
    assert task.state == TaskState.VERIFYING

    # 2. Reconciliation preserves VERIFYING task in AWAITING_SUPERVISION
    recon_svc = WorkflowReconciliationService(task_repo=task_repo)
    rec = recon_svc.reconcile_task(task)
    assert rec.outcome == ReconciliationOutcome.AWAITING_SUPERVISION
    assert task.state == TaskState.VERIFYING  # Not marked FAILED by crash recovery!

    # 3. ControlLoopWorker _handle_recovery_observed does NOT emit RECOVERY_SUCCEEDED when still observing
    mock_queue = MagicMock()
    mock_sh = Mock()
    # Observation evaluates as RECOVERING
    mock_sh.evaluate_incident_recovery.return_value = (
        Mock(),
        RecoveryEvaluationResult(
            observation_id="obs-1",
            incident_id="inc-900",
            tenant_id="tenant-001",
            status=RecoveryStatus.RECOVERING,
            elapsed_seconds=1.0,
            remaining_seconds=9.0,
            is_window_elapsed=False,
            is_recovered=False,
            is_recurrence=False,
            is_escalated=False,
            signals_verified=[],
            signals_failed=[],
            summary="Observation active",
            evaluated_at=datetime.now(timezone.utc),
        ),
    )

    worker = ControlLoopWorker(
        tenant_id="tenant-001",
        queue=mock_queue,
        self_healing_service=mock_sh,
    )

    obs_event = ControlLoopEvent(
        tenant_id="tenant-001",
        event_type=ControlLoopEventType.RECOVERY_OBSERVED,
        aggregate_id="inc-900",
        payload={
            "incident_id": "inc-900",
            "task_id": "resumed-task",
            "proposal_id": "prop-900",
        },
    )

    worker._handle_recovery_observed(obs_event)
    # Queue must NOT have RECOVERY_SUCCEEDED event enqueued!
    enqueued_events = [call.args[0] for call in mock_queue.enqueue.call_args_list if call.args]
    enqueued_types = [e.event_type for e in enqueued_events]
    assert ControlLoopEventType.RECOVERY_SUCCEEDED not in enqueued_types
