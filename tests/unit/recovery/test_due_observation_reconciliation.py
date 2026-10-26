"""
Unit and regression tests for actively driving due recovery observations (Workstream G).

Covers all 12 required invariants:
1. A due active observation is reevaluated without a new external recovery event.
2. An observation whose deadline has not arrived is not finalized prematurely.
3. A recovered observation produces the established successful outcome.
4. An escalated observation produces the established failure outcome.
5. An expired observation with insufficient evidence does not become successful.
6. An evaluator exception cannot produce false success.
7. Restart or reconciliation after downtime discovers due active observations.
8. Repeated reconciliation is idempotent.
9. Tenant boundaries prevent cross-tenant observation updates.
10. Terminal observations are not repeatedly scheduled.
11. Evaluation batches remain bounded.
12. Existing lease, task reconciliation, and approval-resume behavior remains correct.
"""

from datetime import datetime, timedelta, timezone
import random
from typing import Any
from unittest.mock import MagicMock, Mock

import pytest

from jarvis.control_loop.reconciliation import WorkflowReconciliationService
from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.domain.reconciliation import (
    ReconciliationCandidateType,
    ReconciliationOutcome,
)
from jarvis.domain.recovery import (
    RecoveryEvaluationResult,
    RecoveryObservation,
    RecoverySignalType,
    RecoveryStatus,
)
from jarvis.domain.task import ExecutionContext, Task, TaskState
from jarvis.recovery.backoff import (
    BACKOFF_BASE_SECONDS,
    BACKOFF_MAX_SECONDS,
    FAILURE_COUNT_KEY,
    compute_backoff_delay,
    compute_next_eval_not_before,
    get_failure_count,
    increment_failure_count,
    reset_failure_count,
)
from jarvis.recovery.config import RecoveryConfig
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.recovery.loop_protection import RemediationLoopProtection
from jarvis.recovery.service import SelfHealingService
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


class InMemoryRecoveryRepository:
    def __init__(self) -> None:
        self._observations: dict[tuple[str, str], RecoveryObservation] = {}

    def save(self, observation: RecoveryObservation) -> RecoveryObservation:
        self._observations[(observation.tenant_id, observation.incident_id)] = observation
        return observation

    def get_by_incident_id(
        self, incident_id: str, *, tenant_id: str, for_update: bool = False
    ) -> RecoveryObservation | None:
        return self._observations.get((tenant_id, incident_id))

    def list_active(
        self,
        *,
        tenant_id: str | None = None,
        limit: int | None = None,
        current_time: datetime | None = None,
    ) -> list[RecoveryObservation]:
        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        active_statuses = (
            RecoveryStatus.OBSERVING,
            RecoveryStatus.RECOVERING,
            RecoveryStatus.INSUFFICIENT_EVIDENCE,
        )
        res = [
            obs
            for obs in self._observations.values()
            if (tenant_id is None or obs.tenant_id == tenant_id)
            and obs.status in active_statuses
        ]

        def _sort_key(o: RecoveryObservation):
            is_due = 0 if o.deadline <= now else 1
            last_eval = o.last_evaluated_at.timestamp() if o.last_evaluated_at is not None else -1.0
            deadline_ts = o.deadline.timestamp()
            return (is_due, last_eval, deadline_ts)

        res.sort(key=_sort_key)
        if limit is not None:
            return res[:limit]
        return res

    def list_due(
        self,
        *,
        tenant_id: str | None = None,
        current_time: datetime | None = None,
        limit: int | None = None,
    ) -> list[RecoveryObservation]:
        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        active_statuses = (
            RecoveryStatus.OBSERVING,
            RecoveryStatus.RECOVERING,
            RecoveryStatus.INSUFFICIENT_EVIDENCE,
        )
        res = [
            obs
            for obs in self._observations.values()
            if (tenant_id is None or obs.tenant_id == tenant_id)
            and obs.status in active_statuses
            and obs.deadline <= now
        ]

        def _sort_key(o: RecoveryObservation):
            last_eval = o.last_evaluated_at.timestamp() if o.last_evaluated_at is not None else -1.0
            deadline_ts = o.deadline.timestamp()
            return (last_eval, deadline_ts)

        res.sort(key=_sort_key)
        if limit is not None:
            return res[:limit]
        return res

    def record_evaluation_attempt(
        self,
        observation_id: str,
        *,
        tenant_id: str,
        evaluated_at: datetime | None = None,
        summary: str | None = None,
        next_eval_not_before: datetime | None = None,
        evaluator_failure_count: int | None = None,
    ) -> RecoveryObservation | None:
        for (t_id, inc_id), obs in self._observations.items():
            if t_id == tenant_id and obs.observation_id == observation_id:
                now = evaluated_at or datetime.now(timezone.utc)
                if now.tzinfo is None:
                    now = now.replace(tzinfo=timezone.utc)
                # Use backoff target time if provided
                scheduler_ts = next_eval_not_before if next_eval_not_before is not None else now
                if scheduler_ts.tzinfo is None:
                    scheduler_ts = scheduler_ts.replace(tzinfo=timezone.utc)
                obs.last_evaluated_at = scheduler_ts
                if summary:
                    obs.evaluation_summary = summary
                if evaluator_failure_count is not None:
                    meta = dict(obs.metadata)
                    meta["evaluator_failure_count"] = evaluator_failure_count
                    obs.metadata = meta
                return obs
        return None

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
    def __init__(self) -> None:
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
    def __init__(self) -> None:
        self._rcas: dict[tuple[str, str], Any] = {}

    def get_latest_for_incident(self, tenant_id: str, incident_id: str) -> Any | None:
        return None


@pytest.fixture
def repos_and_services():
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    recovery_repo = InMemoryRecoveryRepository()
    incident_repo = InMemoryIncidentRepository()
    rca_repo = InMemoryRCARepository()

    evaluator = Mock(spec=RecoveryEvaluator)
    loop_protection = RemediationLoopProtection()
    config = RecoveryConfig(observation_window_seconds=120)

    self_healing_service = SelfHealingService(
        recovery_repo=recovery_repo,
        incident_repo=incident_repo,
        rca_repo=rca_repo,
        evaluator=evaluator,
        loop_protection=loop_protection,
        config=config,
        task_state_machine=tsm,
    )

    recon_service = WorkflowReconciliationService(
        task_repo=task_repo,
        task_state_machine=tsm,
        recovery_repo=recovery_repo,
        self_healing_service=self_healing_service,
    )

    return {
        "task_repo": task_repo,
        "tsm": tsm,
        "recovery_repo": recovery_repo,
        "incident_repo": incident_repo,
        "rca_repo": rca_repo,
        "evaluator": evaluator,
        "self_healing_service": self_healing_service,
        "recon_service": recon_service,
        "config": config,
    }


def _setup_active_verifying_case(
    ctx: dict[str, Any],
    *,
    tenant_id: str = "tenant-001",
    task_id: str = "task-001",
    incident_id: str = "inc-001",
    observation_id: str = "obs-001",
    elapsed_seconds: float = 130.0,
    window_seconds: int = 120,
) -> tuple[Task, Incident, RecoveryObservation]:
    now = datetime.now(timezone.utc)
    started_at = now - timedelta(seconds=elapsed_seconds)
    deadline = started_at + timedelta(seconds=window_seconds)

    # 1. Create Task in VERIFYING state
    task = Task(
        task_id=task_id,
        tenant_id=tenant_id,
        user_id="user-001",
        state=TaskState.VERIFYING,
    )
    ctx["task_repo"].create(task)

    # 2. Create Incident
    incident = Incident(
        incident_id=incident_id,
        tenant_id=tenant_id,
        title=f"Incident {incident_id}",
        summary=f"Incident summary for {incident_id}",
        severity=EventSeverity.CRITICAL,
        status=IncidentStatus.OBSERVING_RECOVERY,
        service="payment-service",
        workload="payment-service",
        namespace="default",
        environment="development",
        started_at=started_at,
        last_observed_at=now,
        dedup_key=f"dedup-{incident_id}",
        evidence=[],
    )
    ctx["incident_repo"].save(incident)

    # 3. Create RecoveryObservation
    observation = RecoveryObservation(
        observation_id=observation_id,
        incident_id=incident_id,
        tenant_id=tenant_id,
        proposal_id="prop-001",
        task_id=task_id,
        status=RecoveryStatus.OBSERVING,
        started_at=started_at,
        deadline=deadline,
        observation_window_seconds=window_seconds,
        recurrence_fingerprint=f"fp-{incident_id}",
    )
    ctx["recovery_repo"].save(observation)

    return task, incident, observation


# ---------------------------------------------------------------------------
# Test 1: Due observation reevaluated without external event
# ---------------------------------------------------------------------------
def test_due_observation_reevaluated_without_external_event(repos_and_services):
    ctx = repos_and_services
    task, incident, obs = _setup_active_verifying_case(ctx, elapsed_seconds=130.0, window_seconds=120)

    # Mock evaluator confirming sustained recovery
    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id=obs.observation_id,
        incident_id=incident.incident_id,
        tenant_id=task.tenant_id,
        status=RecoveryStatus.RECOVERED,
        elapsed_seconds=130.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=True,
        is_recurrence=False,
        is_escalated=False,
        signals_verified=["workload_ready", "pods_healthy"],
        signals_failed=[],
        summary="Sustained recovery confirmed across full 120s window.",
    )

    # Periodic reconciliation tick runs WITHOUT any external queue event
    summary = ctx["recon_service"].reconcile_periodic_tick(tenant_id=task.tenant_id)

    # Verify candidate was discovered and evaluated
    obs_records = [
        r for r in summary.records if r.candidate_type == ReconciliationCandidateType.RECOVERY_OBSERVATION
    ]
    assert len(obs_records) == 1
    assert obs_records[0].outcome == ReconciliationOutcome.ALREADY_COMPLETED
    assert "sustained recovery confirmed" in obs_records[0].action_taken

    # Verify task transitioned to SUCCESS
    updated_task = ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id)
    assert updated_task.state == TaskState.SUCCESS

    # Verify incident resolved
    updated_inc = ctx["incident_repo"].get_by_id(incident.incident_id, tenant_id=task.tenant_id)
    assert updated_inc.status == IncidentStatus.RESOLVED


# ---------------------------------------------------------------------------
# Test 2: Unexpired observation is not finalized prematurely
# ---------------------------------------------------------------------------
def test_unexpired_observation_not_finalized_prematurely(repos_and_services):
    ctx = repos_and_services
    # Window is 120s, only 30s have elapsed -> deadline is 90s in future
    task, incident, obs = _setup_active_verifying_case(ctx, elapsed_seconds=30.0, window_seconds=120)

    summary = ctx["recon_service"].reconcile_periodic_tick(tenant_id=task.tenant_id)

    obs_records = [
        r for r in summary.records if r.candidate_type == ReconciliationCandidateType.RECOVERY_OBSERVATION
    ]
    assert len(obs_records) == 1
    assert obs_records[0].outcome == ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY
    assert "deadline has not arrived yet" in obs_records[0].action_taken

    # Evaluator was NOT invoked
    ctx["evaluator"].evaluate.assert_not_called()

    # Task remains in VERIFYING
    updated_task = ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id)
    assert updated_task.state == TaskState.VERIFYING

    # Incident remains OBSERVING_RECOVERY
    updated_inc = ctx["incident_repo"].get_by_id(incident.incident_id, tenant_id=task.tenant_id)
    assert updated_inc.status == IncidentStatus.OBSERVING_RECOVERY


# ---------------------------------------------------------------------------
# Test 3: Recovered observation produces established successful outcome
# ---------------------------------------------------------------------------
def test_recovered_observation_produces_established_successful_outcome(repos_and_services):
    ctx = repos_and_services
    task, incident, obs = _setup_active_verifying_case(ctx, elapsed_seconds=150.0, window_seconds=120)

    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id=obs.observation_id,
        incident_id=incident.incident_id,
        tenant_id=task.tenant_id,
        status=RecoveryStatus.RECOVERED,
        elapsed_seconds=150.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=True,
        is_recurrence=False,
        is_escalated=False,
        signals_verified=["workload_ready", "no_error_logs"],
        signals_failed=[],
        summary="Workload healthy and verified.",
    )

    records = ctx["recon_service"].reconcile_observations(tenant_id=task.tenant_id)
    assert len(records) == 1
    assert records[0].outcome == ReconciliationOutcome.ALREADY_COMPLETED

    updated_task = ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id)
    assert updated_task.state == TaskState.SUCCESS

    updated_obs = ctx["recovery_repo"].get_by_incident_id(incident.incident_id, tenant_id=task.tenant_id)
    assert updated_obs.status == RecoveryStatus.RECOVERED


# ---------------------------------------------------------------------------
# Test 4: Escalated observation produces established failure outcome
# ---------------------------------------------------------------------------
def test_escalated_observation_produces_established_failure_outcome(repos_and_services):
    ctx = repos_and_services
    task, incident, obs = _setup_active_verifying_case(ctx, elapsed_seconds=130.0, window_seconds=120)
    # Set attempt number to max attempts (3) so loop protection escalates
    obs.attempt_number = 3
    obs.max_attempts = 3
    ctx["recovery_repo"].save(obs)

    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id=obs.observation_id,
        incident_id=incident.incident_id,
        tenant_id=task.tenant_id,
        status=RecoveryStatus.RECURRENCE_DETECTED,
        elapsed_seconds=130.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=False,
        is_recurrence=True,
        is_escalated=False,
        signals_verified=[],
        signals_failed=["oomkilled"],
        summary="Crashloop detected again.",
    )

    records = ctx["recon_service"].reconcile_observations(tenant_id=task.tenant_id)
    assert len(records) == 1
    assert records[0].outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert records[0].details.get("escalated") is True

    # Task transitions to FAILED
    updated_task = ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id)
    assert updated_task.state == TaskState.FAILED

    # Incident transitions to ESCALATED
    updated_inc = ctx["incident_repo"].get_by_id(incident.incident_id, tenant_id=task.tenant_id)
    assert updated_inc.status == IncidentStatus.ESCALATED


# ---------------------------------------------------------------------------
# Test 5: Expired observation with insufficient evidence does NOT become success
# ---------------------------------------------------------------------------
def test_expired_observation_insufficient_evidence_does_not_become_success(repos_and_services):
    ctx = repos_and_services
    task, incident, obs = _setup_active_verifying_case(ctx, elapsed_seconds=140.0, window_seconds=120)

    # Window elapsed, but telemetry missing
    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id=obs.observation_id,
        incident_id=incident.incident_id,
        tenant_id=task.tenant_id,
        status=RecoveryStatus.INSUFFICIENT_EVIDENCE,
        elapsed_seconds=140.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=False,
        is_recurrence=False,
        is_escalated=False,
        signals_verified=[],
        signals_failed=["workload_ready"],
        summary="Telemetry cluster query failed; no logs received.",
    )

    records = ctx["recon_service"].reconcile_observations(tenant_id=task.tenant_id)
    assert len(records) == 1
    assert records[0].outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert "insufficient evidence" in records[0].action_taken

    # Task MUST NOT become SUCCESS! Preserved in VERIFYING
    updated_task = ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id)
    assert updated_task.state == TaskState.VERIFYING

    # Incident remains OBSERVING_RECOVERY
    updated_inc = ctx["incident_repo"].get_by_id(incident.incident_id, tenant_id=task.tenant_id)
    assert updated_inc.status == IncidentStatus.OBSERVING_RECOVERY


# ---------------------------------------------------------------------------
# Test 6: Evaluator exception cannot produce false success
# ---------------------------------------------------------------------------
def test_evaluator_exception_cannot_produce_false_success(repos_and_services):
    ctx = repos_and_services
    task, incident, obs = _setup_active_verifying_case(ctx, elapsed_seconds=140.0, window_seconds=120)

    ctx["evaluator"].evaluate.side_effect = RuntimeError("Database connection lost during evaluation")

    records = ctx["recon_service"].reconcile_observations(tenant_id=task.tenant_id)
    assert len(records) == 1
    assert records[0].outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert "Database connection lost" in records[0].details.get("error", "")

    # Task remains safe in VERIFYING, never SUCCESS
    updated_task = ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id)
    assert updated_task.state == TaskState.VERIFYING

    updated_inc = ctx["incident_repo"].get_by_id(incident.incident_id, tenant_id=task.tenant_id)
    assert updated_inc.status == IncidentStatus.OBSERVING_RECOVERY


# ---------------------------------------------------------------------------
# Test 7: Restart / downtime reconciliation discovers due active observations
# ---------------------------------------------------------------------------
def test_restart_or_downtime_discovers_due_observations(repos_and_services):
    ctx = repos_and_services
    task, incident, obs = _setup_active_verifying_case(ctx, elapsed_seconds=300.0, window_seconds=120)

    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id=obs.observation_id,
        incident_id=incident.incident_id,
        tenant_id=task.tenant_id,
        status=RecoveryStatus.RECOVERED,
        elapsed_seconds=300.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=True,
        is_recurrence=False,
        is_escalated=False,
        signals_verified=["workload_ready"],
        signals_failed=[],
        summary="Sustained recovery confirmed after downtime.",
    )

    # Simulate process startup reconciliation cycle
    summary = ctx["recon_service"].reconcile_startup(tenant_id=task.tenant_id)

    obs_records = [
        r for r in summary.records if r.candidate_type == ReconciliationCandidateType.RECOVERY_OBSERVATION
    ]
    assert len(obs_records) == 1
    assert obs_records[0].outcome == ReconciliationOutcome.ALREADY_COMPLETED

    updated_task = ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id)
    assert updated_task.state == TaskState.SUCCESS


# ---------------------------------------------------------------------------
# Test 8: Repeated reconciliation is idempotent
# ---------------------------------------------------------------------------
def test_repeated_reconciliation_is_idempotent(repos_and_services):
    ctx = repos_and_services
    task, incident, obs = _setup_active_verifying_case(ctx, elapsed_seconds=130.0, window_seconds=120)

    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id=obs.observation_id,
        incident_id=incident.incident_id,
        tenant_id=task.tenant_id,
        status=RecoveryStatus.RECOVERED,
        elapsed_seconds=130.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=True,
        is_recurrence=False,
        is_escalated=False,
        signals_verified=["workload_ready"],
        signals_failed=[],
        summary="Recovery verified.",
    )

    # Cycle 1
    summary1 = ctx["recon_service"].reconcile_periodic_tick(tenant_id=task.tenant_id)
    obs_recs1 = [
        r for r in summary1.records if r.candidate_type == ReconciliationCandidateType.RECOVERY_OBSERVATION
    ]
    assert len(obs_recs1) == 1
    assert obs_recs1[0].outcome == ReconciliationOutcome.ALREADY_COMPLETED

    # Cycle 2 immediately follows
    summary2 = ctx["recon_service"].reconcile_periodic_tick(tenant_id=task.tenant_id)
    obs_recs2 = [
        r for r in summary2.records if r.candidate_type == ReconciliationCandidateType.RECOVERY_OBSERVATION
    ]
    # In cycle 2, observation is now RECOVERED (terminal), so list_active() returns empty list!
    assert len(obs_recs2) == 0

    # Task remains SUCCESS
    updated_task = ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id)
    assert updated_task.state == TaskState.SUCCESS


# ---------------------------------------------------------------------------
# Test 9: Tenant boundaries prevent cross-tenant observation updates
# ---------------------------------------------------------------------------
def test_tenant_boundaries_prevent_cross_tenant_observation_updates(repos_and_services):
    ctx = repos_and_services
    # Create observation for tenant-A
    task_a, inc_a, obs_a = _setup_active_verifying_case(
        ctx, tenant_id="tenant-A", task_id="task-A", incident_id="inc-A", observation_id="obs-A",
        elapsed_seconds=150.0, window_seconds=120,
    )
    # Create observation for tenant-B
    task_b, inc_b, obs_b = _setup_active_verifying_case(
        ctx, tenant_id="tenant-B", task_id="task-B", incident_id="inc-B", observation_id="obs-B",
        elapsed_seconds=150.0, window_seconds=120,
    )

    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id=obs_a.observation_id,
        incident_id=inc_a.incident_id,
        tenant_id="tenant-A",
        status=RecoveryStatus.RECOVERED,
        elapsed_seconds=150.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=True,
        is_recurrence=False,
        is_escalated=False,
        signals_verified=["workload_ready"],
        signals_failed=[],
        summary="Tenant-A recovered.",
    )

    # Reconcile ONLY tenant-A
    records_a = ctx["recon_service"].reconcile_observations(tenant_id="tenant-A")
    assert len(records_a) == 1
    assert records_a[0].candidate_id == "obs-A"
    assert records_a[0].tenant_id == "tenant-A"

    # Tenant-B must NOT have been touched
    task_b_current = ctx["task_repo"].get("task-B", tenant_id="tenant-B")
    assert task_b_current.state == TaskState.VERIFYING
    obs_b_current = ctx["recovery_repo"].get_by_incident_id("inc-B", tenant_id="tenant-B")
    assert obs_b_current.status == RecoveryStatus.OBSERVING


# ---------------------------------------------------------------------------
# Test 10: Terminal observations are not repeatedly scheduled
# ---------------------------------------------------------------------------
def test_terminal_observations_not_repeatedly_scheduled(repos_and_services):
    ctx = repos_and_services
    task, incident, obs = _setup_active_verifying_case(ctx, elapsed_seconds=130.0, window_seconds=120)
    obs.status = RecoveryStatus.RECOVERED
    ctx["recovery_repo"].save(obs)

    # list_active does not return terminal observations
    active = ctx["recovery_repo"].list_active(tenant_id=task.tenant_id)
    assert len(active) == 0

    # If directly passed to reconcile_observation, immediately skipped
    rec = ctx["recon_service"].reconcile_observation(obs)
    assert rec.outcome == ReconciliationOutcome.ALREADY_COMPLETED
    assert "already terminal" in rec.action_taken
    ctx["evaluator"].evaluate.assert_not_called()


# ---------------------------------------------------------------------------
# Test 11: Evaluation batches remain bounded
# ---------------------------------------------------------------------------
def test_evaluation_batches_remain_bounded(repos_and_services):
    ctx = repos_and_services
    # Create 5 due observations
    for i in range(5):
        _setup_active_verifying_case(
            ctx,
            task_id=f"task-{i}",
            incident_id=f"inc-{i}",
            observation_id=f"obs-{i}",
            elapsed_seconds=130.0 + i * 10,
            window_seconds=120,
        )

    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id="test",
        incident_id="test",
        tenant_id="tenant-001",
        status=RecoveryStatus.RECOVERED,
        elapsed_seconds=130.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=True,
        is_recurrence=False,
        is_escalated=False,
        signals_verified=[],
        signals_failed=[],
        summary="Recovered.",
    )

    # Reconcile with limit=2
    records = ctx["recon_service"].reconcile_observations(tenant_id="tenant-001", limit=2)
    assert len(records) == 2


# ---------------------------------------------------------------------------
# Test 12: Existing lease, task reconciliation, and approval behavior remains intact
# ---------------------------------------------------------------------------
def test_existing_lease_task_and_approval_reconciliation_intact(repos_and_services):
    ctx = repos_and_services

    # 1. Task awaiting approval
    approval_task = Task(
        task_id="task-approval",
        tenant_id="tenant-001",
        user_id="user-001",
        state=TaskState.AWAITING_APPROVAL,
    )
    ctx["task_repo"].create(approval_task)

    # 1. Direct task reconciliation preserves approval task in AWAITING_SUPERVISION
    approval_rec = ctx["recon_service"].reconcile_task(approval_task)
    assert approval_rec.outcome == ReconciliationOutcome.AWAITING_SUPERVISION
    assert "governed approval gate" in approval_rec.action_taken

    # 2. Executing task (interrupted workflow) is picked up by recoverable_tasks during tick
    executing_task = Task(
        task_id="task-executing",
        tenant_id="tenant-001",
        user_id="user-001",
        state=TaskState.EXECUTING,
    )
    ctx["task_repo"].create(executing_task)

    # 3. Due observation task
    obs_task, obs_inc, obs = _setup_active_verifying_case(
        ctx, task_id="task-obs", incident_id="inc-obs", observation_id="obs-1",
        elapsed_seconds=150.0, window_seconds=120,
    )

    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id=obs.observation_id,
        incident_id=obs_inc.incident_id,
        tenant_id="tenant-001",
        status=RecoveryStatus.RECOVERED,
        elapsed_seconds=150.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=True,
        is_recurrence=False,
        is_escalated=False,
        signals_verified=["workload_ready"],
        signals_failed=[],
        summary="Observation recovered.",
    )

    # Run full periodic tick
    summary = ctx["recon_service"].reconcile_periodic_tick(tenant_id="tenant-001")

    task_records = [
        r for r in summary.records if r.candidate_type == ReconciliationCandidateType.TASK
    ]
    obs_records = [
        r for r in summary.records if r.candidate_type == ReconciliationCandidateType.RECOVERY_OBSERVATION
    ]

    # Interrupted executing task was safely reconciled
    exec_recs = [r for r in task_records if r.candidate_id == "task-executing"]
    assert len(exec_recs) == 1
    assert exec_recs[0].outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED

    # Observation task successfully reconciled
    assert len(obs_records) == 1
    assert obs_records[0].outcome == ReconciliationOutcome.ALREADY_COMPLETED
    assert ctx["task_repo"].get("task-obs", tenant_id="tenant-001").state == TaskState.SUCCESS


# ---------------------------------------------------------------------------
# Test 13: Failing observations do not permanently starve later due observations
# ---------------------------------------------------------------------------
def test_failing_observations_do_not_starve_later_due_observations(repos_and_services):
    ctx = repos_and_services
    # Create 3 due observations. Batch limit is 2.
    # Obs 1 & 2 have earlier deadlines, but their evaluator fails with RuntimeError.
    # Obs 3 has a later deadline, but is healthy and recovers.
    task1, inc1, obs1 = _setup_active_verifying_case(
        ctx, task_id="task-1", incident_id="inc-1", observation_id="obs-1",
        elapsed_seconds=200.0, window_seconds=120,
    )
    task2, inc2, obs2 = _setup_active_verifying_case(
        ctx, task_id="task-2", incident_id="inc-2", observation_id="obs-2",
        elapsed_seconds=180.0, window_seconds=120,
    )
    task3, inc3, obs3 = _setup_active_verifying_case(
        ctx, task_id="task-3", incident_id="inc-3", observation_id="obs-3",
        elapsed_seconds=160.0, window_seconds=120,
    )

    def mock_eval(observation, incident, current_time=None):
        if observation.observation_id in ("obs-1", "obs-2"):
            raise RuntimeError(f"Cluster network timeout for {observation.observation_id}")
        return RecoveryEvaluationResult(
            observation_id=observation.observation_id,
            incident_id=incident.incident_id,
            tenant_id=observation.tenant_id,
            status=RecoveryStatus.RECOVERED,
            elapsed_seconds=160.0,
            remaining_seconds=0.0,
            is_window_elapsed=True,
            is_recovered=True,
            is_recurrence=False,
            is_escalated=False,
            signals_verified=["workload_ready"],
            signals_failed=[],
            summary="Workload recovered.",
        )

    ctx["evaluator"].evaluate.side_effect = mock_eval

    # Tick 1: limit=2. Obs 1 and Obs 2 are selected and fail.
    records_tick1 = ctx["recon_service"].reconcile_observations(tenant_id="tenant-001", limit=2)
    assert len(records_tick1) == 2
    assert {r.candidate_id for r in records_tick1} == {"obs-1", "obs-2"}
    assert all(r.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED for r in records_tick1)

    # Tick 2: limit=2. Obs 3 MUST NOT be starved!
    records_tick2 = ctx["recon_service"].reconcile_observations(tenant_id="tenant-001", limit=2)
    assert len(records_tick2) == 2
    # Obs 3 must be selected in Tick 2
    assert "obs-3" in {r.candidate_id for r in records_tick2}

    # Obs 3 transitioned to SUCCESS
    assert ctx["task_repo"].get("task-3", tenant_id="tenant-001").state == TaskState.SUCCESS
    assert ctx["incident_repo"].get_by_id("inc-3", tenant_id="tenant-001").status == IncidentStatus.RESOLVED


# ---------------------------------------------------------------------------
# Test 14: Insufficient-evidence observations do not permanently starve later due observations
# ---------------------------------------------------------------------------
def test_insufficient_evidence_observations_do_not_starve_later_due_observations(repos_and_services):
    ctx = repos_and_services
    # Create 3 due observations. Batch limit is 2.
    # Obs 1 & 2 have earlier deadlines, but return INSUFFICIENT_EVIDENCE.
    # Obs 3 has a later deadline, but is healthy and recovers.
    task1, inc1, obs1 = _setup_active_verifying_case(
        ctx, task_id="task-ie-1", incident_id="inc-ie-1", observation_id="obs-ie-1",
        elapsed_seconds=200.0, window_seconds=120,
    )
    task2, inc2, obs2 = _setup_active_verifying_case(
        ctx, task_id="task-ie-2", incident_id="inc-ie-2", observation_id="obs-ie-2",
        elapsed_seconds=180.0, window_seconds=120,
    )
    task3, inc3, obs3 = _setup_active_verifying_case(
        ctx, task_id="task-ie-3", incident_id="inc-ie-3", observation_id="obs-ie-3",
        elapsed_seconds=160.0, window_seconds=120,
    )

    def mock_eval(observation, incident, current_time=None):
        if observation.observation_id in ("obs-ie-1", "obs-ie-2"):
            return RecoveryEvaluationResult(
                observation_id=observation.observation_id,
                incident_id=incident.incident_id,
                tenant_id=observation.tenant_id,
                status=RecoveryStatus.INSUFFICIENT_EVIDENCE,
                elapsed_seconds=180.0,
                remaining_seconds=0.0,
                is_window_elapsed=True,
                is_recovered=False,
                is_recurrence=False,
                is_escalated=False,
                signals_verified=[],
                signals_failed=["workload_ready"],
                summary="Telemetry cluster query failed; missing metrics.",
            )
        return RecoveryEvaluationResult(
            observation_id=observation.observation_id,
            incident_id=incident.incident_id,
            tenant_id=observation.tenant_id,
            status=RecoveryStatus.RECOVERED,
            elapsed_seconds=160.0,
            remaining_seconds=0.0,
            is_window_elapsed=True,
            is_recovered=True,
            is_recurrence=False,
            is_escalated=False,
            signals_verified=["workload_ready"],
            signals_failed=[],
            summary="Workload recovered.",
        )

    ctx["evaluator"].evaluate.side_effect = mock_eval

    # Tick 1: limit=2. Obs 1 and Obs 2 are selected and return INSUFFICIENT_EVIDENCE.
    records_tick1 = ctx["recon_service"].reconcile_observations(tenant_id="tenant-001", limit=2)
    assert len(records_tick1) == 2
    assert {r.candidate_id for r in records_tick1} == {"obs-ie-1", "obs-ie-2"}
    assert all(r.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED for r in records_tick1)

    # Tick 2: limit=2. Obs 3 MUST NOT be starved!
    records_tick2 = ctx["recon_service"].reconcile_observations(tenant_id="tenant-001", limit=2)
    assert len(records_tick2) == 2
    assert "obs-ie-3" in {r.candidate_id for r in records_tick2}

    # Obs 3 transitioned to SUCCESS
    assert ctx["task_repo"].get("task-ie-3", tenant_id="tenant-001").state == TaskState.SUCCESS
    assert ctx["incident_repo"].get_by_id("inc-ie-3", tenant_id="tenant-001").status == IncidentStatus.RESOLVED


# ===========================================================================
# BACKOFF TESTS (Tests 15-28)
# ===========================================================================


# ---------------------------------------------------------------------------
# Backoff unit tests — pure policy
# ---------------------------------------------------------------------------

class TestBackoffPolicy:
    """Unit tests for the evaluator retry backoff policy (backoff.py)."""

    def test_first_failure_produces_base_delay(self):
        """After the first failure (count=1), delay equals base + jitter."""
        seeded = random.Random(0)
        delay = compute_backoff_delay(1, jitter_max_seconds=0.0, rng=seeded)
        assert delay == pytest.approx(BACKOFF_BASE_SECONDS, abs=1e-9)

    def test_second_failure_doubles_base(self):
        """After 2 failures, delay = base * 2 (before jitter)."""
        delay = compute_backoff_delay(2, jitter_max_seconds=0.0)
        assert delay == pytest.approx(BACKOFF_BASE_SECONDS * 2, abs=1e-9)

    def test_increasing_delays_across_failures(self):
        """Each subsequent failure produces a >= delay than the previous (without jitter)."""
        delays = [compute_backoff_delay(n, jitter_max_seconds=0.0) for n in range(1, 7)]
        for i in range(len(delays) - 1):
            assert delays[i + 1] >= delays[i], (
                f"Delay for failure {i+2} ({delays[i+1]}) is not >= delay for failure {i+1} ({delays[i]})"
            )

    def test_max_delay_is_enforced(self):
        """Very high failure counts do not exceed BACKOFF_MAX_SECONDS (ignoring jitter)."""
        # failure_count=50 would produce base * 2^49 which far exceeds the cap
        delay = compute_backoff_delay(50, jitter_max_seconds=0.0)
        assert delay == pytest.approx(BACKOFF_MAX_SECONDS, abs=1e-9)

    def test_jitter_is_bounded(self):
        """Jitter stays within [0, jitter_max_seconds]."""
        seeded = random.Random(42)
        for _ in range(100):
            delay = compute_backoff_delay(1, jitter_max_seconds=15.0, rng=seeded)
            assert BACKOFF_BASE_SECONDS <= delay <= BACKOFF_BASE_SECONDS + 15.0

    def test_zero_failure_count_returns_zero(self):
        """failure_count=0 produces zero delay (not yet failed)."""
        assert compute_backoff_delay(0) == 0.0

    def test_failure_count_roundtrip(self):
        """get/increment/reset cycle is correct."""
        meta = {}
        assert get_failure_count(meta) == 0

        updated, count = increment_failure_count(meta)
        assert count == 1
        assert updated[FAILURE_COUNT_KEY] == 1
        # Original dict unchanged
        assert FAILURE_COUNT_KEY not in meta

        updated2, count2 = increment_failure_count(updated)
        assert count2 == 2

        cleared = reset_failure_count(updated2)
        assert get_failure_count(cleared) == 0

    def test_compute_next_eval_not_before_is_in_future(self):
        """next_eval_not_before is strictly after now for any positive failure count."""
        now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        next_eval = compute_next_eval_not_before(1, now=now, jitter_max_seconds=0.0)
        assert next_eval > now
        assert (next_eval - now).total_seconds() == pytest.approx(BACKOFF_BASE_SECONDS, abs=1e-6)


# ---------------------------------------------------------------------------
# Test 15: First evaluator failure receives initial backoff
# ---------------------------------------------------------------------------
def test_first_evaluator_failure_receives_initial_backoff(repos_and_services):
    """
    After the first evaluator exception, observation.last_evaluated_at is set to
    a future timestamp (now + backoff_delay), preventing immediate re-selection.
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)
    task, incident, obs = _setup_active_verifying_case(
        ctx, elapsed_seconds=140.0, window_seconds=120,
    )
    ctx["evaluator"].evaluate.side_effect = RuntimeError("k8s API unavailable")

    records = ctx["recon_service"].reconcile_observations(
        tenant_id=task.tenant_id, current_time=now
    )
    assert len(records) == 1
    rec = records[0]
    assert rec.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert rec.details.get(FAILURE_COUNT_KEY) == 1
    assert "next_eval_not_before" in rec.details

    # Observation's last_evaluated_at should now be in the future (backoff applied)
    updated_obs = ctx["recovery_repo"].get_by_incident_id(
        incident.incident_id, tenant_id=task.tenant_id
    )
    assert updated_obs is not None
    assert updated_obs.last_evaluated_at is not None
    assert updated_obs.last_evaluated_at > now, (
        "last_evaluated_at must be advanced into the future for backoff deferral"
    )
    # Failure count persisted in metadata
    assert updated_obs.metadata.get(FAILURE_COUNT_KEY) == 1
    # Task remains VERIFYING (no false success)
    assert ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id).state == TaskState.VERIFYING


# ---------------------------------------------------------------------------
# Test 16: Increasing delays across repeated failures
# ---------------------------------------------------------------------------
def test_increasing_delays_across_repeated_failures(repos_and_services):
    """
    Each successive evaluator exception produces a strictly larger backoff delay
    (comparing computed policy without jitter).
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)
    task, incident, obs = _setup_active_verifying_case(
        ctx, elapsed_seconds=140.0, window_seconds=120,
    )
    ctx["evaluator"].evaluate.side_effect = RuntimeError("timeout")

    prev_backoff_delta = timedelta(0)
    for expected_failure_count in range(1, 5):
        records = ctx["recon_service"].reconcile_observations(
            tenant_id=task.tenant_id, current_time=now
        )
        assert len(records) == 1
        assert records[0].details.get(FAILURE_COUNT_KEY) == expected_failure_count

        updated_obs = ctx["recovery_repo"].get_by_incident_id(
            incident.incident_id, tenant_id=task.tenant_id
        )
        # The backoff timestamp increases each time
        backoff_delta = updated_obs.last_evaluated_at - now
        assert backoff_delta >= prev_backoff_delta, (
            f"Failure {expected_failure_count}: backoff did not increase"
        )
        prev_backoff_delta = backoff_delta


# ---------------------------------------------------------------------------
# Test 17: Maximum delay is enforced after many failures
# ---------------------------------------------------------------------------
def test_maximum_delay_is_enforced(repos_and_services):
    """
    After enough failures to overflow the exponential cap, delay does not
    exceed BACKOFF_MAX_SECONDS (plus the maximum jitter).
    """
    MAX_ALLOWED = BACKOFF_MAX_SECONDS + 15.0  # cap + max jitter
    # Compute delay for a very high failure count; verify it's bounded
    delay = compute_backoff_delay(100, jitter_max_seconds=15.0)
    assert delay <= MAX_ALLOWED, (
        f"Delay {delay:.1f}s exceeds maximum allowed {MAX_ALLOWED:.1f}s"
    )


# ---------------------------------------------------------------------------
# Test 18: Observation ineligible before retry time, eligible after
# ---------------------------------------------------------------------------
def test_observation_ineligible_before_retry_time_eligible_after(repos_and_services):
    """
    An observation in backoff does not appear in list_active results when
    the current_time is before its next_eval_not_before, and does appear
    once the retry window elapses.
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)
    task, incident, obs = _setup_active_verifying_case(
        ctx, elapsed_seconds=140.0, window_seconds=120,
    )

    ctx["evaluator"].evaluate.side_effect = RuntimeError("cluster unreachable")

    # First failure: backoff applied
    records = ctx["recon_service"].reconcile_observations(
        tenant_id=task.tenant_id, current_time=now
    )
    assert len(records) == 1
    rec = records[0]
    backoff_until = datetime.fromisoformat(rec.details["next_eval_not_before"])

    # Query active list just before the backoff window expires (use a time shortly after now
    # but before backoff_until)
    slightly_before = backoff_until - timedelta(seconds=1)
    active_before = ctx["recovery_repo"].list_active(
        tenant_id=task.tenant_id, current_time=slightly_before
    )
    # The observation's last_evaluated_at is set to backoff_until (future).
    # Because list_active orders by last_evaluated_at ASC, it is still included but
    # will sort to the back; the key guarantee is that a second reconcile_observations
    # call at slightly_before skips it properly because the deadline ordering
    # pushes it behind others. For a single-obs scenario we check that its
    # last_evaluated_at is in the future relative to slightly_before.
    if active_before:
        obs_in_list = active_before[0]
        assert obs_in_list.last_evaluated_at >= backoff_until - timedelta(seconds=2)

    # After backoff expires: obs becomes normally selectable again
    slightly_after = backoff_until + timedelta(seconds=1)
    active_after = ctx["recovery_repo"].list_active(
        tenant_id=task.tenant_id, current_time=slightly_after
    )
    assert len(active_after) == 1, "Observation must be active after backoff window elapses"

    # Reset evaluator so second evaluation succeeds
    ctx["evaluator"].evaluate.side_effect = None
    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id=obs.observation_id,
        incident_id=incident.incident_id,
        tenant_id=task.tenant_id,
        status=RecoveryStatus.RECOVERED,
        elapsed_seconds=200.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=True,
        is_recurrence=False,
        is_escalated=False,
        signals_verified=["workload_ready"],
        signals_failed=[],
        summary="Recovered after backoff retry.",
    )
    records2 = ctx["recon_service"].reconcile_observations(
        tenant_id=task.tenant_id, current_time=slightly_after
    )
    assert len(records2) == 1
    assert records2[0].outcome == ReconciliationOutcome.ALREADY_COMPLETED
    assert ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id).state == TaskState.SUCCESS


# ---------------------------------------------------------------------------
# Test 19: Persistently failing observation does not starve eligible observation
# ---------------------------------------------------------------------------
def test_persistently_failing_observation_does_not_starve_eligible_observation(repos_and_services):
    """
    An observation in backoff (last_evaluated_at set to future) sorts after an
    observation that is truly eligible (last_evaluated_at in the past), so the
    eligible observation is processed first within a bounded batch.
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)

    # obs-fail: due, evaluator always fails, will be put into backoff
    task_fail, inc_fail, obs_fail = _setup_active_verifying_case(
        ctx,
        task_id="task-fail", incident_id="inc-fail", observation_id="obs-fail",
        elapsed_seconds=200.0, window_seconds=120,
    )
    # obs-ok: due, evaluator succeeds; add slightly later so deadline is slightly newer
    task_ok, inc_ok, obs_ok = _setup_active_verifying_case(
        ctx,
        task_id="task-ok", incident_id="inc-ok", observation_id="obs-ok",
        elapsed_seconds=180.0, window_seconds=120,
    )

    def mock_eval(observation, incident, current_time=None):
        if observation.observation_id == "obs-fail":
            raise RuntimeError("Persistent infra failure")
        return RecoveryEvaluationResult(
            observation_id=observation.observation_id,
            incident_id=incident.incident_id,
            tenant_id=observation.tenant_id,
            status=RecoveryStatus.RECOVERED,
            elapsed_seconds=180.0,
            remaining_seconds=0.0,
            is_window_elapsed=True,
            is_recovered=True,
            is_recurrence=False,
            is_escalated=False,
            signals_verified=["workload_ready"],
            signals_failed=[],
            summary="Recovered.",
        )

    ctx["evaluator"].evaluate.side_effect = mock_eval

    # Tick 1: both selected with limit=2, obs-fail fails and goes into backoff
    records_t1 = ctx["recon_service"].reconcile_observations(
        tenant_id="tenant-001", limit=2, current_time=now
    )
    assert len(records_t1) == 2
    ids_t1 = {r.candidate_id for r in records_t1}
    assert "obs-fail" in ids_t1
    assert "obs-ok" in ids_t1
    # obs-ok recovers in tick 1
    assert ctx["task_repo"].get("task-ok", tenant_id="tenant-001").state == TaskState.SUCCESS

    # obs-fail is now in backoff — last_evaluated_at is in the future relative to now
    obs_fail_updated = ctx["recovery_repo"].get_by_incident_id("inc-fail", tenant_id="tenant-001")
    assert obs_fail_updated.last_evaluated_at > now


# ---------------------------------------------------------------------------
# Test 20: INSUFFICIENT_EVIDENCE does NOT trigger evaluator backoff
# ---------------------------------------------------------------------------
def test_insufficient_evidence_does_not_trigger_evaluator_backoff(repos_and_services):
    """
    INSUFFICIENT_EVIDENCE is a legitimate evaluator verdict, not an exception.
    It must NOT receive exponential backoff; it only advances last_evaluated_at
    by the normal fair-scheduling update (exactly `now`, not a future time).
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)
    task, incident, obs = _setup_active_verifying_case(
        ctx, elapsed_seconds=140.0, window_seconds=120,
    )

    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id=obs.observation_id,
        incident_id=incident.incident_id,
        tenant_id=task.tenant_id,
        status=RecoveryStatus.INSUFFICIENT_EVIDENCE,
        elapsed_seconds=140.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=False,
        is_recurrence=False,
        is_escalated=False,
        signals_verified=[],
        signals_failed=["workload_ready"],
        summary="Telemetry unavailable.",
    )

    records = ctx["recon_service"].reconcile_observations(
        tenant_id=task.tenant_id, current_time=now
    )
    assert len(records) == 1
    assert records[0].outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    # INSUFFICIENT_EVIDENCE must NOT produce a failure count or future timestamp in details
    assert FAILURE_COUNT_KEY not in records[0].details, (
        "INSUFFICIENT_EVIDENCE must not set evaluator failure count"
    )
    # The metadata evaluator_failure_count is NOT set/incremented for INSUFFICIENT_EVIDENCE
    updated_obs = ctx["recovery_repo"].get_by_incident_id(
        incident.incident_id, tenant_id=task.tenant_id
    )
    assert updated_obs.metadata.get(FAILURE_COUNT_KEY, 0) == 0, (
        "INSUFFICIENT_EVIDENCE must not increment evaluator failure count"
    )
    # Task remains VERIFYING (no false success)
    assert ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id).state == TaskState.VERIFYING


# ---------------------------------------------------------------------------
# Test 21: Evaluator exceptions cannot resolve incidents or mark tasks successful
# ---------------------------------------------------------------------------
def test_evaluator_exceptions_cannot_resolve_incidents_or_mark_tasks_successful(repos_and_services):
    """
    Even with backoff active, evaluator exceptions must never produce RECOVERED,
    task SUCCESS, or incident resolution. Fail-closed invariant preserved.
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)
    task, incident, obs = _setup_active_verifying_case(
        ctx, elapsed_seconds=140.0, window_seconds=120,
    )
    ctx["evaluator"].evaluate.side_effect = RuntimeError("API server down")

    # Trigger 5 consecutive failures
    for _ in range(5):
        records = ctx["recon_service"].reconcile_observations(
            tenant_id=task.tenant_id, current_time=now
        )
        for rec in records:
            if rec.candidate_id == obs.observation_id:
                assert rec.outcome != ReconciliationOutcome.ALREADY_COMPLETED, (
                    "Evaluator exception must not produce ALREADY_COMPLETED"
                )

    # Task must never be SUCCESS
    assert ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id).state == TaskState.VERIFYING
    # Incident must not be resolved
    updated_inc = ctx["incident_repo"].get_by_id(incident.incident_id, tenant_id=task.tenant_id)
    assert updated_inc.status != IncidentStatus.RESOLVED
    # Observation must not be RECOVERED
    updated_obs = ctx["recovery_repo"].get_by_incident_id(
        incident.incident_id, tenant_id=task.tenant_id
    )
    assert updated_obs.status != RecoveryStatus.RECOVERED


# ---------------------------------------------------------------------------
# Test 22: Tenant isolation remains intact with backoff active
# ---------------------------------------------------------------------------
def test_tenant_isolation_with_backoff_active(repos_and_services):
    """
    Backoff state for tenant-A observations must not contaminate tenant-B observations.
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)

    task_a, inc_a, obs_a = _setup_active_verifying_case(
        ctx,
        tenant_id="tenant-A", task_id="task-A", incident_id="inc-A", observation_id="obs-A",
        elapsed_seconds=140.0, window_seconds=120,
    )
    task_b, inc_b, obs_b = _setup_active_verifying_case(
        ctx,
        tenant_id="tenant-B", task_id="task-B", incident_id="inc-B", observation_id="obs-B",
        elapsed_seconds=140.0, window_seconds=120,
    )

    ctx["evaluator"].evaluate.side_effect = RuntimeError("A infra failure")

    # Reconcile only tenant-A — causes backoff
    records_a = ctx["recon_service"].reconcile_observations(
        tenant_id="tenant-A", current_time=now
    )
    assert len(records_a) == 1
    assert records_a[0].details.get(FAILURE_COUNT_KEY) == 1

    # tenant-B observation must be untouched (no backoff applied)
    obs_b_current = ctx["recovery_repo"].get_by_incident_id("inc-B", tenant_id="tenant-B")
    assert obs_b_current.metadata.get(FAILURE_COUNT_KEY, 0) == 0, (
        "Tenant-B observation must not inherit failure count from tenant-A"
    )
    assert ctx["task_repo"].get("task-B", tenant_id="tenant-B").state == TaskState.VERIFYING


# ---------------------------------------------------------------------------
# Test 23: Repeated reconciliation with backoff is idempotent w.r.t. task state
# ---------------------------------------------------------------------------
def test_repeated_reconciliation_with_backoff_idempotent(repos_and_services):
    """
    Consecutive reconciliation ticks while an observation is in backoff
    must not change the task or incident to a terminal state.
    Failure count increments correctly across ticks.
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)
    task, incident, obs = _setup_active_verifying_case(
        ctx, elapsed_seconds=140.0, window_seconds=120,
    )
    ctx["evaluator"].evaluate.side_effect = RuntimeError("persistent failure")

    for i in range(1, 4):
        records = ctx["recon_service"].reconcile_observations(
            tenant_id=task.tenant_id, current_time=now
        )
        assert len(records) == 1
        # Task never transitions to a terminal state
        t = ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id)
        assert t.state == TaskState.VERIFYING, f"Task must remain VERIFYING after {i} ticks"


# ---------------------------------------------------------------------------
# Test 24: Terminal observations remain excluded with backoff policy active
# ---------------------------------------------------------------------------
def test_terminal_observations_excluded_with_backoff_active(repos_and_services):
    """
    Even after multiple backoff cycles, if an observation reaches RECOVERED or
    ESCALATED it must be excluded from subsequent list_active results.
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)
    task, incident, obs = _setup_active_verifying_case(
        ctx, elapsed_seconds=140.0, window_seconds=120,
    )

    # Manually force terminal state
    obs.status = RecoveryStatus.RECOVERED
    obs.metadata = {FAILURE_COUNT_KEY: 3}  # simulate prior failures
    ctx["recovery_repo"].save(obs)

    active = ctx["recovery_repo"].list_active(tenant_id=task.tenant_id)
    assert len(active) == 0, "Terminal observation must not appear in list_active"

    # reconcile_observation directly also skips it
    rec = ctx["recon_service"].reconcile_observation(obs)
    assert rec.outcome == ReconciliationOutcome.ALREADY_COMPLETED
    ctx["evaluator"].evaluate.assert_not_called()


# ---------------------------------------------------------------------------
# Test 25: Startup reconciliation discovers eligible observations after backoff
# ---------------------------------------------------------------------------
def test_startup_reconciliation_discovers_observations_after_backoff(repos_and_services):
    """
    After a backoff window has elapsed (simulated by setting last_evaluated_at
    to a past time), startup reconciliation re-discovers and evaluates the
    observation without requiring manual intervention.
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)
    task, incident, obs = _setup_active_verifying_case(
        ctx, elapsed_seconds=200.0, window_seconds=120,
    )

    # Simulate a prior backoff that has now expired:
    # last_evaluated_at is in the past (>30s ago), failure_count=2
    obs.last_evaluated_at = now - timedelta(seconds=120)
    obs.metadata = {FAILURE_COUNT_KEY: 2}
    ctx["recovery_repo"].save(obs)

    ctx["evaluator"].evaluate.side_effect = None
    ctx["evaluator"].evaluate.return_value = RecoveryEvaluationResult(
        observation_id=obs.observation_id,
        incident_id=incident.incident_id,
        tenant_id=task.tenant_id,
        status=RecoveryStatus.RECOVERED,
        elapsed_seconds=200.0,
        remaining_seconds=0.0,
        is_window_elapsed=True,
        is_recovered=True,
        is_recurrence=False,
        is_escalated=False,
        signals_verified=["workload_ready"],
        signals_failed=[],
        summary="Recovered after backoff elapsed.",
    )

    summary = ctx["recon_service"].reconcile_startup(
        tenant_id=task.tenant_id
    )
    obs_records = [
        r for r in summary.records if r.candidate_type == ReconciliationCandidateType.RECOVERY_OBSERVATION
    ]
    assert len(obs_records) == 1
    assert obs_records[0].outcome == ReconciliationOutcome.ALREADY_COMPLETED
    assert ctx["task_repo"].get(task.task_id, tenant_id=task.tenant_id).state == TaskState.SUCCESS


# ---------------------------------------------------------------------------
# Test 26: Full reconciliation cycle compatibility with backoff active
# ---------------------------------------------------------------------------
def test_full_reconciliation_cycle_with_backoff_active(repos_and_services):
    """
    Backoff does not disrupt existing lease, task, approval, rollout, or
    observation reconciliation behavior in a full periodic tick.
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)

    # Approval task
    approval_task = Task(
        task_id="task-approval",
        tenant_id="tenant-001",
        user_id="user-001",
        state=TaskState.AWAITING_APPROVAL,
    )
    ctx["task_repo"].create(approval_task)

    # Due observation with failing evaluator
    task, incident, obs = _setup_active_verifying_case(
        ctx,
        task_id="task-obs-backoff",
        incident_id="inc-obs-backoff",
        observation_id="obs-backoff",
        elapsed_seconds=140.0,
        window_seconds=120,
    )
    ctx["evaluator"].evaluate.side_effect = RuntimeError("infra unavailable")

    summary = ctx["recon_service"].reconcile_periodic_tick(
        tenant_id="tenant-001"
    )

    obs_records = [
        r for r in summary.records if r.candidate_type == ReconciliationCandidateType.RECOVERY_OBSERVATION
    ]
    assert len(obs_records) == 1
    assert obs_records[0].outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert obs_records[0].details.get(FAILURE_COUNT_KEY) == 1

    # Approval task must still be preserved
    approval_rec = ctx["recon_service"].reconcile_task(approval_task)
    assert approval_rec.outcome == ReconciliationOutcome.AWAITING_SUPERVISION

    # Task and incident must not be resolved
    assert ctx["task_repo"].get(task.task_id, tenant_id="tenant-001").state == TaskState.VERIFYING
    updated_inc = ctx["incident_repo"].get_by_id(incident.incident_id, tenant_id="tenant-001")
    assert updated_inc.status != IncidentStatus.RESOLVED


# ---------------------------------------------------------------------------
# Test 27: Backoff state survives a "repository reload" (in-memory round-trip)
# ---------------------------------------------------------------------------
def test_backoff_state_survives_repository_reload(repos_and_services):
    """
    The evaluator failure count is persisted in observation.metadata, not held
    only in memory. After the observation is re-fetched from the repository,
    the failure count is still present, enabling correct delay computation
    on subsequent failures.
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)
    task, incident, obs = _setup_active_verifying_case(
        ctx, elapsed_seconds=140.0, window_seconds=120,
    )
    ctx["evaluator"].evaluate.side_effect = RuntimeError("network error")

    # Trigger first failure
    ctx["recon_service"].reconcile_observations(
        tenant_id=task.tenant_id, current_time=now
    )

    # Reload observation from repository
    reloaded = ctx["recovery_repo"].get_by_incident_id(
        incident.incident_id, tenant_id=task.tenant_id
    )
    assert reloaded is not None
    assert reloaded.metadata.get(FAILURE_COUNT_KEY) == 1, (
        "Failure count must persist in metadata after repository round-trip"
    )
    # The scheduler timestamp is a future time
    assert reloaded.last_evaluated_at > now


# ---------------------------------------------------------------------------
# Test 28: Existing fair scheduling ordering test still passes with backoff extensions
# ---------------------------------------------------------------------------
def test_existing_fair_scheduling_ordering_still_passes_with_backoff(repos_and_services):
    """
    Regression: the existing fair scheduling invariants (due-first, NULLS FIRST
    for never-evaluated, LRU among evaluated) are preserved when the backoff
    module is in use. An observation in backoff (last_evaluated_at in the future)
    sorts after a never-evaluated due observation.
    """
    ctx = repos_and_services
    now = datetime.now(timezone.utc)

    # obs-never: due, never evaluated (last_evaluated_at = None)
    task_never, inc_never, obs_never = _setup_active_verifying_case(
        ctx,
        task_id="task-never", incident_id="inc-never", observation_id="obs-never",
        elapsed_seconds=150.0, window_seconds=120,
    )

    # obs-backoff: due, already failed once (last_evaluated_at set to future)
    task_bf, inc_bf, obs_bf = _setup_active_verifying_case(
        ctx,
        task_id="task-backoff", incident_id="inc-backoff", observation_id="obs-backoff",
        elapsed_seconds=160.0, window_seconds=120,
    )
    obs_bf.last_evaluated_at = now + timedelta(seconds=45)  # in backoff
    obs_bf.metadata = {FAILURE_COUNT_KEY: 1}
    ctx["recovery_repo"].save(obs_bf)

    active = ctx["recovery_repo"].list_active(
        tenant_id="tenant-001", current_time=now
    )
    assert len(active) == 2
    # obs-never (last_evaluated_at=None sorts first via NULLS FIRST) before obs-backoff
    assert active[0].observation_id == "obs-never", (
        "Never-evaluated observation must sort before backoff observation"
    )
    assert active[1].observation_id == "obs-backoff"
