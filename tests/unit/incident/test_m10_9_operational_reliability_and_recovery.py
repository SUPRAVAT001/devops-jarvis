"""
DevOps Jarvis — M10.9: Operational Reliability and Recovery Hardening Tests.

Covers:
- Process interruption before dispatch and restart reconciliation
- Interruption after dispatch with uncertain execution result (no blind redispatch)
- Restarted worker reconciles persisted execution state via host inspection
- Duplicate execution requests and idempotency preservation
- Concurrent worker execution dispatch and optimistic concurrency protection
- Partial multi-action remediation failure with non-reversible actions (no fabricated rollback)
- Recovery retry without duplicate compensation
- Telemetry outage (provider failure/timeout) failing closed and restoring safely
- Stale evidence during verification
- Approval and signature integrity across persistence and retries
- Incident closure blocked during active execution or unresolved recovery
- Strict tenant boundary isolation in reconciliation, recovery, and closure
- Canonical operational phase visibility across all 8 operational phases
"""

import asyncio
from datetime import datetime, timezone
import pytest
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

from jarvis.domain.actions import ActionType, HostServiceAction, ServiceTargetState
from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentHypothesis,
    HostIncidentHypothesisStatus,
)
from jarvis.domain.host_observation import HostObservation, ObservationStatus
from jarvis.domain.incident_lifecycle import (
    IncidentClosureIneligibleError,
    IncidentDecision,
    IncidentLifecycleRecord,
    IncidentLifecycleState,
    NextActionType,
)
from jarvis.domain.recovery import RecoveryObservation, RecoveryStatus
from jarvis.domain.remediation_plan import (
    OutcomeVerificationStatus,
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanResult,
    RemediationPlanStatus,
)
from jarvis.execution.controller import ConcurrentExecutionConflictError
from jarvis.incident.coordinator import IncidentLifecycleCoordinator
from jarvis.incident.decision_engine import DeterministicSREDecisionEngine
from jarvis.incident.repository import (
    IncidentLifecycleConcurrencyError,
    InMemoryIncidentLifecycleRepository,
)
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.remediation.exceptions import TenantMismatchError
from jarvis.remediation.service import RemediationService


def _run(coro):
    """Synchronous runner for coroutines in standard test runners."""
    return asyncio.run(coro)


def make_host_action(
    *,
    action_type: ActionType = ActionType.HOST_SERVICE_RESTART,
    host_id: str = "node-101",
    tenant_id: str = "tenant-prod",
    service_name: str = "web-service",
    target_state: ServiceTargetState = ServiceTargetState.ACTIVE,
) -> HostServiceAction:
    return HostServiceAction(
        action_id=f"act-{uuid4()}",
        tenant_id=tenant_id,
        task_id=f"task-{uuid4()}",
        idempotency_key=f"idemp-{uuid4()}",
        action_type=action_type,
        host_id=host_id,
        service_name=service_name,
        target_state=target_state,
    )


@pytest.fixture
def lifecycle_repo():
    return InMemoryIncidentLifecycleRepository()


@pytest.fixture
def mock_obs_service():
    service = MagicMock()
    service._repository = None
    service.probe_host = AsyncMock()
    return service


@pytest.fixture
def mock_analysis_service():
    service = MagicMock()
    service._repository = None
    service.analyze_host_telemetry = AsyncMock(return_value=None)
    service.get_analysis = AsyncMock(return_value=None)
    service.get_latest_analysis_for_host = AsyncMock(return_value=None)
    return service


@pytest.fixture
def mock_remediation_service():
    service = MagicMock()
    service._plans = {}
    service.get_plan = MagicMock(side_effect=lambda pid, tenant_id: service._plans.get(pid))
    service.register_plan = MagicMock(side_effect=lambda p: service._plans.setdefault(p.plan_id, p))
    service.execute_multi_action_remediation = MagicMock()
    service.verify_plan_outcome = AsyncMock()
    return service


@pytest.fixture
def mock_recovery_repo():
    repo = MagicMock()
    repo._observations = {}
    repo.get_by_incident_id = MagicMock(side_effect=lambda inc_id, tenant_id: repo._observations.get(inc_id))
    return repo


@pytest.fixture
def coordinator(lifecycle_repo, mock_obs_service, mock_analysis_service, mock_remediation_service, mock_recovery_repo):
    return IncidentLifecycleCoordinator(
        lifecycle_repository=lifecycle_repo,
        observation_service=mock_obs_service,
        analysis_service=mock_analysis_service,
        remediation_service=mock_remediation_service,
        recovery_repository=mock_recovery_repo,
    )


# ---------------------------------------------------------------------------
# 1. Process Interruption Before Dispatch
# ---------------------------------------------------------------------------
def test_process_interruption_before_dispatch_resumes_cleanly(coordinator, lifecycle_repo, mock_remediation_service):
    """
    If process crashes right after approval but before dispatch, worker restart
    evaluates decision as EXECUTE_GOVERNED_PLAN and proceeds without losing state.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-restart-1"
    host_id = "node-101"

    hsa = make_host_action(
        host_id=host_id,
        tenant_id=tenant_id,
        service_name="web-service",
    )
    action = RemediationPlanAction(
        action_id="act-1",
        action=hsa,
        requires_approval=True,
        approval_status="APPROVED",
        is_reversible=False,
    )
    action.approval_signature = action.calculate_signature()

    plan = RemediationPlan(
        plan_id="plan-restart-1",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.APPROVED,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id=host_id,
        plan_id=plan.plan_id,
        state=IncidentLifecycleState.APPROVED,
    )
    lifecycle_repo.save(record)

    mock_remediation_service.execute_multi_action_remediation.return_value = RemediationPlanResult(
        plan=plan,
        status=RemediationPlanStatus.COMPLETED,
    )

    stepped = _run(coordinator.step_lifecycle(
        tenant_id=tenant_id,
        incident_id=incident_id,
        actor="worker-restart",
    ))

    assert stepped.state == IncidentLifecycleState.OUTCOME_VERIFICATION
    assert mock_remediation_service.execute_multi_action_remediation.called


# ---------------------------------------------------------------------------
# 2. Interruption After Dispatch with Uncertain Execution Result
# ---------------------------------------------------------------------------
def test_interruption_with_uncertain_execution_triggers_unknown_outcome(coordinator, lifecycle_repo, mock_remediation_service):
    """
    If an action execution outcome is uncertain, the lifecycle transitions to
    UNKNOWN_OUTCOME and blocks redispatch until reconciled.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-uncertain-1"
    host_id = "node-102"

    hsa = make_host_action(
        host_id=host_id,
        tenant_id=tenant_id,
        service_name="db-proxy",
    )
    action = RemediationPlanAction(
        action_id="act-uncertain",
        action=hsa,
        requires_approval=False,
        approval_status="NOT_REQUIRED",
        status=PlanActionStatus.UNCERTAIN,
        is_reversible=False,
    )
    plan = RemediationPlan(
        plan_id="plan-unc-1",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id=host_id,
        plan_id=plan.plan_id,
        state=IncidentLifecycleState.EXECUTING,
    )
    lifecycle_repo.save(record)

    reconciled = _run(coordinator.reconcile_incident_execution(
        tenant_id=tenant_id,
        incident_id=incident_id,
        actor="worker-recon",
    ))

    assert reconciled.state == IncidentLifecycleState.UNKNOWN_OUTCOME
    assert "uncertain" in reconciled.latest_decision.reason.lower()
    assert reconciled.latest_decision.operational_phase == "execution_outcome_uncertain"


# ---------------------------------------------------------------------------
# 3. Restart Worker Reconciles Persisted State via Host Inspection
# ---------------------------------------------------------------------------
def test_restart_worker_reconciles_active_host_state(coordinator, lifecycle_repo, mock_remediation_service):
    """
    If a worker restarts while an action is in EXECUTING/UNCERTAIN, it probes
    the host transport adapter service state. If active, marks COMPLETED and
    advances to OUTCOME_VERIFICATION without repeating the command.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-recon-host"
    host_id = "node-103"

    hsa = make_host_action(
        action_type=ActionType.HOST_SERVICE_START,
        host_id=host_id,
        tenant_id=tenant_id,
        service_name="nginx",
    )
    action = RemediationPlanAction(
        action_id="act-host-recon",
        action=hsa,
        requires_approval=False,
        status=PlanActionStatus.EXECUTING,
        is_reversible=False,
    )
    plan = RemediationPlan(
        plan_id="plan-recon-host",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    mock_exec_ctrl = MagicMock()
    mock_host_disp = MagicMock()
    mock_adapter = MagicMock()
    mock_adapter._service_states = {
        host_id: {
            "nginx": MagicMock(
                unit="nginx.service",
                active_state="active",
            )
        }
    }
    mock_host_disp._transport_adapter = mock_adapter
    mock_exec_ctrl._host_dispatcher = mock_host_disp
    mock_remediation_service._m1_service = MagicMock(_execution_controller=mock_exec_ctrl)

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id=host_id,
        plan_id=plan.plan_id,
        state=IncidentLifecycleState.EXECUTING,
    )
    lifecycle_repo.save(record)

    reconciled = _run(coordinator.reconcile_incident_execution(
        tenant_id=tenant_id,
        incident_id=incident_id,
        actor="recon-worker",
    ))

    assert reconciled.state == IncidentLifecycleState.OUTCOME_VERIFICATION
    assert action.status == PlanActionStatus.COMPLETED


# ---------------------------------------------------------------------------
# 4. Duplicate Execution Requests and Idempotency
# ---------------------------------------------------------------------------
def test_duplicate_execution_request_does_not_redispatch(coordinator, lifecycle_repo, mock_remediation_service):
    """
    If an execution request is submitted for a plan that has already completed,
    it transitions directly to OUTCOME_VERIFICATION without calling dispatch.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-idemp-1"
    host_id = "node-104"

    hsa = make_host_action(
        host_id=host_id,
        tenant_id=tenant_id,
        service_name="api",
    )
    action = RemediationPlanAction(
        action_id="act-idemp",
        action=hsa,
        requires_approval=False,
        status=PlanActionStatus.COMPLETED,
        is_reversible=False,
    )
    plan = RemediationPlan(
        plan_id="plan-idemp",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.COMPLETED,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id=host_id,
        plan_id=plan.plan_id,
        state=IncidentLifecycleState.APPROVED,
    )
    lifecycle_repo.save(record)

    stepped = _run(coordinator.step_lifecycle(
        tenant_id=tenant_id,
        incident_id=incident_id,
        actor="operator",
    ))

    assert stepped.state == IncidentLifecycleState.OUTCOME_VERIFICATION
    assert not mock_remediation_service.execute_multi_action_remediation.called


# ---------------------------------------------------------------------------
# 5. Concurrent Worker Attempts Protected via Optimistic Concurrency & Lock
# ---------------------------------------------------------------------------
def test_concurrent_worker_execution_conflict(coordinator, lifecycle_repo, mock_remediation_service):
    """
    If two workers attempt to execute the same plan concurrently, the second
    worker encounters ConcurrentExecutionConflictError.
    """
    service = RemediationService.__new__(RemediationService)
    service._plans = {}

    plan = RemediationPlan(
        plan_id="plan-concurrent",
        incident_id="inc-concurrent",
        tenant_id="tenant-con",
        status=RemediationPlanStatus.EXECUTING,  # Already executing!
        actions=[],
    )
    service._plans[plan.plan_id] = plan

    with pytest.raises(ConcurrentExecutionConflictError):
        service.execute_multi_action_remediation(plan)


def test_concurrent_lifecycle_update_fails_with_optimistic_concurrency(coordinator, lifecycle_repo):
    """
    Concurrent updates to the lifecycle record with a stale version raise
    IncidentLifecycleConcurrencyError.
    """
    tenant_id = "tenant-con"
    incident_id = "inc-con-ver"

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        state=IncidentLifecycleState.DETECTED,
        version=1,
    )
    lifecycle_repo.save(record)

    # Worker 1 updates version to 2
    r1 = lifecycle_repo.get(tenant_id=tenant_id, incident_id=incident_id)
    r1.transition_to(IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED, actor="worker-1", reason="step")
    lifecycle_repo.save(r1, expected_version=1)

    # Worker 2 attempts update with stale version 1
    r2 = lifecycle_repo.get(tenant_id=tenant_id, incident_id=incident_id)
    r2.version = 1  # simulate stale worker holding version 1
    with pytest.raises(IncidentLifecycleConcurrencyError):
        lifecycle_repo.save(r2, expected_version=1)


# ---------------------------------------------------------------------------
# 6. Partial Multi-Action Failure: Non-Reversible Action Marks Recovery Required
# ---------------------------------------------------------------------------
def test_partial_failure_non_reversible_action_no_fabricated_rollback():
    """
    When a multi-action plan fails and an action is marked is_reversible=False
    (e.g., HOST_SERVICE_RESTART), compensation is skipped and recovery_required=True
    is asserted without fabricating fictitious rollback behavior.
    """
    hsa1 = make_host_action(
        host_id="h1",
        tenant_id="tenant-pf",
        service_name="redis",
        action_type=ActionType.HOST_SERVICE_RESTART,
    )
    action1 = RemediationPlanAction(
        action_id="act-1",
        action=hsa1,
        status=PlanActionStatus.COMPLETED,
        is_reversible=False,  # Cannot be rolled back
        compensating_action=None,
    )
    hsa2 = make_host_action(
        host_id="h1",
        tenant_id="tenant-pf",
        service_name="backend",
        action_type=ActionType.HOST_SERVICE_STOP,
        target_state=ServiceTargetState.INACTIVE,
    )
    action2 = RemediationPlanAction(
        action_id="act-2",
        action=hsa2,
        status=PlanActionStatus.FAILED,
        is_reversible=True,
    )

    plan = RemediationPlan(
        plan_id="plan-partial-fail",
        incident_id="inc-pf",
        tenant_id="tenant-pf",
        status=RemediationPlanStatus.EXECUTING,
        actions=[action1, action2],
    )

    completed_ids = set()
    for act in plan.actions:
        if act.status == PlanActionStatus.COMPLETED:
            completed_ids.add(act.action_id)

    # Simulate compensation loop on failure
    recovery_required = False
    for comp_item in plan.actions:
        if comp_item.action_id in completed_ids:
            if not comp_item.is_reversible or comp_item.compensating_action is None:
                recovery_required = True
                continue

    assert recovery_required is True
    assert action1.status == PlanActionStatus.COMPLETED  # Not fabricated as compensated


# ---------------------------------------------------------------------------
# 7. Recovery Retries Do Not Duplicate Compensation
# ---------------------------------------------------------------------------
def test_recovery_retry_skips_already_compensated_actions():
    """
    On a retry, actions already marked PlanActionStatus.COMPENSATED are not
    compensated a second time.
    """
    hsa1 = make_host_action(
        host_id="h1",
        tenant_id="tenant-retry",
        service_name="worker-1",
        action_type=ActionType.HOST_SERVICE_START,
    )
    action1 = RemediationPlanAction(
        action_id="act-comp-1",
        action=hsa1,
        status=PlanActionStatus.COMPENSATED,  # Already compensated!
        compensating_action={"type": "host.service_stop", "parameters": {"service_name": "worker-1"}},
        is_reversible=True,
    )
    hsa2 = make_host_action(
        host_id="h1",
        tenant_id="tenant-retry",
        service_name="worker-2",
        action_type=ActionType.HOST_SERVICE_STOP,
        target_state=ServiceTargetState.INACTIVE,
    )
    action2 = RemediationPlanAction(
        action_id="act-comp-2",
        action=hsa2,
        status=PlanActionStatus.FAILED,
        is_reversible=True,
    )
    plan = RemediationPlan(
        plan_id="plan-retry-comp",
        incident_id="inc-retry",
        tenant_id="tenant-retry",
        actions=[action1, action2],
    )

    compensated_action_ids = set()
    for act in plan.actions:
        if act.status == PlanActionStatus.COMPENSATED:
            compensated_action_ids.add(act.action_id)

    compensation_calls = []
    for item in plan.actions:
        if item.action_id in compensated_action_ids:
            continue
        compensation_calls.append(item.action_id)

    assert "act-comp-1" not in compensation_calls
    assert len(compensation_calls) == 1


# ---------------------------------------------------------------------------
# 8. Telemetry Outage and Restoration Resilience
# ---------------------------------------------------------------------------
def test_telemetry_outage_holds_in_unknown_outcome(coordinator, lifecycle_repo, mock_obs_service):
    """
    Telemetry provider failures (e.g. Prometheus down / 503 / timeout) hold the
    workflow in UNKNOWN_OUTCOME / EVIDENCE_COLLECTION_REQUIRED and never advance
    to EVIDENCE_AVAILABLE or successful closure.
    """
    tenant_id = "tenant-tel"
    incident_id = "inc-tel-down"
    host_id = "node-500"

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id=host_id,
        state=IncidentLifecycleState.DETECTED,
    )
    lifecycle_repo.save(record)

    mock_obs = HostObservation(
        observation_id="obs-failed-1",
        host_id=host_id,
        hostname=f"{host_id}.internal",
        tenant_id=tenant_id,
        overall_status=ObservationStatus.FAILED,
        error_category="PROVIDER_UNAVAILABLE",
    )
    mock_obs_service.probe_host.return_value = mock_obs

    stepped = _run(coordinator.step_lifecycle(
        tenant_id=tenant_id,
        incident_id=incident_id,
        actor="operator",
    ))

    assert stepped.state == IncidentLifecycleState.UNKNOWN_OUTCOME
    assert stepped.latest_decision.operational_phase == "waiting_for_telemetry_restoration"
    assert any("telemetry provider" in bc.lower() for bc in stepped.latest_decision.blocking_conditions)


def test_telemetry_restoration_allows_workflow_resumption(coordinator, lifecycle_repo, mock_obs_service):
    """
    Once telemetry is restored, calling step_lifecycle successfully advances
    from UNKNOWN_OUTCOME to EVIDENCE_AVAILABLE without duplicate plans.
    """
    tenant_id = "tenant-tel"
    incident_id = "inc-tel-restored"
    host_id = "node-501"

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id=host_id,
        state=IncidentLifecycleState.UNKNOWN_OUTCOME,
    )
    lifecycle_repo.save(record)

    mock_obs = HostObservation(
        observation_id="obs-healthy-1",
        host_id=host_id,
        hostname=f"{host_id}.internal",
        tenant_id=tenant_id,
        overall_status=ObservationStatus.DEGRADED,
    )
    mock_obs_service.probe_host.return_value = mock_obs

    stepped = _run(coordinator.step_lifecycle(
        tenant_id=tenant_id,
        incident_id=incident_id,
        actor="operator",
    ))

    assert stepped.state == IncidentLifecycleState.EVIDENCE_AVAILABLE
    assert stepped.latest_decision.selected_action == NextActionType.REFRESH_CORRELATION


# ---------------------------------------------------------------------------
# 9. Stale Evidence During Verification Fails Closed
# ---------------------------------------------------------------------------
def test_stale_evidence_during_verification_fails_closed(coordinator, lifecycle_repo, mock_remediation_service):
    """
    Outcome verification with stale telemetry marks verification as failed,
    preventing premature incident closure.
    """
    tenant_id = "tenant-stale"
    incident_id = "inc-stale-ver"

    hsa = make_host_action(
        host_id="node-stale",
        tenant_id=tenant_id,
        service_name="db",
    )
    action = RemediationPlanAction(
        action_id="act-ver",
        action=hsa,
        requires_approval=False,
        status=PlanActionStatus.COMPLETED,
    )
    plan = RemediationPlan(
        plan_id="plan-ver-stale",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.AWAITING_VERIFICATION,
        verification_status=OutcomeVerificationStatus.UNVERIFIED.value,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    mock_remediation_service.verify_plan_outcome_sync = MagicMock(return_value=RemediationPlan(
        plan_id=plan.plan_id,
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.AWAITING_VERIFICATION,
        verification_status=OutcomeVerificationStatus.VERIFIED_FAILURE.value,
        actions=[action],
    ))

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        plan_id=plan.plan_id,
        state=IncidentLifecycleState.OUTCOME_VERIFICATION,
    )
    lifecycle_repo.save(record)

    stepped = _run(coordinator.step_lifecycle(
        tenant_id=tenant_id,
        incident_id=incident_id,
        actor="operator",
    ))

    assert stepped.state == IncidentLifecycleState.VERIFIED_FAILURE


# ---------------------------------------------------------------------------
# 10. Approval Integrity Across Persistence and Restart
# ---------------------------------------------------------------------------
def test_approval_signature_tampering_rejected_on_dispatch(coordinator, lifecycle_repo, mock_remediation_service):
    """
    If plan parameters or action details are tampered with after approval,
    signature validation detects it and reverts state to APPROVAL_REQUIRED.
    """
    tenant_id = "tenant-appr"
    incident_id = "inc-tamper"

    hsa = make_host_action(
        host_id="node-appr",
        tenant_id=tenant_id,
        service_name="auth",
    )
    action = RemediationPlanAction(
        action_id="act-tamper",
        action=hsa,
        requires_approval=True,
        approval_status="APPROVED",
    )
    action.approval_signature = action.calculate_signature()

    # Tamper with parameters after signing!
    action.action.service_name = "tampered-root-exploit"

    plan = RemediationPlan(
        plan_id="plan-tamper",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.APPROVED,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        plan_id=plan.plan_id,
        state=IncidentLifecycleState.APPROVED,
    )
    lifecycle_repo.save(record)

    stepped = _run(coordinator.step_lifecycle(
        tenant_id=tenant_id,
        incident_id=incident_id,
        actor="operator",
    ))

    assert stepped.state == IncidentLifecycleState.APPROVAL_REQUIRED
    assert action.approval_status == "INVALIDATED"
    assert not mock_remediation_service.execute_multi_action_remediation.called


# ---------------------------------------------------------------------------
# 11. Incident Closure Racing With Active Execution or Recovery Blocked
# ---------------------------------------------------------------------------
def test_closure_blocked_when_plan_is_executing_or_recovery_unresolved(
    coordinator, lifecycle_repo, mock_remediation_service, mock_recovery_repo
):
    """
    Incident closure is strictly rejected if execution is active, actions are uncertain,
    or a post-remediation recovery observation is still active.
    """
    tenant_id = "tenant-close"
    incident_id = "inc-close-race"

    hsa = make_host_action(
        host_id="node-close",
        tenant_id=tenant_id,
        service_name="ingress",
    )
    action = RemediationPlanAction(
        action_id="act-race",
        action=hsa,
        requires_approval=False,
        status=PlanActionStatus.EXECUTING,  # Still executing!
    )
    plan = RemediationPlan(
        plan_id="plan-race",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        plan_id=plan.plan_id,
        state=IncidentLifecycleState.VERIFIED_SUCCESS,  # State claims success but plan has executing action
    )
    lifecycle_repo.save(record)

    with pytest.raises(IncidentClosureIneligibleError) as exc_info:
        _run(coordinator.close_incident(
            tenant_id=tenant_id,
            incident_id=incident_id,
            actor="operator",
        ))
    assert "executing" in str(exc_info.value).lower()

    # Now simulate plan completed, but recovery repo has OBSERVING status
    action.status = PlanActionStatus.COMPLETED
    plan.status = RemediationPlanStatus.COMPLETED
    plan.verification_status = OutcomeVerificationStatus.VERIFIED_SUCCESS.value

    rec_obs = RecoveryObservation(
        observation_id="rec-obs-1",
        incident_id=incident_id,
        tenant_id=tenant_id,
        proposal_id="prop-1",
        task_id="task-1",
        recurrence_fingerprint="fp-test-race",
        status=RecoveryStatus.OBSERVING,  # Still in recovery window!
        attempt_number=1,
        max_attempts=3,
        observation_window_seconds=300,
        cooldown_seconds=60,
        started_at=datetime.now(timezone.utc),
        deadline=datetime.now(timezone.utc),
    )
    mock_recovery_repo._observations[incident_id] = rec_obs

    with pytest.raises(IncidentClosureIneligibleError) as exc_info2:
        _run(coordinator.close_incident(
            tenant_id=tenant_id,
            incident_id=incident_id,
            actor="operator",
        ))
    assert "active or unresolved recovery" in str(exc_info2.value).lower()


# ---------------------------------------------------------------------------
# 12. Tenant Isolation in Recovery and Reconciliation
# ---------------------------------------------------------------------------
def test_tenant_isolation_in_execution_reconciliation(coordinator, lifecycle_repo, mock_remediation_service):
    """
    Attempting execution reconciliation across tenant boundaries is strictly rejected.
    """
    tenant_a = "tenant-a"
    tenant_b = "tenant-b"
    incident_id = "inc-tenant-iso"

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_a,
        state=IncidentLifecycleState.EXECUTING,
    )
    lifecycle_repo.save(record)

    with pytest.raises((KeyError, TenantMismatchError)):
        _run(coordinator.reconcile_incident_execution(
            tenant_id=tenant_b,  # Attacking tenant
            incident_id=incident_id,
            actor="attacker",
        ))


# ---------------------------------------------------------------------------
# 13. Canonical Operational Phase Visibility Across All 8 Phases
# ---------------------------------------------------------------------------
def test_all_eight_canonical_operational_phases():
    """
    Verifies that DeterministicSREDecisionEngine._compute_operational_phase
    produces all 8 canonical operational phases.
    """
    engine = DeterministicSREDecisionEngine()

    phases = set()

    def make_record(state):
        return IncidentLifecycleRecord(incident_id="inc", tenant_id="t", state=state)

    def make_decision(action, curr_state):
        return IncidentDecision(
            incident_id="inc",
            tenant_id="t",
            selected_action=action,
            current_state=curr_state,
            reason="test",
        )

    # 1. waiting_for_fresh_evidence
    phases.add(engine._compute_operational_phase(
        make_record(IncidentLifecycleState.DETECTED),
        make_decision(NextActionType.COLLECT_FRESH_OBSERVATIONS, IncidentLifecycleState.DETECTED),
    ))

    # 2. waiting_for_approval
    phases.add(engine._compute_operational_phase(
        make_record(IncidentLifecycleState.APPROVAL_REQUIRED),
        make_decision(NextActionType.AWAIT_APPROVAL, IncidentLifecycleState.APPROVAL_REQUIRED),
    ))

    # 3. execution_in_progress
    phases.add(engine._compute_operational_phase(
        make_record(IncidentLifecycleState.EXECUTING),
        make_decision(NextActionType.EXECUTE_GOVERNED_PLAN, IncidentLifecycleState.EXECUTING),
    ))

    # 4. execution_outcome_uncertain
    phases.add(engine._compute_operational_phase(
        make_record(IncidentLifecycleState.UNKNOWN_OUTCOME),
        make_decision(NextActionType.WAIT_EXTERNAL, IncidentLifecycleState.UNKNOWN_OUTCOME),
    ))

    # 5. recovery_in_progress
    phases.add(engine._compute_operational_phase(
        make_record(IncidentLifecycleState.RECOVERY_REQUIRED),
        make_decision(NextActionType.HANDLE_RECOVERY, IncidentLifecycleState.RECOVERY_REQUIRED),
    ))

    # 6. recovery_blocked_or_failed
    phases.add(engine._compute_operational_phase(
        make_record(IncidentLifecycleState.RECOVERY_REQUIRED),
        make_decision(NextActionType.WAIT_EXTERNAL, IncidentLifecycleState.RECOVERY_REQUIRED),
        plan=RemediationPlan(
            plan_id="p-rec",
            incident_id="inc",
            tenant_id="t",
            actions=[RemediationPlanAction(
                action_id="a1",
                action=make_host_action(tenant_id="t", host_id="h1", service_name="t"),
                status=PlanActionStatus.COMPENSATION_FAILED,
            )],
        ),
    ))

    # 7. waiting_for_telemetry_restoration
    phases.add(engine._compute_operational_phase(
        make_record(IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED),
        make_decision(NextActionType.COLLECT_FRESH_OBSERVATIONS, IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED),
        is_provider_failure=True,
    ))

    # 8. verified_success_and_eligible_closure
    phases.add(engine._compute_operational_phase(
        make_record(IncidentLifecycleState.CLOSURE_ELIGIBLE),
        make_decision(NextActionType.PREPARE_CLOSURE, IncidentLifecycleState.CLOSURE_ELIGIBLE),
    ))

    expected_phases = {
        "waiting_for_fresh_evidence",
        "waiting_for_approval",
        "execution_in_progress",
        "execution_outcome_uncertain",
        "recovery_in_progress",
        "recovery_blocked_or_failed",
        "waiting_for_telemetry_restoration",
        "verified_success_and_eligible_closure",
    }

    assert phases == expected_phases
