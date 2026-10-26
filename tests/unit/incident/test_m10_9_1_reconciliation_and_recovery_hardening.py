"""
Unit test suite for DevOps Jarvis M10.9.1:
Evidence-Based Execution Reconciliation and Recovery Contract Hardening.

Covers all 14 targeted scenarios:
1. START reconciliation with a fresh active observation.
2. STOP reconciliation when the service remains active.
3. STOP reconciliation when the service is authoritatively inactive.
4. RESTART reconciliation with an active service but no evidence of a restart.
5. Missing, stale, and contradictory observations.
6. Simulated evidence versus external-host evidence.
7. Telemetry outage during an uncertain execution.
8. Recovery after telemetry becomes available again.
9. Reversibility and compensation-contract enforcement.
10. Partial failure involving a non-reversible action.
11. Repeated reconciliation and execution requests.
12. Concurrent worker execution attempts.
13. Approval and signature enforcement during resumed execution.
14. Regression of the existing M10.8.1 and M10.9 lifecycle and recovery behavior.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from jarvis.domain.actions import ActionType, HostRollbackAction, HostServiceAction, ServiceTargetState
from jarvis.domain.execution import ExecutionRequest, ExecutionResult, ExecutionStatus
from jarvis.domain.host_incident import HostIncidentAnalysis, HostIncidentHypothesisStatus
from jarvis.domain.host_observation import (
    HostHealthIndicators,
    HostObservation,
    HostObservationProvenance,
    HostReachability,
    ObservationErrorCategory,
    ObservationStatus,
    ObservedServiceState,
    ServiceObservation,
)
from jarvis.domain.incident_lifecycle import (
    IncidentClosureIneligibleError,
    IncidentLifecycleRecord,
    IncidentLifecycleState,
    NextActionType,
)
from jarvis.domain.recovery import RecoveryObservation, RecoveryStatus
from jarvis.domain.remediation_plan import (
    OutcomeVerificationResult,
    OutcomeVerificationStatus,
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanResult,
    RemediationPlanStatus,
)
from jarvis.execution.controller import ConcurrentExecutionConflictError, ExecutionController
from jarvis.host.dispatcher import GovernedHostDispatcher
from jarvis.host.transport import HostTransportResult, HostTransportStatus, SimulatedHostTransportAdapter
from jarvis.incident.coordinator import IncidentLifecycleCoordinator
from jarvis.incident.decision_engine import DeterministicSREDecisionEngine
from jarvis.incident.repository import InMemoryIncidentLifecycleRepository
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.remediation.service import RemediationService


def _run(coro):
    """Synchronous runner for async coroutines."""
    return asyncio.run(coro)


def make_host_action(
    *,
    action_type: ActionType = ActionType.HOST_SERVICE_START,
    host_id: str = "node-101",
    tenant_id: str = "tenant-prod",
    service_name: str = "nginx",
    target_state: ServiceTargetState | None = None,
) -> HostServiceAction:
    if target_state is None:
        if action_type in (ActionType.HOST_SERVICE_START, ActionType.HOST_SERVICE_RESTART):
            target_state = ServiceTargetState.ACTIVE
        elif action_type == ActionType.HOST_SERVICE_STOP:
            target_state = ServiceTargetState.INACTIVE

    return HostServiceAction(
        action_id=f"act-{uuid4().hex[:8]}",
        task_id=f"task-{uuid4().hex[:8]}",
        action_type=action_type,
        tenant_id=tenant_id,
        host_id=host_id,
        service_name=service_name,
        target_state=target_state,
        idempotency_key=f"idemp-{uuid4().hex[:8]}",
    )


def make_host_observation(
    *,
    host_id: str = "node-101",
    tenant_id: str = "tenant-prod",
    reachability: HostReachability = HostReachability.REACHABLE,
    overall_status: ObservationStatus = ObservationStatus.HEALTHY,
    services: dict[str, ServiceObservation] | None = None,
    error_category: ObservationErrorCategory | None = None,
    error_message: str | None = None,
    is_simulated: bool = True,
    age_seconds: float = 0.0,
) -> HostObservation:
    now = datetime.now(timezone.utc) - timedelta(seconds=age_seconds)
    return HostObservation(
        observation_id=str(uuid4()),
        tenant_id=tenant_id,
        host_id=host_id,
        hostname=f"{host_id}.corp",
        reachability=reachability,
        overall_status=overall_status,
        services=services or {},
        error_category=error_category,
        error_message=error_message,
        is_simulated=is_simulated,
        collected_at=now,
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
def coordinator(lifecycle_repo, mock_obs_service, mock_remediation_service, mock_recovery_repo):
    return IncidentLifecycleCoordinator(
        lifecycle_repository=lifecycle_repo,
        observation_service=mock_obs_service,
        remediation_service=mock_remediation_service,
        recovery_repository=mock_recovery_repo,
    )


# ===========================================================================
# 1. START reconciliation with a fresh active observation
# ===========================================================================
def test_01_start_reconciliation_fresh_active_observation(coordinator, lifecycle_repo, mock_obs_service, mock_remediation_service):
    """
    HOST_SERVICE_START: A fresh, authoritative observation of the service
    being active satisfies the desired-state postcondition.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-start-1"
    host_id = "node-start-1"

    hsa = make_host_action(
        action_type=ActionType.HOST_SERVICE_START,
        host_id=host_id,
        tenant_id=tenant_id,
        service_name="nginx",
    )
    action = RemediationPlanAction(
        action_id="act-start",
        action=hsa,
        status=PlanActionStatus.EXECUTING,
    )
    plan = RemediationPlan(
        plan_id="plan-start-1",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    # Telemetry observes nginx as active
    mock_obs_service.probe_host.return_value = make_host_observation(
        host_id=host_id,
        tenant_id=tenant_id,
        services={
            "nginx": ServiceObservation(
                service_name="nginx",
                state=ObservedServiceState.ACTIVE,
                last_changed_at=datetime.now(timezone.utc),
            )
        },
    )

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

    assert action.status == PlanActionStatus.COMPLETED
    assert reconciled.state == IncidentLifecycleState.OUTCOME_VERIFICATION
    assert action.outcome_verification.status == OutcomeVerificationStatus.VERIFIED_SUCCESS


# ===========================================================================
# 2. STOP reconciliation when the service remains active
# ===========================================================================
def test_02_stop_reconciliation_when_service_remains_active(coordinator, lifecycle_repo, mock_obs_service, mock_remediation_service):
    """
    HOST_SERVICE_STOP: An observation that the service remains active must
    NOT mark the action completed. Preserves UNCERTAIN and UNKNOWN_OUTCOME.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-stop-1"
    host_id = "node-stop-1"

    hsa = make_host_action(
        action_type=ActionType.HOST_SERVICE_STOP,
        host_id=host_id,
        tenant_id=tenant_id,
        service_name="worker-svc",
    )
    action = RemediationPlanAction(
        action_id="act-stop",
        action=hsa,
        status=PlanActionStatus.EXECUTING,
    )
    plan = RemediationPlan(
        plan_id="plan-stop-1",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    # Telemetry observes worker-svc remains ACTIVE
    mock_obs_service.probe_host.return_value = make_host_observation(
        host_id=host_id,
        tenant_id=tenant_id,
        services={
            "worker-svc": ServiceObservation(
                service_name="worker-svc",
                state=ObservedServiceState.ACTIVE,
            )
        },
    )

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

    # Action MUST NOT be marked COMPLETED
    assert action.status == PlanActionStatus.UNCERTAIN
    assert reconciled.state == IncidentLifecycleState.UNKNOWN_OUTCOME
    assert reconciled.latest_decision.operational_phase == "execution_outcome_uncertain"


# ===========================================================================
# 3. STOP reconciliation when the service is authoritatively inactive
# ===========================================================================
def test_03_stop_reconciliation_when_service_is_authoritatively_inactive(coordinator, lifecycle_repo, mock_obs_service, mock_remediation_service):
    """
    HOST_SERVICE_STOP: An authoritative observation of inactive/stopped
    satisfies the postcondition.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-stop-2"
    host_id = "node-stop-2"

    hsa = make_host_action(
        action_type=ActionType.HOST_SERVICE_STOP,
        host_id=host_id,
        tenant_id=tenant_id,
        service_name="worker-svc",
    )
    action = RemediationPlanAction(
        action_id="act-stop-2",
        action=hsa,
        status=PlanActionStatus.EXECUTING,
    )
    plan = RemediationPlan(
        plan_id="plan-stop-2",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    # Telemetry observes worker-svc is INACTIVE
    mock_obs_service.probe_host.return_value = make_host_observation(
        host_id=host_id,
        tenant_id=tenant_id,
        services={
            "worker-svc": ServiceObservation(
                service_name="worker-svc",
                state=ObservedServiceState.INACTIVE,
            )
        },
    )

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

    assert action.status == PlanActionStatus.COMPLETED
    assert reconciled.state == IncidentLifecycleState.OUTCOME_VERIFICATION


# ===========================================================================
# 4. RESTART reconciliation with an active service but no evidence of a restart
# ===========================================================================
def test_04_restart_reconciliation_active_service_without_restart_evidence(coordinator, lifecycle_repo, mock_obs_service, mock_remediation_service):
    """
    HOST_SERVICE_RESTART: An active service alone must not prove that a restart
    occurred. Missing restart evidence preserves an uncertain outcome.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-restart-1"
    host_id = "node-restart-1"

    hsa = make_host_action(
        action_type=ActionType.HOST_SERVICE_RESTART,
        host_id=host_id,
        tenant_id=tenant_id,
        service_name="api-gateway",
    )
    action = RemediationPlanAction(
        action_id="act-restart-1",
        action=hsa,
        status=PlanActionStatus.EXECUTING,
    )
    plan = RemediationPlan(
        plan_id="plan-restart-1",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    # Observation shows active service, but last_changed_at is None (no restart evidence)
    mock_obs_service.probe_host.return_value = make_host_observation(
        host_id=host_id,
        tenant_id=tenant_id,
        services={
            "api-gateway": ServiceObservation(
                service_name="api-gateway",
                state=ObservedServiceState.ACTIVE,
                last_changed_at=None,  # No restart evidence!
            )
        },
    )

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

    # Must NOT be marked COMPLETED; active alone does not prove restart
    assert action.status == PlanActionStatus.UNCERTAIN
    assert reconciled.state == IncidentLifecycleState.UNKNOWN_OUTCOME


# ===========================================================================
# 5. Missing, stale, and contradictory observations
# ===========================================================================
def test_05_missing_stale_and_contradictory_observations(coordinator, lifecycle_repo, mock_obs_service, mock_remediation_service):
    """
    Missing, stale, or contradictory observations must not establish successful execution.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-stale-1"
    host_id = "node-stale-1"

    hsa = make_host_action(action_type=ActionType.HOST_SERVICE_START, host_id=host_id, tenant_id=tenant_id)
    action = RemediationPlanAction(action_id="act-stale", action=hsa, status=PlanActionStatus.EXECUTING)
    plan = RemediationPlan(
        plan_id="plan-stale",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    # Case A: Stale observation (360 seconds old > 300s threshold)
    mock_obs_service.probe_host.return_value = make_host_observation(
        host_id=host_id,
        tenant_id=tenant_id,
        overall_status=ObservationStatus.STALE,
        age_seconds=400,
        services={"nginx": ServiceObservation(service_name="nginx", state=ObservedServiceState.ACTIVE)},
    )
    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id=host_id,
        plan_id=plan.plan_id,
        state=IncidentLifecycleState.EXECUTING,
    )
    lifecycle_repo.save(record)

    reconciled = _run(coordinator.reconcile_incident_execution(tenant_id=tenant_id, incident_id=incident_id))
    assert action.status == PlanActionStatus.UNCERTAIN
    assert reconciled.state == IncidentLifecycleState.UNKNOWN_OUTCOME

    # Case B: Missing service in telemetry
    mock_obs_service.probe_host.return_value = make_host_observation(
        host_id=host_id,
        tenant_id=tenant_id,
        services={"other-service": ServiceObservation(service_name="other-service", state=ObservedServiceState.ACTIVE)},
    )
    reconciled = _run(coordinator.reconcile_incident_execution(tenant_id=tenant_id, incident_id=incident_id))
    assert action.status == PlanActionStatus.UNCERTAIN

    # Case C: Contradictory host reachability
    mock_obs_service.probe_host.return_value = make_host_observation(
        host_id=host_id,
        tenant_id=tenant_id,
        reachability=HostReachability.UNREACHABLE,
    )
    reconciled = _run(coordinator.reconcile_incident_execution(tenant_id=tenant_id, incident_id=incident_id))
    assert action.status == PlanActionStatus.UNCERTAIN


# ===========================================================================
# 6. Simulated evidence versus external-host evidence
# ===========================================================================
def test_06_simulated_evidence_vs_external_host_evidence(coordinator, lifecycle_repo, mock_remediation_service):
    """
    Evidence from a simulated adapter must not be accepted as proof of actual
    external infrastructure state when allow_simulated_host_execution is False.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-sim-proof"
    host_id = "node-real-1"

    hsa = make_host_action(
        action_type=ActionType.HOST_SERVICE_START,
        host_id=host_id,
        tenant_id=tenant_id,
        service_name="nginx",
    )
    action = RemediationPlanAction(
        action_id="act-sim-proof",
        action=hsa,
        status=PlanActionStatus.EXECUTING,
    )
    plan = RemediationPlan(
        plan_id="plan-sim-proof",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    # Controller with simulated adapter but allow_simulated_host_execution = False
    mock_exec_ctrl = MagicMock()
    mock_exec_ctrl._allow_simulated_host_execution = False  # LIVE ONLY MODE
    mock_host_disp = MagicMock()
    mock_adapter = MagicMock()
    mock_adapter.is_simulated = True  # Simulated adapter
    mock_adapter._service_states = {
        (host_id, "nginx"): MagicMock(value="active", active_state="active")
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

    reconciled = _run(coordinator.reconcile_incident_execution(tenant_id=tenant_id, incident_id=incident_id))

    # Must be rejected because simulated adapter evidence cannot prove real host state
    assert action.status == PlanActionStatus.UNCERTAIN
    assert reconciled.state == IncidentLifecycleState.UNKNOWN_OUTCOME


# ===========================================================================
# 7. Telemetry outage during an uncertain execution
# ===========================================================================
def test_07_telemetry_outage_during_uncertain_execution(coordinator, lifecycle_repo, mock_obs_service, mock_remediation_service):
    """
    Telemetry provider failure during execution uncertainty holds the workflow
    in UNKNOWN_OUTCOME with phase 'waiting_for_telemetry_restoration'.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-outage-1"
    host_id = "node-outage-1"

    hsa = make_host_action(action_type=ActionType.HOST_SERVICE_START, host_id=host_id, tenant_id=tenant_id)
    action = RemediationPlanAction(action_id="act-outage", action=hsa, status=PlanActionStatus.UNCERTAIN)
    plan = RemediationPlan(
        plan_id="plan-outage",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    # Telemetry probe reports PROVIDER_UNAVAILABLE
    mock_obs_service.probe_host.return_value = make_host_observation(
        host_id=host_id,
        tenant_id=tenant_id,
        overall_status=ObservationStatus.FAILED,
        error_category=ObservationErrorCategory.PROVIDER_UNAVAILABLE,
        error_message="Prometheus connection refused",
    )

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id=host_id,
        plan_id=plan.plan_id,
        state=IncidentLifecycleState.EXECUTING,
    )
    lifecycle_repo.save(record)

    reconciled = _run(coordinator.reconcile_incident_execution(tenant_id=tenant_id, incident_id=incident_id))

    assert reconciled.state == IncidentLifecycleState.UNKNOWN_OUTCOME
    assert reconciled.latest_decision.operational_phase == "waiting_for_telemetry_restoration"
    assert any("telemetry" in bc.lower() for bc in reconciled.latest_decision.blocking_conditions)


# ===========================================================================
# 8. Recovery after telemetry becomes available again
# ===========================================================================
def test_08_recovery_after_telemetry_restoration(coordinator, lifecycle_repo, mock_obs_service, mock_remediation_service):
    """
    After telemetry provider recovers, re-running reconciliation successfully
    resolves the postcondition and advances to OUTCOME_VERIFICATION.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-restored-1"
    host_id = "node-restored-1"

    hsa = make_host_action(action_type=ActionType.HOST_SERVICE_START, host_id=host_id, tenant_id=tenant_id, service_name="nginx")
    action = RemediationPlanAction(action_id="act-restored", action=hsa, status=PlanActionStatus.UNCERTAIN)
    plan = RemediationPlan(
        plan_id="plan-restored",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[action],
    )
    mock_remediation_service.register_plan(plan)

    # Telemetry is restored with fresh active observation
    mock_obs_service.probe_host.return_value = make_host_observation(
        host_id=host_id,
        tenant_id=tenant_id,
        services={"nginx": ServiceObservation(service_name="nginx", state=ObservedServiceState.ACTIVE)},
    )

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id=host_id,
        plan_id=plan.plan_id,
        state=IncidentLifecycleState.UNKNOWN_OUTCOME,
    )
    lifecycle_repo.save(record)

    reconciled = _run(coordinator.reconcile_incident_execution(tenant_id=tenant_id, incident_id=incident_id))

    assert action.status == PlanActionStatus.COMPLETED
    assert reconciled.state == IncidentLifecycleState.OUTCOME_VERIFICATION


# ===========================================================================
# 9. Reversibility and compensation-contract enforcement
# ===========================================================================
def test_09_reversibility_and_compensation_contract_enforcement():
    """
    An action is marked reversible only when the contract defines a valid
    compensation operation. Non-reversible actions fail closed.
    """
    tenant_id = "tenant-prod"
    hsa_restart = make_host_action(action_type=ActionType.HOST_SERVICE_RESTART)
    hsa_start = make_host_action(action_type=ActionType.HOST_SERVICE_START)

    # Case A: No compensating action -> is_reversible must be False even if explicitly passed True
    act1 = RemediationPlanAction(
        action_id="act-no-comp",
        action=hsa_start,
        compensating_action=None,
        is_reversible=True,  # Attempting to declare reversible without compensation
    )
    assert act1.is_reversible is False

    # Case B: HOST_SERVICE_RESTART cannot receive fabricated compensation
    dummy_rollback = HostRollbackAction(
        action_id="comp-dummy",
        task_id="task-1",
        tenant_id=tenant_id,
        host_id="node-1",
        service_name="nginx",
        original_action_id="act-orig",
        original_action_type=ActionType.HOST_SERVICE_START,
        prior_state=ServiceTargetState.ACTIVE,
        target_state=ServiceTargetState.INACTIVE,
        idempotency_key="idemp-dummy",
    )
    act2 = RemediationPlanAction(
        action_id="act-restart",
        action=hsa_restart,
        compensating_action=dummy_rollback,
        is_reversible=True,
    )
    assert act2.is_reversible is False
    assert act2.compensating_action is None  # Fabricated rollback stripped

    # Case C: Valid compensation for HOST_SERVICE_START -> is_reversible is True
    act3 = RemediationPlanAction(
        action_id="act-start-valid",
        action=hsa_start,
        compensating_action=dummy_rollback,
    )
    assert act3.is_reversible is True


# ===========================================================================
# 10. Partial failure involving a non-reversible action
# ===========================================================================
def test_10_partial_failure_non_reversible_action_requires_recovery():
    """
    When a multi-action plan experiences failure, non-reversible actions
    are not assigned fabricated rollbacks; recovery_required is marked True.
    """
    tenant_id = "tenant-prod"
    plan_id = "plan-partial-nonrev"

    action1 = RemediationPlanAction(
        action_id="act-restart",
        action=make_host_action(action_type=ActionType.HOST_SERVICE_RESTART, host_id="node-1"),
        compensating_action=None,
    )
    assert action1.is_reversible is False

    comp2 = HostRollbackAction(
        action_id="comp-stop",
        task_id=plan_id,
        tenant_id=tenant_id,
        host_id="node-2",
        service_name="worker",
        original_action_id="act-stop",
        original_action_type=ActionType.HOST_SERVICE_STOP,
        prior_state=ServiceTargetState.INACTIVE,
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="idemp-comp2",
    )
    action2 = RemediationPlanAction(
        action_id="act-stop",
        action=make_host_action(action_type=ActionType.HOST_SERVICE_STOP, host_id="node-2", service_name="worker"),
        compensating_action=comp2,
    )
    assert action2.is_reversible is True

    plan = RemediationPlan(
        plan_id=plan_id,
        tenant_id=tenant_id,
        actions=[action1, action2],
    )

    mock_exec = MagicMock()
    # Action 1 completes, Action 2 fails
    mock_exec.execute.side_effect = [
        ExecutionResult(task_id="t1", action_id="act-restart", status=ExecutionStatus.SUCCEEDED, message="Success"),
        ExecutionResult(task_id="t1", action_id="act-stop", status=ExecutionStatus.FAILED, message="Failed"),
    ]

    orch = M1OrchestrationService(
        planner=MagicMock(),
        risk_engine=MagicMock(),
        policy_engine=MagicMock(),
        simulation_service=MagicMock(),
        task_state_machine=None,
        execution_controller=mock_exec,
        approval_service=None,
    )

    res = orch.execute_remediation_plan(plan)

    # Plan requires recovery because action 1 was non-reversible and could not be rolled back
    assert res.status == RemediationPlanStatus.RECOVERY_REQUIRED
    assert action1.status == PlanActionStatus.COMPLETED  # Non-reversible action remained completed


# ===========================================================================
# 11. Repeated reconciliation and execution requests
# ===========================================================================
def test_11_repeated_reconciliation_and_execution_idempotency(coordinator, lifecycle_repo, mock_remediation_service):
    """
    Completed actions remain completed across retries; compensated actions
    are not re-compensated.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-rep-1"
    host_id = "node-rep-1"

    act1 = RemediationPlanAction(
        action_id="act-comp",
        action=make_host_action(host_id=host_id, tenant_id=tenant_id),
        status=PlanActionStatus.COMPLETED,
    )
    act2 = RemediationPlanAction(
        action_id="act-comp-2",
        action=make_host_action(host_id=host_id, tenant_id=tenant_id),
        status=PlanActionStatus.COMPENSATED,
    )
    plan = RemediationPlan(
        plan_id="plan-rep-1",
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=RemediationPlanStatus.COMPLETED,
        actions=[act1, act2],
    )
    mock_remediation_service.register_plan(plan)

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id=host_id,
        plan_id=plan.plan_id,
        state=IncidentLifecycleState.CLOSURE_ELIGIBLE,
    )
    lifecycle_repo.save(record)

    # Reconciling an already completed plan preserves statuses
    reconciled = _run(coordinator.reconcile_incident_execution(tenant_id=tenant_id, incident_id=incident_id))

    assert act1.status == PlanActionStatus.COMPLETED
    assert act2.status == PlanActionStatus.COMPENSATED
    assert reconciled.state in [IncidentLifecycleState.OUTCOME_VERIFICATION, IncidentLifecycleState.CLOSURE_ELIGIBLE]


# ===========================================================================
# 12. Concurrent worker execution attempts
# ===========================================================================
def test_12_concurrent_worker_execution_attempts():
    """
    Concurrent dispatch of a plan actively in EXECUTING raises
    ConcurrentExecutionConflictError.
    """
    tenant_id = "tenant-prod"
    plan = RemediationPlan(
        plan_id="plan-concur",
        tenant_id=tenant_id,
        status=RemediationPlanStatus.EXECUTING,
        actions=[
            RemediationPlanAction(
                action_id="act-c1",
                action=make_host_action(),
            )
        ],
    )
    rem_svc = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=MagicMock(),
    )

    with pytest.raises(ConcurrentExecutionConflictError) as exc_info:
        rem_svc.execute_multi_action_remediation(plan)

    assert "actively executing" in str(exc_info.value)


# ===========================================================================
# 13. Approval and signature enforcement during resumed execution
# ===========================================================================
def test_13_approval_signature_enforcement_on_resumed_execution():
    """
    Resumed execution enforces material content signatures; tampering
    invalidates approval and blocks execution.
    """
    tenant_id = "tenant-prod"
    hsa = make_host_action(tenant_id=tenant_id, service_name="nginx")
    act = RemediationPlanAction(
        action_id="act-appr",
        action=hsa,
        requires_approval=True,
        approval_status="APPROVED",
    )
    act.approval_signature = act.calculate_signature()

    plan = RemediationPlan(
        plan_id="plan-tamper",
        tenant_id=tenant_id,
        status=RemediationPlanStatus.APPROVED,
        actions=[act],
    )
    rem_svc = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=MagicMock(),
    )

    # Tamper with material attribute
    act.action.service_name = "tampered-service"

    res = rem_svc.execute_multi_action_remediation(plan)

    assert res.status == RemediationPlanStatus.AWAITING_APPROVAL
    assert act.approval_status == "INVALIDATED"
    assert "re-approval required" in res.message.lower() or "signature mismatch" in res.message.lower()


# ===========================================================================
# 14. Regression of the existing M10.8.1 and M10.9 lifecycle and recovery behavior
# ===========================================================================
def test_14_lifecycle_closure_guards_and_recovery_regression(coordinator, lifecycle_repo, mock_recovery_repo):
    """
    Closure remains strictly blocked on active recovery observations
    or unresolved failed actions.
    """
    tenant_id = "tenant-prod"
    incident_id = "inc-regr-1"

    # Set active recovery observation
    now = datetime.now(timezone.utc)
    mock_recovery_repo._observations[incident_id] = RecoveryObservation(
        observation_id="rec-obs-1",
        tenant_id=tenant_id,
        incident_id=incident_id,
        proposal_id="prop-1",
        task_id="task-1",
        status=RecoveryStatus.RECOVERING,
        started_at=now,
        deadline=now + timedelta(seconds=300),
        recurrence_fingerprint="fingerprint-1",
    )

    record = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id="node-101",
        state=IncidentLifecycleState.CLOSURE_ELIGIBLE,
    )
    lifecycle_repo.save(record)

    with pytest.raises(IncidentClosureIneligibleError) as exc_info:
        _run(coordinator.close_incident(
            tenant_id=tenant_id,
            incident_id=incident_id,
            actor="operator-1",
        ))

    assert "recovery observation exists" in str(exc_info.value)
