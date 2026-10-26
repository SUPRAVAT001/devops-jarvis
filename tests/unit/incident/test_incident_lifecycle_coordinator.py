"""
DevOps Jarvis — M10.8: End-to-End Incident Lifecycle and Governed SRE Decisioning
Comprehensive Unit Test Suite.

Scenarios Covered:
1. Valid initial transition to DETECTED.
2. Valid progression through full lifecycle happy path.
3. Invalid transition rejection (InvalidIncidentLifecycleTransitionError).
4. Deterministic next-action decision across all 20 lifecycle states.
5. Deterministic action COLLECT_FRESH_OBSERVATIONS when telemetry is older than 300s or STALE.
6. Fresh telemetry satisfaction enabling progression to REFRESH_CORRELATION.
7. Hypothesis without remediation support requiring GENERATE_INVESTIGATION_PLAN.
8. Fully supported hypothesis triggering GENERATE_REMEDIATION_PLAN.
9. Remediation plan without evaluated risk requiring ASSESS_PLAN_RISK.
10. Remediation plan with evaluated risk requiring RUN_SIMULATION.
11. Mutating plan requiring human approval transitioning to APPROVAL_REQUIRED.
12. Read-only or pre-approved plan bypassing human approval straight to APPROVED.
13. Human approval transitioning from APPROVAL_REQUIRED to APPROVED.
14. Material plan modification invalidating approval and reverting to APPROVAL_REQUIRED.
15. Plan execution with verified postcondition success transitioning to VERIFIED_SUCCESS and CLOSURE_ELIGIBLE.
16. Plan execution with verified postcondition failure transitioning to VERIFIED_FAILURE.
17. Inconclusive or stale post-execution observation transitioning to UNKNOWN_OUTCOME.
18. Unknown outcome blocking incident closure with IncidentClosureIneligibleError.
19. Compensation requirement triggering RECOVERY_REQUIRED.
20. Recovery-required state blocking incident closure with IncidentClosureIneligibleError.
21. Verified postconditions and zero pending requirements enabling incident closure.
22. Organizational memory learning record finalization upon closure via PostIncidentLearningService.
23. Tenant isolation enforcement across all lifecycle queries and step transitions.
24. Role-based workflow permissions blocking unauthorized actors with UnauthorizedWorkflowActionError.
25. Optimistic concurrency conflict detection (IncidentLifecycleConcurrencyError).
26. Idempotent trigger handling (duplicate start returns existing record).
27. Interrupted workflow recovery safely resuming from persisted state.
28. Safety gates disabled by default (allow_live_host_actuation = False, allow_live_canary_actuation = False).
29. Safety gate invariant: live execution strictly rejected when disabled.
30. Audit lineage export captures full lifecycle provenance from detection to closure.
"""

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock
import pytest

from jarvis.domain.actions import (
    ActionType,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentAnalysisStatus,
    HostIncidentHypothesis,
    HostIncidentHypothesisStatus,
)
from jarvis.domain.host_observation import (
    HostObservation,
    HostReachability,
    ObservationStatus,
)
from jarvis.domain.incident_lifecycle import (
    IncidentClosureIneligibleError,
    IncidentDecision,
    IncidentLifecycleRecord,
    IncidentLifecycleState,
    InvalidIncidentLifecycleTransitionError,
    NextActionType,
)
from jarvis.domain.remediation_plan import (
    OutcomeVerificationStatus,
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanStatus,
)
from jarvis.incident.coordinator import (
    IncidentLifecycleCoordinator,
    UnauthorizedWorkflowActionError,
)
from jarvis.incident.decision_engine import DeterministicSREDecisionEngine
from jarvis.incident.repository import (
    IncidentLifecycleConcurrencyError,
    InMemoryIncidentLifecycleRepository,
)


def _run(coro):
    """Synchronous runner for coroutines in standard test runners."""
    return asyncio.run(coro)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def repo():
    return InMemoryIncidentLifecycleRepository()


@pytest.fixture
def decision_engine():
    return DeterministicSREDecisionEngine(freshness_window_seconds=300)


@pytest.fixture
def fresh_observation():
    return HostObservation(
        observation_id="obs-fresh-1",
        host_id="host-prod-01",
        hostname="host-prod-01.internal",
        tenant_id="tenant-alpha",
        environment="production",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.HEALTHY,
        collected_at=datetime.now(timezone.utc),
    )


@pytest.fixture
def mock_obs_service(fresh_observation):
    obs_svc = MagicMock()
    obs_repo = MagicMock()
    obs_repo.get_latest = MagicMock(return_value=None)
    obs_svc._repository = obs_repo

    def probe_side_effect(*args, **kwargs):
        obs_repo.get_latest.return_value = fresh_observation
        return fresh_observation

    obs_svc.probe_host = AsyncMock(side_effect=probe_side_effect)
    return obs_svc


@pytest.fixture
def mock_analysis_service():
    analysis_svc = MagicMock()
    analysis = HostIncidentAnalysis(
        analysis_id="hia-1",
        host_id="host-prod-01",
        hostname="host-prod-01.internal",
        tenant_id="tenant-alpha",
        environment="production",
        incident_id="inc-100",
        summary="Service failure analysis for host-prod-01",
        status=HostIncidentAnalysisStatus.HYPOTHESIS_FORMULATED,
        hypotheses=[
            HostIncidentHypothesis(
                hypothesis_id="hyp-1",
                category="host_process",
                title="Service failure",
                explanation="nginx service is stopped",
                confidence=0.92,
                status=HostIncidentHypothesisStatus.SUPPORTED,
                recommended_action_type="host_service_restart",
                affected_resources=["nginx"],
            )
        ],
    )
    analysis_svc.get_analysis = AsyncMock(return_value=analysis)
    analysis_svc.get_latest_analysis_for_host = AsyncMock(return_value=analysis)
    analysis_svc.correlate_and_analyze = AsyncMock(return_value=analysis)
    analysis_svc.correlate_host_incident = AsyncMock(return_value=analysis)
    return analysis_svc


@pytest.fixture
def mock_remediation_service():
    rem_svc = MagicMock()

    hsa = HostServiceAction(
        action_id="act-1",
        action_type=ActionType.HOST_SERVICE_RESTART,
        tenant_id="tenant-alpha",
        task_id="task-1",
        idempotency_key="idemp-1",
        host_id="host-prod-01",
        service_name="nginx",
        target_state=ServiceTargetState.ACTIVE,
    )
    action = RemediationPlanAction(
        action_id="act-1",
        action=hsa,
        requires_approval=True,
        expected_postconditions=["service_active:nginx"],
        description="Restart nginx",
    )
    plan = RemediationPlan(
        plan_id="plan-1",
        incident_id="inc-100",
        hypothesis_id="hyp-1",
        tenant_id="tenant-alpha",
        environment="production",
        target_host_id="host-prod-01",
        actions=[action],
        status=RemediationPlanStatus.PROPOSED,
        risk_score=None,
    )

    rem_svc.get_plan = MagicMock(return_value=plan)
    rem_svc.create_plan_from_hypothesis = MagicMock(return_value=plan)
    rem_svc.create_plan_from_incident_analysis = MagicMock(return_value=plan)
    rem_svc.assess_plan_risk = MagicMock(return_value=plan)
    rem_svc.simulate_plan = MagicMock(return_value=plan)
    rem_svc.execute_plan = MagicMock(return_value=plan)
    rem_svc.execute_multi_action_remediation = MagicMock(
        return_value=MagicMock(status=RemediationPlanStatus.COMPLETED, message="Execution successful")
    )
    rem_svc.verify_plan_outcome = MagicMock(return_value=plan)
    rem_svc.verify_plan_outcome_sync = MagicMock(return_value=plan)
    return rem_svc


@pytest.fixture
def mock_learning_service():
    learning_svc = MagicMock()
    learning_svc.finalize_learning_record = MagicMock()
    return learning_svc


@pytest.fixture
def coordinator(
    repo,
    mock_obs_service,
    mock_analysis_service,
    mock_remediation_service,
    mock_learning_service,
    decision_engine,
):
    return IncidentLifecycleCoordinator(
        lifecycle_repository=repo,
        observation_service=mock_obs_service,
        analysis_service=mock_analysis_service,
        remediation_service=mock_remediation_service,
        learning_service=mock_learning_service,
        decision_engine=decision_engine,
    )


# ---------------------------------------------------------------------------
# Test Scenarios 1 - 30
# ---------------------------------------------------------------------------

def test_01_valid_initial_transition_to_detected(coordinator, repo):
    """Scenario 1: Starting a new lifecycle initializes state to DETECTED with decision."""
    rec = _run(coordinator.start_or_resume_lifecycle(
        tenant_id="tenant-alpha",
        incident_id="inc-01",
        host_id="host-prod-01",
        environment="production",
    ))
    assert rec.state == IncidentLifecycleState.DETECTED
    assert rec.version == 1
    assert rec.latest_decision is not None
    assert rec.latest_decision.current_state == IncidentLifecycleState.DETECTED
    assert len(rec.transition_history) == 1
    assert rec.transition_history[0].to_state == IncidentLifecycleState.DETECTED

    persisted = repo.get(tenant_id="tenant-alpha", incident_id="inc-01")
    assert persisted is not None
    assert persisted.state == IncidentLifecycleState.DETECTED


def test_02_valid_progression_full_happy_path(
    coordinator, mock_remediation_service, repo
):
    """Scenario 2: Valid progression through all phases to verified closure."""
    rec = _run(coordinator.start_or_resume_lifecycle(
        tenant_id="tenant-alpha",
        incident_id="inc-02",
        host_id="host-prod-01",
    ))
    assert rec.state == IncidentLifecycleState.DETECTED

    # Step 1: Evidence collection
    rec = _run(coordinator.step_lifecycle(
        tenant_id="tenant-alpha", incident_id="inc-02"
    ))
    assert rec.state == IncidentLifecycleState.EVIDENCE_AVAILABLE

    # Step 2: Diagnosis & correlation
    rec = _run(coordinator.step_lifecycle(
        tenant_id="tenant-alpha", incident_id="inc-02"
    ))
    assert rec.state == IncidentLifecycleState.HYPOTHESES_FORMULATED
    assert rec.analysis_id == "hia-1"

    # Step 3: Remediation planning
    rec = _run(coordinator.step_lifecycle(
        tenant_id="tenant-alpha", incident_id="inc-02"
    ))
    assert rec.state == IncidentLifecycleState.REMEDIATION_PLANNING
    assert rec.plan_id == "plan-1"

    # Step 4: Risk assessment
    rec = _run(coordinator.step_lifecycle(
        tenant_id="tenant-alpha", incident_id="inc-02"
    ))
    # Plan has risk assessed
    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.metadata["risk_score"] = 0.25
    plan.metadata["risk_level"] = "low"

    # Step 5: Simulation
    rec = _run(coordinator.step_lifecycle(
        tenant_id="tenant-alpha", incident_id="inc-02"
    ))
    assert rec.state == IncidentLifecycleState.APPROVAL_REQUIRED

    # Step 6: Human Approval
    rec = coordinator.approve_plan_action(
        tenant_id="tenant-alpha",
        incident_id="inc-02",
        action_id="act-1",
        actor="lead-sre",
        caller_role="admin",
    )
    assert rec.state == IncidentLifecycleState.APPROVED

    # Step 7: Governed Execution
    plan.status = RemediationPlanStatus.COMPLETED
    mock_remediation_service.execute_multi_action_remediation = MagicMock(
        return_value=MagicMock(status=RemediationPlanStatus.COMPLETED, message="Execution successful")
    )
    rec = _run(coordinator.step_lifecycle(
        tenant_id="tenant-alpha", incident_id="inc-02"
    ))
    assert rec.state == IncidentLifecycleState.OUTCOME_VERIFICATION

    # Step 8: Verification
    plan.verification_status = OutcomeVerificationStatus.VERIFIED_SUCCESS.value
    rec = _run(coordinator.step_lifecycle(
        tenant_id="tenant-alpha", incident_id="inc-02"
    ))
    assert rec.state == IncidentLifecycleState.CLOSURE_ELIGIBLE

    # Step 9: Incident Closure
    rec = _run(coordinator.close_incident(
        tenant_id="tenant-alpha",
        incident_id="inc-02",
        actor="lead-sre",
        reason="Nginx recovered and verified.",
    ))
    assert rec.state == IncidentLifecycleState.CLOSED
    assert rec.closure_summary is not None
    assert rec.closure_summary.closed_by == "lead-sre"


def test_03_invalid_transition_rejection():
    """Scenario 3: Invalid transition raises InvalidIncidentLifecycleTransitionError."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-03",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.DETECTED,
    )
    # Cannot jump directly from DETECTED to EXECUTING or CLOSED
    assert not rec.can_transition_to(IncidentLifecycleState.EXECUTING)
    assert not rec.can_transition_to(IncidentLifecycleState.CLOSED)

    with pytest.raises(InvalidIncidentLifecycleTransitionError) as exc_info:
        rec.transition_to(IncidentLifecycleState.CLOSED, actor="sre", reason="premature")
    assert "Invalid incident lifecycle transition" in str(exc_info.value)


def test_04_deterministic_decision_engine_all_20_states(decision_engine):
    """Scenario 4: Deterministic SRE decision engine produces valid action for all 20 states."""
    for state in IncidentLifecycleState:
        rec = IncidentLifecycleRecord(
            incident_id=f"inc-test-{state.value}",
            tenant_id="tenant-alpha",
            state=state,
            host_id="host-1",
        )
        dec = decision_engine.evaluate_decision(rec)
        assert isinstance(dec, IncidentDecision)
        assert dec.current_state == state
        assert isinstance(dec.selected_action, NextActionType)
        assert dec.reason


def test_05_stale_observation_triggers_collect_fresh(decision_engine):
    """Scenario 5: Telemetry older than 300s or STALE triggers COLLECT_FRESH_OBSERVATIONS."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-05",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.DETECTED,
        host_id="host-1",
    )
    # Stale observation (301 seconds old)
    old_time = datetime.now(timezone.utc) - timedelta(seconds=301)
    stale_obs = HostObservation(
        observation_id="obs-stale",
        host_id="host-1",
        hostname="host-1.internal",
        tenant_id="tenant-alpha",
        environment="production",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.HEALTHY,
        collected_at=old_time,
    )
    dec = decision_engine.evaluate_decision(rec, observation=stale_obs)
    assert dec.selected_action == NextActionType.COLLECT_FRESH_OBSERVATIONS


def test_06_fresh_telemetry_enables_diagnosis(decision_engine):
    """Scenario 6: Fresh observation enables progression to REFRESH_CORRELATION."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-06",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.EVIDENCE_AVAILABLE,
        host_id="host-1",
    )
    fresh_obs = HostObservation(
        observation_id="obs-fresh",
        host_id="host-1",
        hostname="host-1.internal",
        tenant_id="tenant-alpha",
        environment="production",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.DEGRADED,
        collected_at=datetime.now(timezone.utc),
    )
    dec = decision_engine.evaluate_decision(rec, observation=fresh_obs)
    assert dec.selected_action == NextActionType.REFRESH_CORRELATION


def test_07_unverified_hypothesis_requires_investigation(decision_engine):
    """Scenario 7: Hypothesis without supported status requires GENERATE_INVESTIGATION_PLAN."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-07",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.HYPOTHESES_FORMULATED,
        host_id="host-1",
    )
    analysis = HostIncidentAnalysis(
        analysis_id="hia-unverified",
        host_id="host-1",
        hostname="host-1.internal",
        tenant_id="tenant-alpha",
        environment="production",
        incident_id="inc-07",
        summary="Unverified packet loss hypothesis",
        status=HostIncidentAnalysisStatus.HYPOTHESIS_FORMULATED,
        hypotheses=[
            HostIncidentHypothesis(
                hypothesis_id="hyp-unv",
                category="network",
                title="Packet loss",
                explanation="Intermittent upstream packet loss",
                confidence=0.45,
                status=HostIncidentHypothesisStatus.UNVERIFIED,
                recommended_action_type="network_probe",
            )
        ],
    )
    dec = decision_engine.evaluate_decision(rec, analysis=analysis)
    assert dec.selected_action == NextActionType.GENERATE_INVESTIGATION_PLAN


def test_08_supported_hypothesis_triggers_remediation_planning(decision_engine):
    """Scenario 8: Fully supported hypothesis triggers GENERATE_REMEDIATION_PLAN."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-08",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.HYPOTHESES_FORMULATED,
        host_id="host-1",
    )
    analysis = HostIncidentAnalysis(
        analysis_id="hia-supp",
        host_id="host-1",
        hostname="host-1.internal",
        tenant_id="tenant-alpha",
        environment="production",
        incident_id="inc-08",
        summary="Supported service death hypothesis",
        status=HostIncidentAnalysisStatus.HYPOTHESIS_FORMULATED,
        hypotheses=[
            HostIncidentHypothesis(
                hypothesis_id="hyp-supp",
                category="host_process",
                title="Service dead",
                explanation="daemon crashed",
                confidence=0.95,
                status=HostIncidentHypothesisStatus.SUPPORTED,
                recommended_action_type="host_service_restart",
            )
        ],
    )
    dec = decision_engine.evaluate_decision(rec, analysis=analysis)
    assert dec.selected_action == NextActionType.GENERATE_REMEDIATION_PLAN


def test_09_plan_without_risk_requires_risk_assessment(decision_engine):
    """Scenario 9: Remediation plan with risk_score=None requires ASSESS_PLAN_RISK."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-09",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.REMEDIATION_PLANNING,
        plan_id="plan-09",
    )
    plan = RemediationPlan(
        plan_id="plan-09",
        incident_id="inc-09",
        tenant_id="tenant-alpha",
        environment="production",
        target_host_id="host-1",
        actions=[],
        risk_score=None,
    )
    dec = decision_engine.evaluate_decision(rec, plan=plan)
    assert dec.selected_action == NextActionType.ASSESS_PLAN_RISK


def test_10_plan_with_risk_requires_simulation(decision_engine):
    """Scenario 10: Remediation plan with evaluated risk requires RUN_SIMULATION."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-10",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.RISK_ASSESSMENT,
        plan_id="plan-10",
    )
    plan = RemediationPlan(
        plan_id="plan-10",
        incident_id="inc-10",
        tenant_id="tenant-alpha",
        environment="production",
        target_host_id="host-1",
        actions=[],
        risk_score=0.3,
        risk_level="low",
        simulation_status="pending",
    )
    dec = decision_engine.evaluate_decision(rec, plan=plan)
    assert dec.selected_action == NextActionType.RUN_SIMULATION


def test_11_mutating_plan_requires_approval(coordinator, mock_remediation_service):
    """Scenario 11: Plan with requires_approval=True transitions to APPROVAL_REQUIRED."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-11",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.RISK_ASSESSMENT,
        plan_id="plan-1",
        host_id="host-1",
    )

    # Plan with mutating unapproved action
    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.actions[0].requires_approval = True
    plan.actions[0].approval_status = "PENDING"
    coordinator.repository.save(rec)

    # Step simulation -> detects unapproved action -> transitions to APPROVAL_REQUIRED
    rec = _run(coordinator.step_lifecycle(tenant_id="tenant-alpha", incident_id="inc-11"))
    assert rec.state == IncidentLifecycleState.APPROVAL_REQUIRED


def test_12_readonly_plan_bypasses_approval(coordinator, mock_remediation_service):
    """Scenario 12: Read-only or pre-approved plan advances straight to APPROVED."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-12",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.RISK_ASSESSMENT,
        plan_id="plan-1",
        host_id="host-1",
    )

    # Plan with no actions requiring approval
    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.actions[0].requires_approval = False
    plan.actions[0].approval_status = "NOT_REQUIRED"
    coordinator.repository.save(rec)

    rec = _run(coordinator.step_lifecycle(tenant_id="tenant-alpha", incident_id="inc-12"))
    assert rec.state == IncidentLifecycleState.APPROVED


def test_13_human_approval_transitions_to_approved(coordinator, mock_remediation_service):
    """Scenario 13: Human approval transitions from APPROVAL_REQUIRED to APPROVED."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-13",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.APPROVAL_REQUIRED,
        plan_id="plan-1",
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.actions[0].requires_approval = True
    plan.actions[0].approval_status = "PENDING"

    updated = coordinator.approve_plan_action(
        tenant_id="tenant-alpha",
        incident_id="inc-13",
        action_id="act-1",
        actor="senior-sre",
        caller_role="admin",
    )
    assert updated.state == IncidentLifecycleState.APPROVED
    assert plan.actions[0].approval_status == "APPROVED"


def test_14_material_plan_change_invalidates_approval(coordinator, mock_remediation_service):
    """Scenario 14: Material plan tampering resets approval and transitions back to APPROVAL_REQUIRED."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-14",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.APPROVED,
        plan_id="plan-1",
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.actions[0].requires_approval = True
    plan.actions[0].approval_status = "APPROVED"
    plan.actions[0].approved_by = "admin"
    plan.actions[0].approval_signature = plan.actions[0].calculate_signature()
    plan.material_content_signature = plan.calculate_content_signature()

    # Tamper with action service_name
    plan.actions[0].action.service_name = "tampered_service"

    # Stepping execution should detect tampering, invalidate approval, and return to APPROVAL_REQUIRED
    res = _run(coordinator.step_lifecycle(tenant_id="tenant-alpha", incident_id="inc-14"))
    assert res.state == IncidentLifecycleState.APPROVAL_REQUIRED
    assert plan.actions[0].approval_status == "INVALIDATED"


def test_15_plan_execution_verified_success(coordinator, mock_remediation_service):
    """Scenario 15: Execution with verified postconditions transitions to VERIFIED_SUCCESS and CLOSURE_ELIGIBLE."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-15",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.EXECUTING,
        plan_id="plan-1",
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.status = RemediationPlanStatus.COMPLETED
    plan.verification_status = OutcomeVerificationStatus.VERIFIED_SUCCESS.value

    updated = _run(coordinator.step_lifecycle(tenant_id="tenant-alpha", incident_id="inc-15"))
    assert updated.state == IncidentLifecycleState.CLOSURE_ELIGIBLE


def test_16_plan_execution_verified_failure(coordinator, mock_remediation_service):
    """Scenario 16: Execution failure or violated postconditions transition to VERIFIED_FAILURE."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-16",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.OUTCOME_VERIFICATION,
        plan_id="plan-1",
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.verification_status = OutcomeVerificationStatus.VERIFIED_FAILURE.value

    updated = _run(coordinator.step_lifecycle(tenant_id="tenant-alpha", incident_id="inc-16"))
    assert updated.state == IncidentLifecycleState.VERIFIED_FAILURE


def test_17_inconclusive_or_stale_verification_outcome(coordinator, mock_remediation_service):
    """Scenario 17: Inconclusive/stale outcome transitions to UNKNOWN_OUTCOME."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-17",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.OUTCOME_VERIFICATION,
        plan_id="plan-1",
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.verification_status = OutcomeVerificationStatus.UNKNOWN_OUTCOME.value

    updated = _run(coordinator.step_lifecycle(tenant_id="tenant-alpha", incident_id="inc-17"))
    assert updated.state == IncidentLifecycleState.UNKNOWN_OUTCOME


def test_18_unknown_outcome_blocks_closure(coordinator):
    """Scenario 18: UNKNOWN_OUTCOME strictly blocks closure with IncidentClosureIneligibleError."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-18",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.UNKNOWN_OUTCOME,
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    with pytest.raises(IncidentClosureIneligibleError) as exc_info:
        _run(coordinator.close_incident(
            tenant_id="tenant-alpha", incident_id="inc-18", actor="sre"
        ))
    assert "cannot be closed" in str(exc_info.value)


def test_19_compensation_required_outcome(coordinator, mock_remediation_service):
    """Scenario 19: Plan execution triggering compensation transitions to RECOVERY_REQUIRED."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-19",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.EXECUTING,
        plan_id="plan-1",
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.status = RemediationPlanStatus.RECOVERY_REQUIRED

    updated = _run(coordinator.step_lifecycle(tenant_id="tenant-alpha", incident_id="inc-19"))
    assert updated.state == IncidentLifecycleState.RECOVERY_REQUIRED


def test_20_recovery_required_blocks_closure(coordinator):
    """Scenario 20: RECOVERY_REQUIRED strictly blocks closure with IncidentClosureIneligibleError."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-20",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.RECOVERY_REQUIRED,
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    with pytest.raises(IncidentClosureIneligibleError):
        _run(coordinator.close_incident(
            tenant_id="tenant-alpha", incident_id="inc-20", actor="sre"
        ))


def test_21_verified_postconditions_enable_closure(coordinator, mock_remediation_service):
    """Scenario 21: Verified postconditions satisfy invariants and close the incident."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-21",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.CLOSURE_ELIGIBLE,
        plan_id="plan-1",
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.verification_status = OutcomeVerificationStatus.VERIFIED_SUCCESS.value

    closed = _run(coordinator.close_incident(
        tenant_id="tenant-alpha",
        incident_id="inc-21",
        actor="oncall-sre",
        reason="Resolved and postconditions verified.",
        lessons_learned=["Monitor memory limits"],
    ))
    assert closed.state == IncidentLifecycleState.CLOSED
    assert closed.closure_summary is not None
    assert "service_active:nginx" in closed.closure_summary.verified_postconditions


def test_22_organizational_memory_finalization_upon_closure(
    coordinator, mock_learning_service, mock_remediation_service
):
    """Scenario 22: Closing incident calls PostIncidentLearningService.finalize_learning_record."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-22",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.CLOSURE_ELIGIBLE,
        plan_id="plan-1",
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.verification_status = OutcomeVerificationStatus.VERIFIED_SUCCESS.value

    _run(coordinator.close_incident(
        tenant_id="tenant-alpha",
        incident_id="inc-22",
        actor="oncall-sre",
        reason="Success",
        lessons_learned=["Config check"],
    ))
    mock_learning_service.finalize_learning_record.assert_called_once()
    kwargs = mock_learning_service.finalize_learning_record.call_args[1]
    assert kwargs["incident"].tenant_id == "tenant-alpha"
    assert kwargs["incident"].incident_id == "inc-22"
    assert kwargs["lessons_learned"] == ["Config check"]


def test_23_tenant_isolation_enforcement(coordinator):
    """Scenario 23: Tenant boundaries strictly enforced across get, step, approve, and close."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-23",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.DETECTED,
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    # Cross-tenant get returns None
    assert coordinator.get_lifecycle(tenant_id="tenant-beta", incident_id="inc-23") is None

    # Cross-tenant step raises KeyError
    with pytest.raises(KeyError):
        _run(coordinator.step_lifecycle(tenant_id="tenant-beta", incident_id="inc-23"))

    # Cross-tenant approve raises KeyError
    with pytest.raises(KeyError):
        coordinator.approve_plan_action(
            tenant_id="tenant-beta", incident_id="inc-23", action_id="act-1", actor="sre"
        )

    # Cross-tenant close raises KeyError
    with pytest.raises(KeyError):
        _run(coordinator.close_incident(tenant_id="tenant-beta", incident_id="inc-23", actor="sre"))


def test_24_role_based_workflow_permissions(coordinator):
    """Scenario 24: Viewer role is unauthorized for mutating workflow actions."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-24",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.DETECTED,
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    with pytest.raises(UnauthorizedWorkflowActionError):
        _run(coordinator.step_lifecycle(
            tenant_id="tenant-alpha",
            incident_id="inc-24",
            caller_role="viewer",
        ))

    with pytest.raises(UnauthorizedWorkflowActionError):
        coordinator.approve_plan_action(
            tenant_id="tenant-alpha",
            incident_id="inc-24",
            action_id="act-1",
            actor="viewer-user",
            caller_role="viewer",
        )

    with pytest.raises(UnauthorizedWorkflowActionError):
        _run(coordinator.close_incident(
            tenant_id="tenant-alpha",
            incident_id="inc-24",
            actor="viewer-user",
            caller_role="viewer",
        ))


def test_25_optimistic_concurrency_conflict(repo):
    """Scenario 25: Version mismatch raises IncidentLifecycleConcurrencyError."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-25",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.DETECTED,
        version=1,
    )
    repo.save(rec)

    # Another writer updates the record
    competing_update = repo.get(tenant_id="tenant-alpha", incident_id="inc-25")
    competing_update.transition_to(
        IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
        actor="worker-1",
        reason="probe",
    )
    repo.save(competing_update)
    assert competing_update.version == 2

    # Stale record save with expected_version=1 must fail
    with pytest.raises(IncidentLifecycleConcurrencyError) as exc_info:
        rec.state = IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS
        repo.save(rec, expected_version=1)
    assert "Concurrency conflict" in str(exc_info.value)


def test_26_idempotent_duplicate_trigger(coordinator):
    """Scenario 26: Duplicate start trigger returns existing record without duplicating work."""
    rec1 = _run(coordinator.start_or_resume_lifecycle(
        tenant_id="tenant-alpha",
        incident_id="inc-26",
        host_id="host-1",
    ))
    rec1.transition_to(
        IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED, actor="sre", reason="probe"
    )
    coordinator.repository.save(rec1)

    # Second start call resumes existing record safely
    rec2 = _run(coordinator.start_or_resume_lifecycle(
        tenant_id="tenant-alpha",
        incident_id="inc-26",
        host_id="host-1",
    ))
    assert rec2.incident_id == "inc-26"
    assert rec2.state == IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED


def test_27_interrupted_workflow_recovery(coordinator):
    """Scenario 27: Interrupted workflow resumes cleanly from persisted intermediate state."""
    rec = IncidentLifecycleRecord(
        incident_id="inc-27",
        tenant_id="tenant-alpha",
        state=IncidentLifecycleState.SIMULATION,
        plan_id="plan-1",
        host_id="host-1",
    )
    coordinator.repository.save(rec)

    # Resume from persistence
    resumed = _run(coordinator.start_or_resume_lifecycle(
        tenant_id="tenant-alpha",
        incident_id="inc-27",
        host_id="host-1",
    ))
    assert resumed.state == IncidentLifecycleState.SIMULATION
    assert resumed.latest_decision is not None
    assert resumed.latest_decision.selected_action in [
        NextActionType.AWAIT_APPROVAL,
        NextActionType.RUN_SIMULATION,
        NextActionType.EXECUTE_GOVERNED_PLAN,
    ]


def test_28_safety_gates_disabled_by_default():
    """Scenario 28: Live host and canary actuation safety gates remain strictly disabled by default."""
    import inspect
    from jarvis.execution.kubernetes_executor import KubernetesExecutor
    from jarvis.host.pre_dispatch import PreDispatchContractRequest
    import jarvis.execution.host_executor as he

    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False
    k8s_sig = inspect.signature(KubernetesExecutor.__init__)
    assert k8s_sig.parameters["allow_live_canary_actuation"].default is False
    assert he.allow_live_host_actuation is False


def test_29_safety_gate_actuation_rejection():
    """Scenario 29: Live host actuation attempt when safety gate is False is strictly rejected."""
    from jarvis.host.dispatcher import GovernedHostDispatcher
    from jarvis.host.pre_dispatch import PreDispatchContractRequest, PreDispatchVerificationResult
    from jarvis.domain.actions import HostServiceAction, ServiceTargetState
    from jarvis.domain.auth import AuthenticatedPrincipal

    validator_mock = MagicMock()
    ver_res = PreDispatchVerificationResult(
        verified=True,
        dispatch_permitted=False,
        actuation_gate_open=False,
        reasons=["Actuation safety gate 'allow_live_host_actuation' is False (default-deny); dispatch disabled."],
    )
    validator_mock.verify.return_value = ver_res

    transport_mock = MagicMock()
    transport_mock.is_simulated = False

    dispatcher = GovernedHostDispatcher(
        pre_dispatch_validator=validator_mock,
        transport_adapter=transport_mock,
    )
    action = HostServiceAction(
        action_id="act-gate-01",
        action_type=ActionType.HOST_SERVICE_RESTART,
        tenant_id="tenant-alpha",
        task_id="task-01",
        idempotency_key="idemp-01",
        host_id="host-prod-01",
        service_name="nginx",
        target_state=ServiceTargetState.ACTIVE,
    )
    principal = AuthenticatedPrincipal(user_id="sre-1", tenant_id="tenant-alpha", roles=["operator"])
    req = PreDispatchContractRequest(
        task_id="task-01",
        action=action,
        principal=principal,
        allow_live_host_actuation=False,
        allow_simulation=False,
    )
    res = dispatcher.dispatch(req, allow_simulation=False)
    assert res.dispatched is False
    assert "Dispatch prohibited" in res.error
    assert "allow_live_host_actuation" in res.error


def test_30_audit_lineage_traceability(coordinator, mock_remediation_service):
    """Scenario 30: Every state transition preserves audit provenance from detection to closure."""
    rec = _run(coordinator.start_or_resume_lifecycle(
        tenant_id="tenant-alpha",
        incident_id="inc-30",
        host_id="host-1",
    ))
    rec.transition_to(IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED, actor="sre", reason="probe")
    rec.transition_to(IncidentLifecycleState.EVIDENCE_AVAILABLE, actor="sre", reason="evidence")
    rec.transition_to(IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS, actor="sre", reason="diagnose")
    rec.transition_to(IncidentLifecycleState.HYPOTHESES_FORMULATED, actor="sre", reason="hypotheses")
    rec.transition_to(IncidentLifecycleState.REMEDIATION_PLANNING, actor="sre", reason="plan")
    rec.transition_to(IncidentLifecycleState.RISK_ASSESSMENT, actor="sre", reason="risk")
    rec.transition_to(IncidentLifecycleState.SIMULATION, actor="sre", reason="sim")
    rec.transition_to(IncidentLifecycleState.APPROVED, actor="sre", reason="approved")
    rec.transition_to(IncidentLifecycleState.EXECUTING, actor="sre", reason="exec")
    rec.transition_to(IncidentLifecycleState.OUTCOME_VERIFICATION, actor="sre", reason="verify")
    rec.transition_to(IncidentLifecycleState.VERIFIED_SUCCESS, actor="sre", reason="success")
    rec.transition_to(IncidentLifecycleState.CLOSURE_ELIGIBLE, actor="sre", reason="eligible")
    rec.plan_id = "plan-1"
    coordinator.repository.save(rec)

    plan = mock_remediation_service.get_plan("plan-1", tenant_id="tenant-alpha")
    plan.verification_status = OutcomeVerificationStatus.VERIFIED_SUCCESS.value

    closed = _run(coordinator.close_incident(
        tenant_id="tenant-alpha",
        incident_id="inc-30",
        actor="oncall-sre",
        reason="Resolved",
    ))
    assert closed.state == IncidentLifecycleState.CLOSED
    # Check that transition history captures complete provenance
    states_visited = [t.to_state for t in closed.transition_history]
    assert IncidentLifecycleState.DETECTED in states_visited
    assert IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED in states_visited
    assert IncidentLifecycleState.HYPOTHESES_FORMULATED in states_visited
    assert IncidentLifecycleState.VERIFIED_SUCCESS in states_visited
    assert IncidentLifecycleState.CLOSED in states_visited
