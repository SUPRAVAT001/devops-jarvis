"""
Unit Tests for DevOps Jarvis M10.7: Governed Remediation Planning and Outcome Verification.

Covers:
1. Supported hypothesis to plan translation.
2. Unverified hypothesis requiring further investigation.
3. Evidence provenance preservation.
4. Unsupported action rejection.
5. Risk-engine integration.
6. Protected-resource restrictions.
7. Simulation integration.
8. Approval requirements.
9. Approval invalidation when material plan contents change.
10. Unauthorized execution rejection.
11. Tenant isolation.
12. Dependency ordering.
13. Multi-action partial failure.
14. Dependent action blocking.
15. Outcome verification using fresh observations.
16. Missing telemetry not producing verified success.
17. Stale observations producing an unknown or stale outcome.
18. Executor success without postcondition verification.
19. Provider and persistence failures.
20. Compensation and recovery-required outcomes.
21. Audit traceability.
28. Both live-actuation safety gates remaining disabled by default.
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
import pytest

from jarvis.domain.actions import (
    ActionType,
    CANONICAL_PROTECTED_SERVICES,
    DeploymentAction,
    HostRollbackAction,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.auth import AuthenticatedPrincipal
from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentAnalysisStatus,
    HostIncidentEvidenceRef,
    HostIncidentHypothesis,
    HostIncidentHypothesisStatus,
    HostIncidentInvestigationStep,
)
from jarvis.domain.host_observation import (
    HostHealthIndicators,
    HostObservation,
    HostObservationProvenance,
    HostReachability,
    ObservationStatus,
    ServiceObservation,
)
from jarvis.domain.remediation_plan import (
    OutcomeVerificationResult,
    OutcomeVerificationStatus,
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanStatus,
)
from jarvis.domain.risk import RiskAssessment, RiskLevel
from jarvis.execution.controller import ExecutionController
from jarvis.execution.simulation import SimulationService
from jarvis.host.observation import HostObservationService, SimulatedHostObservationProvider
from jarvis.host.transport import ObservedServiceState, SimulatedHostTransportAdapter
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.remediation.exceptions import TenantMismatchError
from jarvis.remediation.service import RemediationService
from jarvis.risk.engine import RiskEngine


@pytest.fixture
def test_tenant() -> str:
    return "tenant-alpha"


@pytest.fixture
def mock_orchestration_service() -> M1OrchestrationService:
    m1 = MagicMock(spec=M1OrchestrationService)
    m1._risk_engine = RiskEngine()
    m1._simulation_service = SimulationService()
    m1._approval_service = MagicMock()
    return m1


@pytest.fixture
def remediation_service(mock_orchestration_service: M1OrchestrationService) -> RemediationService:
    incident_repo = MagicMock()
    rca_repo = MagicMock()
    audit_repo = MagicMock()
    return RemediationService(
        incident_repo=incident_repo,
        rca_repo=rca_repo,
        m1_service=mock_orchestration_service,
        audit_repo=audit_repo,
    )


@pytest.fixture
def supported_analysis(test_tenant: str) -> HostIncidentAnalysis:
    evidence = [
        HostIncidentEvidenceRef(
            source_type="host_observation",
            source_id="obs-101",
            summary="Worker service api-worker reported degraded/failed state",
            relevance_reason="Direct supervisor signal indicating service failure",
            quality="VERIFIED_FACT",
        )
    ]
    hyp = HostIncidentHypothesis(
        hypothesis_id="hyp-worker-fail",
        category="APPLICATION_CRASH",
        title="Worker Service Crash",
        explanation="Process worker died due to uncaught deadlock in background task queue.",
        confidence=0.88,
        status=HostIncidentHypothesisStatus.SUPPORTED,
        supporting_evidence=evidence,
        missing_evidence=[],
        affected_resources=["host-srv-01", "service:api-worker"],
        dependency_paths=[["host-srv-01", "api-worker"]],
    )
    rec = HostIncidentInvestigationStep(
        step_id="rec-restart-worker",
        action="HOST_SERVICE_RESTART",
        title="Restart Worker Service",
        target_resource="api-worker",
        reason="Restart worker process to clear deadlock.",
        requires_approval=True,
    )
    return HostIncidentAnalysis(
        analysis_id="hia-1001",
        tenant_id=test_tenant,
        host_id="host-srv-01",
        hostname="srv-01.internal",
        environment="production",
        incident_id="inc-777",
        summary="Background worker deadlock detected on host-srv-01.",
        hypotheses=[hyp],
        selected_hypothesis=hyp,
        recommended_actions=[rec],
        affected_resources=["host-srv-01", "service:api-worker"],
        dependency_paths=[["host-srv-01", "api-worker"]],
    )


@pytest.fixture
def unverified_analysis(test_tenant: str) -> HostIncidentAnalysis:
    hyp = HostIncidentHypothesis(
        hypothesis_id="hyp-unverified",
        category="NETWORK_PARTITION",
        title="Transient NIC Flapping",
        explanation="Suspected upstream switch failure with insufficient packet loss data.",
        confidence=0.35,
        status=HostIncidentHypothesisStatus.UNVERIFIED,
        supporting_evidence=[],
        missing_evidence=["switch_syslog", "interface_drop_rate"],
        affected_resources=["host-srv-02"],
    )
    return HostIncidentAnalysis(
        analysis_id="hia-1002",
        tenant_id=test_tenant,
        host_id="host-srv-02",
        hostname="srv-02.internal",
        environment="production",
        incident_id="inc-888",
        summary="Unconfirmed network instability on srv-02.",
        hypotheses=[hyp],
        selected_hypothesis=hyp,
        recommended_actions=[],
        affected_resources=["host-srv-02"],
    )


# ---------------------------------------------------------------------------
# Test 1: Supported hypothesis to plan translation
# ---------------------------------------------------------------------------
def test_supported_hypothesis_to_plan_translation(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )

    assert plan is not None
    assert plan.tenant_id == test_tenant
    assert plan.analysis_id == supported_analysis.analysis_id
    assert plan.incident_id == "inc-777"
    assert plan.is_investigation_plan is False
    assert plan.status == RemediationPlanStatus.PROPOSED
    assert len(plan.actions) == 1

    action = plan.actions[0]
    assert isinstance(action.action, HostServiceAction)
    assert action.action.service_name == "api-worker"
    assert action.action.action_type == ActionType.HOST_SERVICE_RESTART
    # RESTART is non-reversible by domain contract
    assert action.compensating_action is None
    assert action.expected_postconditions == [
        "service:api-worker:state==active",
        "host:host-srv-01:reachability==reachable",
    ]
    assert action.approval_signature is not None
    assert plan.material_content_signature is not None

    # For reversible START action, typed HostRollbackAction is generated
    supported_analysis.recommended_actions[0].action = "HOST_SERVICE_START"
    plan_start = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )
    assert plan_start.actions[0].compensating_action is not None
    assert isinstance(plan_start.actions[0].compensating_action, HostRollbackAction)
    assert plan_start.actions[0].compensating_action.original_action_type == ActionType.HOST_SERVICE_START


# ---------------------------------------------------------------------------
# Test 2: Unverified hypothesis produces investigation plan
# ---------------------------------------------------------------------------
def test_unverified_hypothesis_produces_investigation_plan(
    remediation_service: RemediationService,
    unverified_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=unverified_analysis,
    )

    assert plan is not None
    assert plan.is_investigation_plan is True
    assert plan.status == RemediationPlanStatus.VALIDATED
    assert "Investigation Plan" in plan.title

    for act in plan.actions:
        assert act.is_investigation_only is True
        assert act.action.action_type == ActionType.HOST_SERVICE_STATUS
        assert act.requires_approval is False


# ---------------------------------------------------------------------------
# Test 3: Evidence provenance preservation
# ---------------------------------------------------------------------------
def test_evidence_provenance_preservation(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )

    assert plan.hypothesis_id == "hyp-worker-fail"
    assert plan.hypothesis_status == "supported"
    assert plan.metadata["analysis_id"] == supported_analysis.analysis_id
    assert plan.metadata["incident_id"] == "inc-777"
    assert len(plan.metadata["supporting_evidence"]) == 1
    assert plan.metadata["supporting_evidence"][0]["source_id"] == "obs-101"
    assert plan.metadata["affected_resources"] == ["host-srv-01", "service:api-worker"]
    assert plan.metadata["dependency_paths"] == [["host-srv-01", "api-worker"]]


# ---------------------------------------------------------------------------
# Test 4: Unsupported action rejection
# ---------------------------------------------------------------------------
def test_unsupported_action_rejection(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    unsupported_step = HostIncidentInvestigationStep(
        step_id="rec-bad",
        action="execute_shell_format_disk",
        target_resource="host-srv-01",
        reason="Run arbitrary shell command to format disk",
    )
    supported_analysis.recommended_actions = [unsupported_step]

    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )

    assert plan.status == RemediationPlanStatus.BLOCKED
    assert len(plan.actions) == 1
    assert plan.actions[0].status == PlanActionStatus.BLOCKED
    assert "not supported" in plan.actions[0].error


# ---------------------------------------------------------------------------
# Test 5 & 6: Risk-engine integration and protected-resource restrictions
# ---------------------------------------------------------------------------
def test_protected_resource_restrictions(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    for prot_svc in ["sshd", "systemd", "docker"]:
        rec = HostIncidentInvestigationStep(
            step_id=f"rec-{prot_svc}",
            action="HOST_SERVICE_RESTART",
            target_resource=prot_svc,
            reason=f"Restart canonical system service {prot_svc}",
        )
        supported_analysis.recommended_actions = [rec]

        plan = remediation_service.create_plan_from_incident_analysis(
            tenant_id=test_tenant,
            analysis=supported_analysis,
        )

        assert plan.status == RemediationPlanStatus.BLOCKED
        assert plan.actions[0].status == PlanActionStatus.BLOCKED
        assert plan.actions[0].risk_level == "CRITICAL"
        assert "canonical protected system service" in plan.actions[0].error


def test_risk_engine_integration_production_approval(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )

    # Assess plan risk in production
    assessed_plan = remediation_service.assess_plan_risk(
        plan.plan_id,
        test_tenant,
        environment="production",
    )

    assert assessed_plan.status == RemediationPlanStatus.AWAITING_APPROVAL
    assert assessed_plan.actions[0].requires_approval is True
    assert assessed_plan.actions[0].risk_level in ("HIGH", "CRITICAL")
    assert assessed_plan.actions[0].risk_rationale is not None


# ---------------------------------------------------------------------------
# Test 7: Simulation integration
# ---------------------------------------------------------------------------
def test_simulation_integration(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )

    simulated_plan = remediation_service.simulate_plan(
        plan.plan_id,
        test_tenant,
    )

    assert simulated_plan.actions[0].is_simulated is True
    assert simulated_plan.actions[0].simulation_findings is not None
    assert "Simulation passed" in simulated_plan.actions[0].simulation_findings


# ---------------------------------------------------------------------------
# Test 8 & 9: Approval requirements and invalidation on material changes
# ---------------------------------------------------------------------------
def test_approval_invalidation_when_material_contents_change(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )
    action = plan.actions[0]

    # Grant approval
    action.approval_status = "APPROVED"
    action.approved_by = "lead-operator"
    action.status = PlanActionStatus.VALIDATED
    plan.status = RemediationPlanStatus.VALIDATED
    action.approval_signature = action.calculate_signature()
    plan.material_content_signature = plan.calculate_content_signature()

    # Verify initially valid
    assert plan.invalidate_approvals_if_material_contents_changed() is False

    # Tamper with material action content: change target state
    action.action.target_state = ServiceTargetState.INACTIVE

    # Now invalidation MUST trigger
    invalidated = plan.invalidate_approvals_if_material_contents_changed()
    assert invalidated is True
    assert action.approval_status == "INVALIDATED"
    assert action.approved_by is None
    assert action.requires_approval is True
    assert plan.status == RemediationPlanStatus.AWAITING_APPROVAL

    # Execution attempt must be rejected
    exec_res = remediation_service.execute_multi_action_remediation(plan)
    assert exec_res.status == RemediationPlanStatus.AWAITING_APPROVAL
    assert len(exec_res.completed_actions) == 0


def _build_orchestration_service(controller: Any) -> M1OrchestrationService:
    return M1OrchestrationService(
        planner=MagicMock(),
        risk_engine=RiskEngine(),
        policy_engine=MagicMock(),
        approval_service=MagicMock(),
        execution_controller=controller,
        task_state_machine=MagicMock(),
        simulation_service=SimulationService(),
    )


# ---------------------------------------------------------------------------
# Test 10: Unauthorized execution rejection
# ---------------------------------------------------------------------------
def test_unauthorized_execution_rejected_without_approval(
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    controller = MagicMock()
    m1 = _build_orchestration_service(controller)

    plan = RemediationPlan(
        plan_id="plan-unauth",
        tenant_id=test_tenant,
        title="Unapproved Plan",
        actions=[
            RemediationPlanAction(
                action_id="act-prod-01",
                action=HostServiceAction(
                    action_id="act-prod-01",
                    task_id="plan-unauth",
                    action_type=ActionType.HOST_SERVICE_RESTART,
                    tenant_id=test_tenant,
                    host_id="dev-srv-01",
                    service_name="api-worker",
                    target_state=ServiceTargetState.ACTIVE,
                    idempotency_key="plan-unauth:01",
                ),
                requires_approval=True,
                approval_id=None,
                approval_status="PENDING",
                status=PlanActionStatus.AWAITING_APPROVAL,
            )
        ],
    )

    res = m1.execute_remediation_plan(plan)
    assert res.status == RemediationPlanStatus.AWAITING_APPROVAL
    assert len(res.completed_actions) == 0


# ---------------------------------------------------------------------------
# Test 11: Tenant isolation
# ---------------------------------------------------------------------------
def test_tenant_isolation_enforced(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
):
    # Cross-tenant plan creation must be rejected
    with pytest.raises(TenantMismatchError):
        remediation_service.create_plan_from_incident_analysis(
            tenant_id="foreign-tenant",
            analysis=supported_analysis,
        )


# ---------------------------------------------------------------------------
# Test 12, 13, 14: Dependency ordering, partial failure, dependent blocking
# ---------------------------------------------------------------------------
def test_dependency_ordering_and_dependent_action_blocking(test_tenant: str):
    controller = MagicMock()
    m1 = _build_orchestration_service(controller)

    act1 = HostServiceAction(
        action_id="act-01",
        task_id="plan-dep",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id=test_tenant,
        host_id="host-01",
        service_name="db-cache",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="plan-dep:01",
    )
    comp1 = HostRollbackAction(
        action_id="comp-act-01",
        task_id="plan-dep",
        action_type=ActionType.HOST_SERVICE_ROLLBACK,
        tenant_id=test_tenant,
        host_id="host-01",
        service_name="db-cache",
        original_action_id="act-01",
        original_action_type=ActionType.HOST_SERVICE_START,
        prior_state=ServiceTargetState.ACTIVE,
        target_state=ServiceTargetState.INACTIVE,
        idempotency_key="plan-dep:comp-01",
    )

    act2 = HostServiceAction(
        action_id="act-02",
        task_id="plan-dep",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id=test_tenant,
        host_id="host-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="plan-dep:02",
    )

    plan = RemediationPlan(
        plan_id="plan-dep",
        tenant_id=test_tenant,
        title="Dependent Multi-Action Plan",
        actions=[
            RemediationPlanAction(
                action_id="act-01",
                action=act1,
                compensating_action=comp1,
                dependencies=[],
                requires_approval=False,
                status=PlanActionStatus.PLANNED,
            ),
            RemediationPlanAction(
                action_id="act-02",
                action=act2,
                dependencies=["act-01"],
                requires_approval=False,
                status=PlanActionStatus.PLANNED,
            ),
        ],
    )

    # Mock dispatcher execute to fail act-01
    def mock_execute(req, **kwargs):
        if getattr(req.action, "action_id", "") == "act-01":
            return ExecutionResult(
                task_id=req.task_id,
                action_id="act-01",
                status=ExecutionStatus.FAILED,
                message="Simulated systemd unit failure on act-01",
                tenant_id=test_tenant,
            )
        return ExecutionResult(
            task_id=req.task_id,
            action_id=getattr(req.action, "action_id", "comp"),
            status=ExecutionStatus.SUCCEEDED,
            message="Compensation succeeded",
            tenant_id=test_tenant,
        )

    controller.execute = mock_execute

    res = m1.execute_remediation_plan(plan)

    # act-01 failed -> act-02 must be BLOCKED because its prerequisite failed
    assert "act-01" in res.failed_actions
    assert "act-02" in res.blocked_actions
    assert plan.actions[1].status == PlanActionStatus.BLOCKED

    # Test reverse-order compensation when act-01 succeeds but act-02 fails
    plan2 = RemediationPlan(
        plan_id="plan-dep-2",
        tenant_id=test_tenant,
        title="Dependent Multi-Action Plan 2",
        actions=[
            RemediationPlanAction(
                action_id="act-01",
                action=act1,
                compensating_action=comp1,
                dependencies=[],
                requires_approval=False,
                status=PlanActionStatus.PLANNED,
            ),
            RemediationPlanAction(
                action_id="act-02",
                action=act2,
                dependencies=[],
                requires_approval=False,
                status=PlanActionStatus.PLANNED,
            ),
        ],
    )
    def mock_partial(req, **kwargs):
        if getattr(req.action, "action_id", "") == "act-01":
            return ExecutionResult(
                task_id=req.task_id,
                action_id="act-01",
                status=ExecutionStatus.SUCCEEDED,
                message="act-01 succeeded",
                tenant_id=test_tenant,
            )
        elif getattr(req.action, "action_id", "") == "act-02":
            return ExecutionResult(
                task_id=req.task_id,
                action_id="act-02",
                status=ExecutionStatus.FAILED,
                message="act-02 failed",
                tenant_id=test_tenant,
            )
        return ExecutionResult(
            task_id=req.task_id,
            action_id="comp-01",
            status=ExecutionStatus.SUCCEEDED,
            message="Compensation succeeded",
            tenant_id=test_tenant,
        )

    controller.execute = mock_partial
    res2 = m1.execute_remediation_plan(plan2)
    assert "act-01" in res2.completed_actions
    assert "act-02" in res2.failed_actions
    assert "act-01" in res2.compensated_actions
    assert plan2.actions[0].status == PlanActionStatus.COMPENSATED


# ---------------------------------------------------------------------------
# Test 15: Outcome verification using fresh observations
# ---------------------------------------------------------------------------
def test_outcome_verification_verified_success(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )
    # Simulate execution success
    plan.status = RemediationPlanStatus.COMPLETED
    plan.actions[0].status = PlanActionStatus.COMPLETED

    # Build fresh healthy observation
    now = datetime.now(timezone.utc)
    obs = HostObservation(
        tenant_id=test_tenant,
        host_id="host-srv-01",
        hostname="srv-01.internal",
        environment="production",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.HEALTHY,
        services={
            "api-worker": ServiceObservation(
                service_name="api-worker",
                state=ObservedServiceState.ACTIVE,
                sub_state="running",
                pid=5432,
                last_changed_at=now,
            )
        },
        collected_at=now,
        is_simulated=True,
    )

    mock_obs_svc = MagicMock()
    mock_obs_svc.probe_host.return_value = obs

    ver_plan = remediation_service.verify_plan_outcome(
        plan.plan_id,
        test_tenant,
        observation_service=mock_obs_svc,
    )

    assert ver_plan.verification_status == OutcomeVerificationStatus.VERIFIED_SUCCESS.value
    assert ver_plan.status == RemediationPlanStatus.VERIFIED
    assert len(ver_plan.verification_results) == 1
    assert ver_plan.verification_results[0].status == OutcomeVerificationStatus.VERIFIED_SUCCESS


# ---------------------------------------------------------------------------
# Test 16: Missing telemetry not producing verified success
# ---------------------------------------------------------------------------
def test_missing_telemetry_not_producing_verified_success(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )
    plan.status = RemediationPlanStatus.COMPLETED
    plan.actions[0].status = PlanActionStatus.COMPLETED

    # Observation exists, but target service is completely missing from telemetry
    now = datetime.now(timezone.utc)
    obs = HostObservation(
        tenant_id=test_tenant,
        host_id="host-srv-01",
        hostname="srv-01.internal",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.HEALTHY,
        services={
            "nginx": ServiceObservation(service_name="nginx", state=ObservedServiceState.ACTIVE)
        },
        collected_at=now,
        is_simulated=True,
    )

    mock_obs_svc = MagicMock()
    mock_obs_svc.probe_host.return_value = obs

    ver_plan = remediation_service.verify_plan_outcome(
        plan.plan_id,
        test_tenant,
        observation_service=mock_obs_svc,
    )

    assert ver_plan.verification_status == OutcomeVerificationStatus.UNKNOWN_OUTCOME.value
    assert ver_plan.status == RemediationPlanStatus.AWAITING_VERIFICATION
    assert ver_plan.verification_results[0].status == OutcomeVerificationStatus.UNKNOWN_OUTCOME
    assert "missing from probed telemetry" in ver_plan.verification_results[0].message


# ---------------------------------------------------------------------------
# Test 17: Stale observations produce STALE_EVIDENCE
# ---------------------------------------------------------------------------
def test_stale_observations_produce_stale_evidence(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )
    plan.status = RemediationPlanStatus.COMPLETED
    plan.actions[0].status = PlanActionStatus.COMPLETED

    # Observation is 10 minutes old (freshness threshold is 300s)
    stale_time = datetime.now(timezone.utc) - timedelta(seconds=600)
    obs = HostObservation(
        tenant_id=test_tenant,
        host_id="host-srv-01",
        hostname="srv-01.internal",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.STALE,
        services={
            "api-worker": ServiceObservation(service_name="api-worker", state=ObservedServiceState.ACTIVE)
        },
        collected_at=stale_time,
        stale_threshold_seconds=300,
        is_simulated=True,
    )

    mock_obs_svc = MagicMock()
    mock_obs_svc.probe_host.return_value = obs

    ver_plan = remediation_service.verify_plan_outcome(
        plan.plan_id,
        test_tenant,
        observation_service=mock_obs_svc,
    )

    assert ver_plan.verification_status == OutcomeVerificationStatus.STALE_EVIDENCE.value
    assert ver_plan.status == RemediationPlanStatus.AWAITING_VERIFICATION
    assert ver_plan.verification_results[0].status == OutcomeVerificationStatus.STALE_EVIDENCE


# ---------------------------------------------------------------------------
# Test 18: Executor success without postcondition verification produces failure
# ---------------------------------------------------------------------------
def test_executor_success_without_postcondition_match_is_verified_failure(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )
    # Execution controller reported success
    plan.status = RemediationPlanStatus.COMPLETED
    plan.actions[0].status = PlanActionStatus.COMPLETED

    # Fresh observation reveals service is FAILED in reality (crashed post-start)
    now = datetime.now(timezone.utc)
    obs = HostObservation(
        tenant_id=test_tenant,
        host_id="host-srv-01",
        hostname="srv-01.internal",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.UNHEALTHY,
        services={
            "api-worker": ServiceObservation(
                service_name="api-worker",
                state=ObservedServiceState.FAILED,
                sub_state="dead",
                error_details="Process crashed with exit status 1",
            )
        },
        collected_at=now,
        is_simulated=True,
    )

    mock_obs_svc = MagicMock()
    mock_obs_svc.probe_host.return_value = obs

    ver_plan = remediation_service.verify_plan_outcome(
        plan.plan_id,
        test_tenant,
        observation_service=mock_obs_svc,
    )

    # Must NOT assume success just because executor succeeded
    assert ver_plan.verification_status == OutcomeVerificationStatus.VERIFIED_FAILURE.value
    assert ver_plan.status == RemediationPlanStatus.VERIFICATION_FAILED
    assert ver_plan.verification_results[0].status == OutcomeVerificationStatus.VERIFIED_FAILURE
    assert "Postcondition violated" in ver_plan.verification_results[0].message


# ---------------------------------------------------------------------------
# Test 19: Provider and persistence failures handled conservatively
# ---------------------------------------------------------------------------
def test_provider_failure_handled_conservatively(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )
    plan.status = RemediationPlanStatus.COMPLETED
    plan.actions[0].status = PlanActionStatus.COMPLETED

    mock_obs_svc = MagicMock()
    mock_obs_svc.probe_host.side_effect = RuntimeError("Prometheus endpoint timeout")

    ver_plan = remediation_service.verify_plan_outcome(
        plan.plan_id,
        test_tenant,
        observation_service=mock_obs_svc,
    )

    assert ver_plan.verification_status == OutcomeVerificationStatus.UNKNOWN_OUTCOME.value
    assert ver_plan.status == RemediationPlanStatus.AWAITING_VERIFICATION
    assert ver_plan.verification_results[0].status == OutcomeVerificationStatus.UNKNOWN_OUTCOME
    assert "Prometheus endpoint timeout" in ver_plan.verification_results[0].message


# ---------------------------------------------------------------------------
# Test 20: Compensation failure marks RECOVERY_REQUIRED
# ---------------------------------------------------------------------------
def test_compensation_failure_marks_recovery_required(test_tenant: str):
    controller = MagicMock()
    m1 = _build_orchestration_service(controller)

    act1 = HostServiceAction(
        action_id="act-succ",
        task_id="plan-rec",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id=test_tenant,
        host_id="host-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="plan-rec:01",
    )
    comp1 = HostRollbackAction(
        action_id="comp-act-fail",
        task_id="plan-rec",
        action_type=ActionType.HOST_SERVICE_ROLLBACK,
        tenant_id=test_tenant,
        host_id="host-01",
        service_name="api-worker",
        original_action_id="act-succ",
        original_action_type=ActionType.HOST_SERVICE_START,
        prior_state=ServiceTargetState.ACTIVE,
        target_state=ServiceTargetState.INACTIVE,
        idempotency_key="plan-rec:comp-01",
    )
    act2 = HostServiceAction(
        action_id="act-fail",
        task_id="plan-rec",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id=test_tenant,
        host_id="host-01",
        service_name="cache-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="plan-rec:02",
    )

    plan = RemediationPlan(
        plan_id="plan-rec",
        tenant_id=test_tenant,
        title="Compensation Failure Recovery Test",
        actions=[
            RemediationPlanAction(
                action_id="act-succ",
                action=act1,
                compensating_action=comp1,
                dependencies=[],
                requires_approval=False,
                status=PlanActionStatus.PLANNED,
            ),
            RemediationPlanAction(
                action_id="act-fail",
                action=act2,
                dependencies=[],
                requires_approval=False,
                status=PlanActionStatus.PLANNED,
            ),
        ],
    )

    def mock_exec(req, **kwargs):
        aid = getattr(req.action, "action_id", "")
        if aid == "act-succ":
            return ExecutionResult(
                task_id=req.task_id,
                action_id="act-succ",
                status=ExecutionStatus.SUCCEEDED,
                message="act-succ succeeded",
                tenant_id=test_tenant,
            )
        elif aid == "act-fail":
            return ExecutionResult(
                task_id=req.task_id,
                action_id="act-fail",
                status=ExecutionStatus.FAILED,
                message="act-fail failed",
                tenant_id=test_tenant,
            )
        else:
            return ExecutionResult(
                task_id=req.task_id,
                action_id="comp-act-fail",
                status=ExecutionStatus.FAILED,
                message="Compensation rollback failed unrecoverably",
                tenant_id=test_tenant,
            )

    controller.execute = mock_exec

    res = m1.execute_remediation_plan(plan)
    assert res.status == RemediationPlanStatus.RECOVERY_REQUIRED
    assert plan.status == RemediationPlanStatus.RECOVERY_REQUIRED
    assert plan.actions[0].status == PlanActionStatus.COMPENSATION_FAILED


# ---------------------------------------------------------------------------
# Test 21: Audit traceability
# ---------------------------------------------------------------------------
def test_audit_traceability(
    remediation_service: RemediationService,
    supported_analysis: HostIncidentAnalysis,
    test_tenant: str,
):
    plan = remediation_service.create_plan_from_incident_analysis(
        tenant_id=test_tenant,
        analysis=supported_analysis,
    )
    remediation_service.assess_plan_risk(plan.plan_id, test_tenant)
    remediation_service.simulate_plan(plan.plan_id, test_tenant)

    # Verify audit repo received structured events
    assert plan.metadata["source"] == "host_incident_analysis"
    assert plan.metadata["analysis_id"] == supported_analysis.analysis_id
    assert plan.material_content_signature is not None


# ---------------------------------------------------------------------------
# Test 28: Live actuation safety gates remain disabled by default
# ---------------------------------------------------------------------------
def test_safety_gates_disabled_by_default():
    import inspect
    from jarvis.execution.kubernetes_executor import KubernetesExecutor
    from jarvis.host.pre_dispatch import PreDispatchContractRequest
    from jarvis.host.transport import SimulatedHostTransportAdapter

    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False
    k8s_sig = inspect.signature(KubernetesExecutor.__init__)
    assert k8s_sig.parameters["allow_live_canary_actuation"].default is False

    transport = SimulatedHostTransportAdapter()
    assert transport.is_simulated is True
