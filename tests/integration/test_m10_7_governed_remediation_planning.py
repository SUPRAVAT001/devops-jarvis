"""
DevOps Jarvis — M10.7: Governed Remediation Planning & Outcome Verification
Integration and API End-to-End Test Suite.

Covers:
1. Supported hypothesis to remediation plan API creation.
2. Unverified hypothesis translation to investigation plan.
3. Safe action eligibility: protected canonical services blocked.
4. Unsupported action rejection.
5. Risk engine integration & approval requirements.
6. Simulation integration & dry-run findings.
7. Approval binding and invalidation on material plan modifications.
8. Deterministic outcome verification:
   - Verified success with fresh matching telemetry.
   - Stale evidence handling (unknown / awaiting verification).
   - Missing telemetry handling (conservative unknown outcome).
   - Postcondition violation (verified failure).
9. Tenant isolation across all remediation plan endpoints.
10. Non-negotiable safety gates verification (live host and canary actuation disabled).
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
from uuid import uuid4
import jwt
import pytest
from starlette.testclient import TestClient

from jarvis.api.app import app
from jarvis.api.dependencies import get_remediation_service
from jarvis.domain.actions import (
    ActionType,
    CANONICAL_PROTECTED_SERVICES,
    HostRollbackAction,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentEvidenceRef,
    HostIncidentHypothesis,
    HostIncidentHypothesisStatus,
    HostIncidentInvestigationStep,
)
from jarvis.domain.host_observation import (
    HostObservation,
    HostReachability,
    ObservationStatus,
    ServiceObservation,
)
from jarvis.domain.remediation_plan import (
    OutcomeVerificationStatus,
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanStatus,
)
from jarvis.domain.risk import RiskLevel
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.simulation import SimulationService
from jarvis.host.observation import HostObservationService
from jarvis.host.pre_dispatch import PreDispatchContractRequest
from jarvis.host.transport import ObservedServiceState, SimulatedHostTransportAdapter
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.remediation.service import RemediationService
from jarvis.risk.engine import RiskEngine

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str = "tenant-m10-7", user_id: str = "operator-m107") -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": ["operator", "admin"]},
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


@pytest.fixture
def auth_headers():
    return {"Authorization": f"Bearer {make_token(tenant_id='tenant-m10-7')}"}


@pytest.fixture
def other_tenant_headers():
    return {"Authorization": f"Bearer {make_token(tenant_id='other-tenant-99')}"}


@pytest.fixture
def client():
    return TestClient(app)


@pytest.fixture
def supported_analysis() -> HostIncidentAnalysis:
    evidence = [
        HostIncidentEvidenceRef(
            source_type="host_observation",
            source_id="obs-201",
            summary="Supervisor signal: payment-worker crashed with exit code 137",
            relevance_reason="Direct supervisor signal indicating service failure",
            quality="VERIFIED_FACT",
        )
    ]
    hyp = HostIncidentHypothesis(
        hypothesis_id="hyp-payment-crash",
        category="APPLICATION_CRASH",
        title="Payment Worker OOM Crash",
        explanation="Payment worker killed due to memory limit reached in burst queue processing.",
        confidence=0.92,
        status=HostIncidentHypothesisStatus.SUPPORTED,
        supporting_evidence=evidence,
        missing_evidence=[],
        affected_resources=["srv-pay-01", "service:payment-worker"],
        dependency_paths=[["srv-pay-01", "payment-worker"]],
    )
    rec = HostIncidentInvestigationStep(
        step_id="rec-restart-payment",
        action="HOST_SERVICE_START",
        title="Start Payment Worker",
        target_resource="payment-worker",
        reason="Start payment worker service to resume queue consumption.",
        requires_approval=True,
    )
    return HostIncidentAnalysis(
        analysis_id="hia-pay-2001",
        tenant_id="tenant-m10-7",
        host_id="srv-pay-01",
        hostname="srv-pay-01.internal",
        environment="production",
        incident_id="inc-pay-100",
        summary="Service payment-worker crashed on srv-pay-01.",
        hypotheses=[hyp],
        selected_hypothesis=hyp,
        recommended_actions=[rec],
        affected_resources=["srv-pay-01", "service:payment-worker"],
    )


# ---------------------------------------------------------------------------
# Test 1: Supported hypothesis to plan translation via API
# ---------------------------------------------------------------------------
def test_api_supported_hypothesis_to_remediation_plan(
    client: TestClient,
    auth_headers: dict,
    supported_analysis: HostIncidentAnalysis,
):
    req_payload = {
        "analysis": supported_analysis.model_dump(mode="json"),
    }
    resp = client.post(
        "/api/v1/remediations/plans/from-incident",
        headers=auth_headers,
        json=req_payload,
    )
    assert resp.status_code == 201
    data = resp.json()

    assert data["tenant_id"] == "tenant-m10-7"
    assert data["analysis_id"] == supported_analysis.analysis_id
    assert data["incident_id"] == supported_analysis.incident_id
    assert data["hypothesis_id"] == "hyp-payment-crash"
    assert data["hypothesis_status"].upper() == "SUPPORTED"
    assert data["is_investigation_plan"] is False
    assert data["status"] == "proposed"
    assert data["material_content_signature"] is not None

    actions = data["actions"]
    assert len(actions) == 1
    action = actions[0]
    assert action["target_name"] == "srv-pay-01"
    assert action["details"]["service_name"] == "payment-worker"
    assert action["requires_approval"] is True
    assert action["approval_status"] == "PENDING"
    assert "service:payment-worker:state==active" in action["expected_postconditions"]
    assert action["approval_signature"] is not None


# ---------------------------------------------------------------------------
# Test 2: Unverified hypothesis produces investigation plan via API
# ---------------------------------------------------------------------------
def test_api_unverified_hypothesis_produces_investigation_plan(
    client: TestClient,
    auth_headers: dict,
):
    unverified_hyp = HostIncidentHypothesis(
        hypothesis_id="hyp-disk-io",
        category="RESOURCE_EXHAUSTION",
        title="Unconfirmed Disk Saturation",
        explanation="Suspected disk queue stall without complete sysstat metrics.",
        confidence=0.40,
        status=HostIncidentHypothesisStatus.UNVERIFIED,
        supporting_evidence=[],
        missing_evidence=["iostat_util", "await_ms"],
        affected_resources=["srv-db-01"],
    )
    analysis = HostIncidentAnalysis(
        analysis_id="hia-db-3001",
        tenant_id="tenant-m10-7",
        host_id="srv-db-01",
        hostname="srv-db-01.internal",
        environment="production",
        incident_id="inc-db-200",
        summary="Unconfirmed disk latency on srv-db-01.",
        hypotheses=[unverified_hyp],
        selected_hypothesis=unverified_hyp,
        recommended_actions=[],
        affected_resources=["srv-db-01"],
    )

    req_payload = {"analysis": analysis.model_dump(mode="json")}
    resp = client.post(
        "/api/v1/remediations/plans/from-incident",
        headers=auth_headers,
        json=req_payload,
    )
    assert resp.status_code == 201
    data = resp.json()

    assert data["is_investigation_plan"] is True
    assert data["status"] == "validated"
    assert "Investigation Plan" in data["title"]
    for act in data["actions"]:
        assert act["is_investigation_only"] is True
        assert act["requires_approval"] is False
        assert act["action_type"] == "host.service_status"


# ---------------------------------------------------------------------------
# Test 3: Protected canonical services blocked via API
# ---------------------------------------------------------------------------
def test_api_canonical_protected_services_blocked(
    client: TestClient,
    auth_headers: dict,
    supported_analysis: HostIncidentAnalysis,
):
    for prot_svc in ["sshd", "systemd", "dockerd", "containerd"]:
        rec = HostIncidentInvestigationStep(
            step_id=f"rec-{prot_svc}",
            action="HOST_SERVICE_RESTART",
            target_resource=prot_svc,
            reason=f"Attempted restart of core system service {prot_svc}",
        )
        supported_analysis.recommended_actions = [rec]

        req_payload = {"analysis": supported_analysis.model_dump(mode="json")}
        resp = client.post(
            "/api/v1/remediations/plans/from-incident",
            headers=auth_headers,
            json=req_payload,
        )
        assert resp.status_code == 201
        data = resp.json()

        assert data["status"] == "blocked"
        act = data["actions"][0]
        assert act["status"] == "blocked"
        assert act["risk_level"] == "CRITICAL"
        assert "canonical protected system service" in act["risk_rationale"]


# ---------------------------------------------------------------------------
# Test 4: Unsupported actions rejected / blocked via API
# ---------------------------------------------------------------------------
def test_api_unsupported_actions_rejected(
    client: TestClient,
    auth_headers: dict,
    supported_analysis: HostIncidentAnalysis,
):
    for bad_action in ["HOST_SHELL_EXEC", "REBOOT_HOST", "KILL_PROCESS", "FORMAT_DISK"]:
        rec = HostIncidentInvestigationStep(
            step_id=f"rec-{bad_action}",
            action=bad_action,
            target_resource="payment-worker",
            reason=f"Unsafe operation {bad_action}",
        )
        supported_analysis.recommended_actions = [rec]

        req_payload = {"analysis": supported_analysis.model_dump(mode="json")}
        resp = client.post(
            "/api/v1/remediations/plans/from-incident",
            headers=auth_headers,
            json=req_payload,
        )
        assert resp.status_code == 201
        data = resp.json()

        assert data["status"] == "blocked"
        act = data["actions"][0]
        assert act["status"] == "blocked"
        assert act["risk_level"] == "CRITICAL"
        assert "not supported by governed execution contracts" in act["risk_rationale"]


# ---------------------------------------------------------------------------
# Test 5 & 6: Risk Assessment and Simulation via API
# ---------------------------------------------------------------------------
def test_api_risk_assessment_and_simulation(
    client: TestClient,
    auth_headers: dict,
    supported_analysis: HostIncidentAnalysis,
):
    # 1. Create plan
    req_payload = {"analysis": supported_analysis.model_dump(mode="json")}
    resp = client.post(
        "/api/v1/remediations/plans/from-incident",
        headers=auth_headers,
        json=req_payload,
    )
    assert resp.status_code == 201
    plan_id = resp.json()["plan_id"]

    # 2. Assess Risk
    risk_resp = client.post(
        f"/api/v1/remediations/plans/{plan_id}/assess-risk",
        headers=auth_headers,
        json={"environment": "production"},
    )
    assert risk_resp.status_code == 200
    risk_data = risk_resp.json()
    assert risk_data["actions"][0]["risk_level"] in ["HIGH", "CRITICAL"]
    assert risk_data["actions"][0]["requires_approval"] is True

    # 3. Simulate Plan
    sim_resp = client.post(
        f"/api/v1/remediations/plans/{plan_id}/simulate",
        headers=auth_headers,
        json={},
    )
    assert sim_resp.status_code == 200
    sim_data = sim_resp.json()
    assert sim_data["actions"][0]["is_simulated"] is True
    assert "Simulation passed" in sim_data["actions"][0]["simulation_findings"]


# ---------------------------------------------------------------------------
# Test 7: Approval Invalidation on Material Tampering
# ---------------------------------------------------------------------------
def test_api_approval_invalidation_on_material_change(
    client: TestClient,
    auth_headers: dict,
    supported_analysis: HostIncidentAnalysis,
):
    req_payload = {"analysis": supported_analysis.model_dump(mode="json")}
    resp = client.post(
        "/api/v1/remediations/plans/from-incident",
        headers=auth_headers,
        json=req_payload,
    )
    plan_id = resp.json()["plan_id"]

    # Get service from app dependency
    svc = get_remediation_service()
    plan = svc.get_plan(plan_id, tenant_id="tenant-m10-7")

    # Approve action
    action = plan.actions[0]
    action.approval_status = "APPROVED"
    action.approved_by = "lead-secops"
    action.status = PlanActionStatus.VALIDATED
    plan.status = RemediationPlanStatus.VALIDATED
    action.approval_signature = action.calculate_signature()
    plan.material_content_signature = plan.calculate_content_signature()

    # Material modification (change target_state)
    action.action.target_state = ServiceTargetState.INACTIVE

    # Execution attempt must be rejected and invalidated
    exec_res = svc.execute_multi_action_remediation(plan)
    assert exec_res.status == RemediationPlanStatus.AWAITING_APPROVAL
    assert action.approval_status == "INVALIDATED"


# ---------------------------------------------------------------------------
# Test 8: Deterministic Outcome Verification via API
# ---------------------------------------------------------------------------
def test_api_outcome_verification_scenarios(
    client: TestClient,
    auth_headers: dict,
    supported_analysis: HostIncidentAnalysis,
):
    # 1. Create plan
    req_payload = {"analysis": supported_analysis.model_dump(mode="json")}
    resp = client.post(
        "/api/v1/remediations/plans/from-incident",
        headers=auth_headers,
        json=req_payload,
    )
    plan_id = resp.json()["plan_id"]

    # Mark as completed (simulating execution success)
    svc = get_remediation_service()
    plan = svc.get_plan(plan_id, tenant_id="tenant-m10-7")
    plan.status = RemediationPlanStatus.COMPLETED
    plan.actions[0].status = PlanActionStatus.COMPLETED

    now = datetime.now(timezone.utc)

    # Scenario A: Stale observation (> 300s old)
    stale_obs = HostObservation(
        tenant_id="tenant-m10-7",
        host_id="srv-pay-01",
        hostname="srv-pay-01.internal",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.STALE,
        services={
            "payment-worker": ServiceObservation(
                service_name="payment-worker",
                state=ObservedServiceState.ACTIVE,
            )
        },
        collected_at=now - timedelta(seconds=600),
        stale_threshold_seconds=300,
        is_simulated=True,
    )
    mock_obs_svc = MagicMock()
    mock_obs_svc.probe_host.return_value = stale_obs

    stale_resp = svc.verify_plan_outcome_sync(
        plan_id=plan_id,
        tenant_id="tenant-m10-7",
        observation_service=mock_obs_svc,
    )
    assert stale_resp.verification_status == OutcomeVerificationStatus.STALE_EVIDENCE.value

    # Scenario B: Missing telemetry for payment-worker
    missing_obs = HostObservation(
        tenant_id="tenant-m10-7",
        host_id="srv-pay-01",
        hostname="srv-pay-01.internal",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.HEALTHY,
        services={
            "redis": ServiceObservation(service_name="redis", state=ObservedServiceState.ACTIVE)
        },
        collected_at=now,
        is_simulated=True,
    )
    mock_obs_svc.probe_host.return_value = missing_obs

    missing_resp = svc.verify_plan_outcome_sync(
        plan_id=plan_id,
        tenant_id="tenant-m10-7",
        observation_service=mock_obs_svc,
    )
    assert missing_resp.verification_status == OutcomeVerificationStatus.UNKNOWN_OUTCOME.value

    # Scenario C: Postcondition violation (crashed state in reality)
    failed_obs = HostObservation(
        tenant_id="tenant-m10-7",
        host_id="srv-pay-01",
        hostname="srv-pay-01.internal",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.UNHEALTHY,
        services={
            "payment-worker": ServiceObservation(
                service_name="payment-worker",
                state=ObservedServiceState.FAILED,
                sub_state="failed",
                error_details="Immediate exit on boot",
            )
        },
        collected_at=now,
        is_simulated=True,
    )
    mock_obs_svc.probe_host.return_value = failed_obs

    failed_resp = svc.verify_plan_outcome_sync(
        plan_id=plan_id,
        tenant_id="tenant-m10-7",
        observation_service=mock_obs_svc,
    )
    assert failed_resp.verification_status == OutcomeVerificationStatus.VERIFIED_FAILURE.value
    assert failed_resp.status == RemediationPlanStatus.VERIFICATION_FAILED

    # Scenario D: Fresh healthy observation matching postconditions
    healthy_obs = HostObservation(
        tenant_id="tenant-m10-7",
        host_id="srv-pay-01",
        hostname="srv-pay-01.internal",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.HEALTHY,
        services={
            "payment-worker": ServiceObservation(
                service_name="payment-worker",
                state=ObservedServiceState.ACTIVE,
                sub_state="running",
                pid=9876,
                last_changed_at=now,
            )
        },
        collected_at=now,
        is_simulated=True,
    )
    mock_obs_svc.probe_host.return_value = healthy_obs

    success_resp = svc.verify_plan_outcome_sync(
        plan_id=plan_id,
        tenant_id="tenant-m10-7",
        observation_service=mock_obs_svc,
    )
    assert success_resp.verification_status == OutcomeVerificationStatus.VERIFIED_SUCCESS.value
    assert success_resp.status == RemediationPlanStatus.VERIFIED


# ---------------------------------------------------------------------------
# Test 9: Tenant Isolation on All Endpoints
# ---------------------------------------------------------------------------
def test_api_tenant_isolation(
    client: TestClient,
    auth_headers: dict,
    other_tenant_headers: dict,
    supported_analysis: HostIncidentAnalysis,
):
    # 1. Create plan under tenant-m10-7
    req_payload = {"analysis": supported_analysis.model_dump(mode="json")}
    resp = client.post(
        "/api/v1/remediations/plans/from-incident",
        headers=auth_headers,
        json=req_payload,
    )
    assert resp.status_code == 201
    plan_id = resp.json()["plan_id"]

    # 2. Foreign tenant attempts to read plan -> 404
    get_resp = client.get(
        f"/api/v1/remediations/plans/{plan_id}",
        headers=other_tenant_headers,
    )
    assert get_resp.status_code == 404

    # 3. Foreign tenant attempts risk assessment -> 404
    risk_resp = client.post(
        f"/api/v1/remediations/plans/{plan_id}/assess-risk",
        headers=other_tenant_headers,
        json={"environment": "production"},
    )
    assert risk_resp.status_code == 404

    # 4. Foreign tenant attempts simulation -> 404
    sim_resp = client.post(
        f"/api/v1/remediations/plans/{plan_id}/simulate",
        headers=other_tenant_headers,
        json={},
    )
    assert sim_resp.status_code == 404

    # 5. Foreign tenant attempts verification -> 404
    ver_resp = client.post(
        f"/api/v1/remediations/plans/{plan_id}/verify-outcome",
        headers=other_tenant_headers,
        json={},
    )
    assert ver_resp.status_code == 404


# ---------------------------------------------------------------------------
# Test 10: Non-negotiable safety gates remain disabled by default
# ---------------------------------------------------------------------------
def test_safety_gates_remain_strictly_disabled():
    import inspect
    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False
    k8s_sig = inspect.signature(KubernetesExecutor.__init__)
    assert k8s_sig.parameters["allow_live_canary_actuation"].default is False

    transport = SimulatedHostTransportAdapter()
    assert transport.is_simulated is True
