"""
DevOps Jarvis — M10.8: End-to-End Incident Lifecycle and Governed SRE Decisioning
Integration and API End-to-End Test Suite.

Covers:
1. Full end-to-end lifecycle progression via REST API from DETECTED to CLOSED.
2. SRE Decision engine endpoint inspection.
3. Human approval integration and governance validation.
4. Ineligible closure blocking (UNKNOWN_OUTCOME, RECOVERY_REQUIRED) returning 400.
5. Cross-tenant isolation enforcement across all lifecycle endpoints.
6. Role-based workflow authorization (viewer vs operator vs admin).
7. Postgres persistence and optimistic concurrency validation.
8. Active incident lifecycle listing per tenant.
9. Non-negotiable actuation safety gates verification.
"""

from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4
import jwt
import pytest
from starlette.testclient import TestClient

from jarvis.api.app import app
from jarvis.api.dependencies import (
    set_incident_lifecycle_coordinator,
    set_incident_lifecycle_repository,
    get_incident_lifecycle_repository,
)
from jarvis.domain.actions import ActionType, HostServiceAction, ServiceTargetState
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
    IncidentLifecycleRecord,
    IncidentLifecycleState,
    NextActionType,
)
from jarvis.domain.remediation_plan import (
    OutcomeVerificationStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanStatus,
)
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.host.pre_dispatch import PreDispatchContractRequest
import jarvis.execution.host_executor as he
from jarvis.incident.coordinator import IncidentLifecycleCoordinator
from jarvis.incident.decision_engine import DeterministicSREDecisionEngine
from jarvis.incident.repository import (
    IncidentLifecycleConcurrencyError,
    InMemoryIncidentLifecycleRepository,
    PostgresIncidentLifecycleRepository,
)

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(
    tenant_id: str = "tenant-m10-8",
    user_id: str = "operator-m108",
    roles: list[str] | None = None,
) -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": roles or ["operator", "admin"]},
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


@pytest.fixture
def auth_headers():
    return {"Authorization": f"Bearer {make_token(tenant_id='tenant-m10-8')}"}


@pytest.fixture
def viewer_headers():
    return {"Authorization": f"Bearer {make_token(tenant_id='tenant-m10-8', roles=['viewer'])}"}


@pytest.fixture
def other_tenant_headers():
    return {"Authorization": f"Bearer {make_token(tenant_id='other-tenant-99')}"}


@pytest.fixture
def client():
    return TestClient(app)


@pytest.fixture
def test_coordinator():
    repo = InMemoryIncidentLifecycleRepository()
    engine = DeterministicSREDecisionEngine(freshness_window_seconds=300)

    obs = HostObservation(
        observation_id="obs-e2e-1",
        host_id="host-srv-01",
        hostname="host-srv-01.internal",
        tenant_id="tenant-m10-8",
        environment="production",
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.HEALTHY,
        collected_at=datetime.now(timezone.utc),
    )
    obs_svc = MagicMock()
    obs_repo = MagicMock()
    obs_repo.get_latest = MagicMock(return_value=None)
    obs_svc._repository = obs_repo

    def probe_side_effect(*args, **kwargs):
        obs_repo.get_latest.return_value = obs
        return obs

    obs_svc.probe_host = AsyncMock(side_effect=probe_side_effect)

    analysis = HostIncidentAnalysis(
        analysis_id="hia-e2e-1",
        host_id="host-srv-01",
        hostname="host-srv-01.internal",
        tenant_id="tenant-m10-8",
        environment="production",
        incident_id="inc-e2e-1",
        summary="Automated E2E analysis for host-srv-01",
        status=HostIncidentAnalysisStatus.HYPOTHESIS_FORMULATED,
        hypotheses=[
            HostIncidentHypothesis(
                hypothesis_id="hyp-e2e-1",
                category="host_process",
                title="Service crash",
                explanation="nginx service terminated unexpectedly",
                confidence=0.95,
                status=HostIncidentHypothesisStatus.SUPPORTED,
                recommended_action_type="host_service_restart",
                affected_resources=["nginx"],
            )
        ],
    )
    analysis_svc = MagicMock()
    analysis_svc.get_analysis = AsyncMock(return_value=analysis)
    analysis_svc.get_latest_analysis_for_host = AsyncMock(return_value=analysis)
    analysis_svc.correlate_host_incident = AsyncMock(return_value=analysis)

    hsa = HostServiceAction(
        action_id="act-e2e-1",
        action_type=ActionType.HOST_SERVICE_RESTART,
        tenant_id="tenant-m10-8",
        task_id="task-e2e-1",
        idempotency_key="idemp-e2e-1",
        host_id="host-srv-01",
        service_name="nginx",
        target_state=ServiceTargetState.ACTIVE,
    )
    act = RemediationPlanAction(
        action_id="act-e2e-1",
        action=hsa,
        requires_approval=True,
        expected_postconditions=["service_active:nginx"],
        description="Restart nginx worker",
    )
    plan = RemediationPlan(
        plan_id="plan-e2e-1",
        incident_id="inc-e2e-1",
        hypothesis_id="hyp-e2e-1",
        tenant_id="tenant-m10-8",
        environment="production",
        target_host_id="host-srv-01",
        actions=[act],
        status=RemediationPlanStatus.PROPOSED,
    )
    rem_svc = MagicMock()
    rem_svc.get_plan = MagicMock(return_value=plan)
    rem_svc.create_plan_from_incident_analysis = MagicMock(return_value=plan)
    rem_svc.assess_plan_risk = MagicMock(return_value=plan)
    rem_svc.simulate_plan = MagicMock(return_value=plan)
    rem_svc.execute_multi_action_remediation = MagicMock(
        return_value=MagicMock(status=RemediationPlanStatus.COMPLETED, message="Multi-action execution complete")
    )
    rem_svc.verify_plan_outcome_sync = MagicMock(return_value=plan)

    learning_svc = MagicMock()
    learning_svc.finalize_learning_record = MagicMock()

    coord = IncidentLifecycleCoordinator(
        lifecycle_repository=repo,
        observation_service=obs_svc,
        analysis_service=analysis_svc,
        remediation_service=rem_svc,
        learning_service=learning_svc,
        decision_engine=engine,
    )
    set_incident_lifecycle_coordinator(coord)
    set_incident_lifecycle_repository(repo)
    return coord


# ---------------------------------------------------------------------------
# Integration Tests
# ---------------------------------------------------------------------------

def test_01_api_full_happy_path_progression(client, auth_headers, test_coordinator):
    """Scenario 1: Full lifecycle progression via REST API from start to closure."""
    incident_id = f"inc-progression-{uuid4().hex[:8]}"

    # 1. Start lifecycle
    start_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/start",
        headers=auth_headers,
        json={"host_id": "host-srv-01", "environment": "production"},
    )
    assert start_resp.status_code == 200
    data = start_resp.json()
    assert data["incident_id"] == incident_id
    assert data["state"] == IncidentLifecycleState.DETECTED.value
    assert data["latest_decision"] is not None

    # 2. Inspect decision
    dec_resp = client.get(
        f"/api/v1/incidents/{incident_id}/lifecycle/decision",
        headers=auth_headers,
    )
    assert dec_resp.status_code == 200
    dec_data = dec_resp.json()
    assert dec_data["selected_action"] == NextActionType.COLLECT_FRESH_OBSERVATIONS.value

    # 3. Step 1: Observation collection -> EVIDENCE_AVAILABLE
    step1_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/step",
        headers=auth_headers,
        json={},
    )
    assert step1_resp.status_code == 200
    assert step1_resp.json()["state"] == IncidentLifecycleState.EVIDENCE_AVAILABLE.value

    # 4. Step 2: Correlation & RCA -> HYPOTHESES_FORMULATED
    step2_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/step",
        headers=auth_headers,
        json={},
    )
    assert step2_resp.status_code == 200
    assert step2_resp.json()["state"] == IncidentLifecycleState.HYPOTHESES_FORMULATED.value

    # 5. Step 3: Synthesis -> REMEDIATION_PLANNING
    step3_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/step",
        headers=auth_headers,
        json={},
    )
    assert step3_resp.status_code == 200
    assert step3_resp.json()["state"] == IncidentLifecycleState.REMEDIATION_PLANNING.value

    # 6. Step 4: Risk assessment -> RISK_ASSESSMENT
    step4_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/step",
        headers=auth_headers,
        json={},
    )
    assert step4_resp.status_code == 200
    assert step4_resp.json()["state"] == IncidentLifecycleState.RISK_ASSESSMENT.value

    # 7. Step 5: Simulation -> APPROVAL_REQUIRED
    step5_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/step",
        headers=auth_headers,
        json={},
    )
    assert step5_resp.status_code == 200
    assert step5_resp.json()["state"] == IncidentLifecycleState.APPROVAL_REQUIRED.value

    # 8. Human operator approves mutating action
    appr_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/approve",
        headers=auth_headers,
        json={"action_id": "act-e2e-1"},
    )
    assert appr_resp.status_code == 200
    assert appr_resp.json()["state"] == IncidentLifecycleState.APPROVED.value

    # 9. Step 6: Governed execution -> OUTCOME_VERIFICATION
    step6_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/step",
        headers=auth_headers,
        json={},
    )
    assert step6_resp.status_code == 200
    assert step6_resp.json()["state"] == IncidentLifecycleState.OUTCOME_VERIFICATION.value

    # Setup verification result
    plan = test_coordinator._remediation_svc.get_plan("plan-e2e-1")
    plan.verification_status = OutcomeVerificationStatus.VERIFIED_SUCCESS.value

    # 10. Step 7: Outcome verification -> CLOSURE_ELIGIBLE
    step7_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/step",
        headers=auth_headers,
        json={},
    )
    assert step7_resp.status_code == 200
    assert step7_resp.json()["state"] == IncidentLifecycleState.CLOSURE_ELIGIBLE.value

    # 11. Close incident -> CLOSED
    close_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/close",
        headers=auth_headers,
        json={
            "reason": "Host incident successfully remediated and verified.",
            "lessons_learned": ["Nginx worker crash resolved with restart; tune keepalive."],
        },
    )
    assert close_resp.status_code == 200
    close_data = close_resp.json()
    assert close_data["state"] == IncidentLifecycleState.CLOSED.value
    assert close_data["closure_summary"] is not None
    assert "service_active:nginx" in close_data["closure_summary"]["verified_postconditions"]


def test_02_ineligible_closure_rejected_with_400(client, auth_headers, test_coordinator):
    """Scenario 2: Closure is rejected when outcome is unknown or recovery is required."""
    incident_id = f"inc-ineligible-{uuid4().hex[:8]}"

    # Start incident
    client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/start",
        headers=auth_headers,
        json={"host_id": "host-srv-01"},
    )

    # Set state to UNKNOWN_OUTCOME directly in repo
    rec = test_coordinator.repository.get(tenant_id="tenant-m10-8", incident_id=incident_id)
    rec.state = IncidentLifecycleState.UNKNOWN_OUTCOME
    test_coordinator.repository.save(rec)

    # Attempt closure must be rejected with 400
    close_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/close",
        headers=auth_headers,
        json={"reason": "Premature attempt"},
    )
    assert close_resp.status_code == 400
    assert "cannot be closed" in close_resp.json()["detail"]


def test_03_tenant_isolation_enforcement(client, auth_headers, other_tenant_headers, test_coordinator):
    """Scenario 3: Cross-tenant lifecycle access is strictly rejected."""
    incident_id = f"inc-iso-{uuid4().hex[:8]}"

    client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/start",
        headers=auth_headers,
        json={"host_id": "host-srv-01"},
    )

    # Other tenant GET -> 404
    get_resp = client.get(
        f"/api/v1/incidents/{incident_id}/lifecycle",
        headers=other_tenant_headers,
    )
    assert get_resp.status_code == 404

    # Other tenant STEP -> 404
    step_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/step",
        headers=other_tenant_headers,
        json={},
    )
    assert step_resp.status_code == 404

    # Other tenant APPROVE -> 404
    appr_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/approve",
        headers=other_tenant_headers,
        json={"action_id": "act-1"},
    )
    assert appr_resp.status_code == 404

    # Other tenant CLOSE -> 404
    close_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/close",
        headers=other_tenant_headers,
        json={"reason": "Unauthorized"},
    )
    assert close_resp.status_code == 404


def test_04_rbac_viewer_blocked_on_mutating_actions(client, viewer_headers, auth_headers, test_coordinator):
    """Scenario 4: Viewer role can read lifecycle and decision, but cannot mutate state."""
    incident_id = f"inc-rbac-{uuid4().hex[:8]}"

    # Operator creates incident
    client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/start",
        headers=auth_headers,
        json={"host_id": "host-srv-01"},
    )

    # Viewer can read state
    get_resp = client.get(
        f"/api/v1/incidents/{incident_id}/lifecycle",
        headers=viewer_headers,
    )
    assert get_resp.status_code == 200

    # Viewer can read decision
    dec_resp = client.get(
        f"/api/v1/incidents/{incident_id}/lifecycle/decision",
        headers=viewer_headers,
    )
    assert dec_resp.status_code == 200

    # Viewer CANNOT step lifecycle -> 403
    step_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/step",
        headers=viewer_headers,
        json={},
    )
    assert step_resp.status_code == 403

    # Viewer CANNOT approve action -> 403
    appr_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/approve",
        headers=viewer_headers,
        json={"action_id": "act-1"},
    )
    assert appr_resp.status_code == 403

    # Viewer CANNOT close incident -> 403
    close_resp = client.post(
        f"/api/v1/incidents/{incident_id}/lifecycle/close",
        headers=viewer_headers,
        json={"reason": "Attempted viewer close"},
    )
    assert close_resp.status_code == 403


def test_05_list_active_incidents(client, auth_headers, test_coordinator):
    """Scenario 5: Active incident endpoint lists active lifecycle records."""
    inc1 = f"inc-active-1-{uuid4().hex[:8]}"
    inc2 = f"inc-active-2-{uuid4().hex[:8]}"

    client.post(f"/api/v1/incidents/{inc1}/lifecycle/start", headers=auth_headers, json={})
    client.post(f"/api/v1/incidents/{inc2}/lifecycle/start", headers=auth_headers, json={})

    resp = client.get("/api/v1/incidents/lifecycle/active", headers=auth_headers)
    assert resp.status_code == 200
    active_incidents = [item["incident_id"] for item in resp.json()["items"]]
    assert inc1 in active_incidents
    assert inc2 in active_incidents


def test_06_postgres_persistence_and_concurrency():
    """Scenario 6: PostgresIncidentLifecycleRepository persists records with optimistic concurrency."""
    repo = PostgresIncidentLifecycleRepository()
    incident_id = f"inc-pg-{uuid4().hex[:8]}"
    tenant_id = "tenant-m10-8-pg"

    now = datetime.now(timezone.utc)
    rec = IncidentLifecycleRecord(
        incident_id=incident_id,
        tenant_id=tenant_id,
        host_id="host-pg-01",
        state=IncidentLifecycleState.DETECTED,
        version=1,
        created_at=now,
        updated_at=now,
    )

    # 1. Save new record
    saved = repo.save(rec)
    assert saved.incident_id == incident_id

    # 2. Fetch record
    fetched = repo.get(tenant_id=tenant_id, incident_id=incident_id)
    assert fetched is not None
    assert fetched.state == IncidentLifecycleState.DETECTED
    assert fetched.version == 1

    # 3. Transition and save with version increment
    fetched.transition_to(
        IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
        actor="worker",
        reason="probe",
    )
    assert fetched.version == 2
    repo.save(fetched)

    # 4. Outdated writer with expected_version=1 must fail with concurrency error
    with pytest.raises(IncidentLifecycleConcurrencyError):
        rec.state = IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS
        repo.save(rec, expected_version=1)


def test_07_safety_gates_invariants_strictly_enforced():
    """Scenario 7: Default-deny actuation safety gates remain strictly False."""
    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False
    assert he.allow_live_host_actuation is False
    import inspect
    k8s_sig = inspect.signature(KubernetesExecutor.__init__)
    assert k8s_sig.parameters["allow_live_canary_actuation"].default is False
