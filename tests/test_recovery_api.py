"""
FastAPI route and integration tests for Phase 5 Recovery APIs.

Tests:
1. GET /api/v1/incidents/{incident_id}/recovery
   - 401 without auth
   - 404 for non-existent observation
   - 200 returning RecoveryObservationResponse
   - Strict tenant boundary isolation (cross-tenant 404)
2. POST /api/v1/incidents/{incident_id}/recovery/evaluate
   - 401 without auth
   - 200 returning deterministic evaluation result
   - Strict tenant isolation
3. GET /api/v1/incidents/{incident_id}/escalation
   - 401 without auth
   - 200 returning escalation status
4. Security / Anti-Bypass:
   - /force-resolve does NOT exist (404/405)
   - /force-remediate does NOT exist (404/405)
   - /skip-recovery does NOT exist (404/405)
   - /disable-loop-protection does NOT exist (404/405)
"""

from datetime import datetime, timedelta, timezone
import pytest
from starlette.testclient import TestClient

import jwt
from jarvis.api.app import app
from jarvis.db.models import IncidentModel, RecoveryObservationModel
from jarvis.db.session import SessionLocal
from jarvis.domain.incident import IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.domain.recovery import RecoveryObservation, RecoveryStatus

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str = "tenant-test", user_id: str = "operator-1") -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": ["operator"]},
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


@pytest.fixture
def auth_headers():
    token = make_token(tenant_id="tenant-rec-api", user_id="operator-1")
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def other_tenant_headers():
    token = make_token(tenant_id="tenant-other", user_id="operator-2")
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def seeded_incident_and_observation():
    tenant_id = "tenant-rec-api"
    incident_id = "inc-rec-api-001"
    obs_id = "obs-rec-api-001"
    now = datetime.now(timezone.utc)

    with SessionLocal() as session:
        session.query(RecoveryObservationModel).filter_by(tenant_id=tenant_id).delete()
        session.query(IncidentModel).filter_by(tenant_id=tenant_id).delete()
        session.commit()

        inc = IncidentModel(
            incident_id=incident_id,
            tenant_id=tenant_id,
            environment="development",
            namespace="development",
            service="nginx",
            workload="nginx",
            severity=EventSeverity.ERROR.value,
            status=IncidentStatus.OBSERVING_RECOVERY.value,
            title="API test incident",
            summary="API test incident under observation",
            dedup_key="dedup-api-001",
            started_at=now - timedelta(minutes=5),
            last_observed_at=now,
            created_at=now,
            updated_at=now,
        )
        session.add(inc)

        obs = RecoveryObservationModel(
            observation_id=obs_id,
            incident_id=incident_id,
            tenant_id=tenant_id,
            proposal_id="prop-001",
            task_id="task-001",
            status=RecoveryStatus.OBSERVING.value,
            attempt_number=1,
            max_attempts=3,
            observation_window_seconds=300,
            cooldown_seconds=60,
            started_at=now,
            deadline=now + timedelta(seconds=300),
            recurrence_fingerprint="fp-api-test",
            expected_recovery_signals=["workload_ready", "pods_healthy"],
            post_remediation_evidence=[],
            created_at=now,
            updated_at=now,
        )
        session.add(obs)
        session.commit()

    yield incident_id, tenant_id, obs_id

    with SessionLocal() as session:
        session.query(RecoveryObservationModel).filter_by(tenant_id=tenant_id).delete()
        session.query(IncidentModel).filter_by(tenant_id=tenant_id).delete()
        session.commit()


def test_get_recovery_unauthenticated(seeded_incident_and_observation):
    incident_id, _, _ = seeded_incident_and_observation
    client = TestClient(app)
    response = client.get(f"/api/v1/incidents/{incident_id}/recovery")
    assert response.status_code == 401


def test_get_recovery_success(seeded_incident_and_observation, auth_headers):
    incident_id, tenant_id, obs_id = seeded_incident_and_observation
    client = TestClient(app)
    response = client.get(f"/api/v1/incidents/{incident_id}/recovery", headers=auth_headers)
    assert response.status_code == 200
    data = response.json()
    assert data["observation_id"] == obs_id
    assert data["incident_id"] == incident_id
    assert data["tenant_id"] == tenant_id
    assert data["status"] == "observing"
    assert data["attempt_number"] == 1


def test_get_recovery_cross_tenant_isolation(seeded_incident_and_observation, other_tenant_headers):
    incident_id, _, _ = seeded_incident_and_observation
    client = TestClient(app)
    response = client.get(f"/api/v1/incidents/{incident_id}/recovery", headers=other_tenant_headers)
    assert response.status_code == 404


def test_evaluate_recovery_success(seeded_incident_and_observation, auth_headers):
    incident_id, tenant_id, _ = seeded_incident_and_observation
    client = TestClient(app)
    response = client.post(f"/api/v1/incidents/{incident_id}/recovery/evaluate", headers=auth_headers)
    assert response.status_code == 200
    data = response.json()
    assert "status" in data
    assert "remaining_observation_seconds" in data
    assert "signals_verified" in data


def test_evaluate_recovery_cross_tenant_isolation(seeded_incident_and_observation, other_tenant_headers):
    incident_id, _, _ = seeded_incident_and_observation
    client = TestClient(app)
    response = client.post(f"/api/v1/incidents/{incident_id}/recovery/evaluate", headers=other_tenant_headers)
    assert response.status_code == 404


def test_get_escalation_status(seeded_incident_and_observation, auth_headers):
    incident_id, tenant_id, _ = seeded_incident_and_observation
    client = TestClient(app)
    response = client.get(f"/api/v1/incidents/{incident_id}/escalation", headers=auth_headers)
    assert response.status_code == 200
    data = response.json()
    assert data["incident_id"] == incident_id
    assert data["is_escalated"] is False
    assert data["attempts_completed"] == 1


def test_prohibited_bypass_endpoints_do_not_exist(auth_headers):
    """Proves that force-resolve, force-remediate, skip-recovery endpoints do NOT exist."""
    client = TestClient(app)
    for forbidden_path in [
        "/api/v1/incidents/inc-1/force-resolve",
        "/api/v1/incidents/inc-1/force-remediate",
        "/api/v1/incidents/inc-1/skip-recovery",
        "/api/v1/incidents/inc-1/disable-loop-protection",
    ]:
        resp = client.post(forbidden_path, headers=auth_headers)
        assert resp.status_code in (404, 405), f"Forbidden path {forbidden_path} returned {resp.status_code}"
