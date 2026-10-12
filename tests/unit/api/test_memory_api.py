from datetime import datetime, timezone
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.incident import Incident, IncidentEvidence, IncidentStatus
from jarvis.domain.memory import (
    IncidentTimelineEventType,
    compute_incident_signature,
)
from jarvis.domain.observability import EventSeverity, OperationalEventType
from jarvis.memory.evidence_snapshot import get_evidence_snapshot_service
from jarvis.memory.learning import get_post_incident_learning_service
from jarvis.memory.outcomes import get_remediation_outcome_service
from jarvis.memory.timeline import get_timeline_service

client = TestClient(app)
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


def _seed_incident(tenant_id: str, incident_id: str | None = None) -> Incident:
    repo = PostgresIncidentRepository()
    now = datetime.now(timezone.utc)
    inc = Incident(
        incident_id=incident_id or str(uuid4()),
        tenant_id=tenant_id,
        status=IncidentStatus.INVESTIGATING,
        severity=EventSeverity.ERROR,
        title="High Latency in auth-service",
        summary="Auth service latency spike detected",
        started_at=now,
        last_observed_at=now,
        service="auth-service",
        workload="auth-deployment",
        environment="production",
        cluster_id="prod-c1",
        namespace="security",
        affected_resources=["deployment/auth-deployment"],
        event_ids=["evt-seed-1"],
        evidence=[
            IncidentEvidence(
                event_id="evt-seed-1",
                event_type=OperationalEventType.ALERT,
                severity=EventSeverity.ERROR,
                source="prometheus",
                timestamp=now,
                message="AuthLatencyHigh",
                service="auth-service",
                role="trigger",
            )
        ],
        relationships=[],
        dedup_key=f"dedup-{uuid4().hex[:8]}",
    )
    repo.save(inc)
    return inc


def test_memory_endpoints_require_authentication():
    inc_id = "inc-dummy-123"
    endpoints = [
        f"/api/v1/incidents/{inc_id}/timeline",
        f"/api/v1/incidents/{inc_id}/evidence",
        f"/api/v1/incidents/{inc_id}/learning",
        f"/api/v1/incidents/{inc_id}/history",
        f"/api/v1/incidents/{inc_id}/similar",
    ]
    for ep in endpoints:
        res = client.get(ep)
        assert res.status_code == 401, f"{ep} did not require authentication"

    res_post = client.post(f"/api/v1/incidents/{inc_id}/feedback", json={"feedback_type": "root_cause_confirmed"})
    assert res_post.status_code == 401


def test_timeline_endpoint():
    tenant = f"tenant-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant)
    inc = _seed_incident(tenant)

    timeline_svc = get_timeline_service()
    timeline_svc.record_event(
        tenant_id=tenant,
        incident_id=inc.incident_id,
        event_type=IncidentTimelineEventType.INCIDENT_CREATED,
        source="test",
        payload={"reason": "test"},
    )

    res = client.get(
        f"/api/v1/incidents/{inc.incident_id}/timeline",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    data = res.json()
    assert data["incident_id"] == inc.incident_id
    assert data["total"] == 1
    assert data["items"][0]["event_type"] == "incident_created"


def test_evidence_snapshot_endpoint():
    tenant = f"tenant-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant)
    inc = _seed_incident(tenant)

    ev_svc = get_evidence_snapshot_service()
    ev_svc.capture_snapshot(inc)

    res = client.get(
        f"/api/v1/incidents/{inc.incident_id}/evidence",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    data = res.json()
    assert data["incident_id"] == inc.incident_id
    assert data["item_count"] == 1
    assert len(data["fingerprint"]) == 64


def test_learning_and_similar_endpoints():
    tenant = f"tenant-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant)
    inc = _seed_incident(tenant)

    # Initially learning record doesn't exist
    res = client.get(
        f"/api/v1/incidents/{inc.incident_id}/learning",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 404

    # Finalize learning record
    learning_svc = get_post_incident_learning_service()
    learning_svc.finalize_incident_learning(
        incident=inc,
        root_cause_summary="Connection pool exhausted",
        fault_category="resource_exhaustion",
        lessons_learned=["Increase pool size"],
        recovery_duration_seconds=25.0,
    )

    # Now learning record exists
    res = client.get(
        f"/api/v1/incidents/{inc.incident_id}/learning",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    data = res.json()
    assert data["incident_id"] == inc.incident_id
    assert data["root_cause_summary"] == "Connection pool exhausted"
    assert "Increase pool size" in data["lessons_learned"]

    # Seed a new incident to search for similar
    inc2 = _seed_incident(tenant)
    res_sim = client.get(
        f"/api/v1/incidents/{inc2.incident_id}/similar",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res_sim.status_code == 200
    sim_data = res_sim.json()
    assert sim_data["total_matches"] >= 1
    assert sim_data["matches"][0]["incident_id"] == inc.incident_id


def test_history_endpoint():
    tenant = f"tenant-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant)
    inc = _seed_incident(tenant)

    outcome_svc = get_remediation_outcome_service()
    outcome_svc.create_proposal_record(
        tenant_id=tenant,
        incident_id=inc.incident_id,
        proposal_id="prop-h1",
        action_type="restart_deployment",
        target_service=inc.service or "auth-service",
    )

    res = client.get(
        f"/api/v1/incidents/{inc.incident_id}/history",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    data = res.json()
    assert data["incident_id"] == inc.incident_id
    assert len(data["remediation_outcomes"]) == 1
    assert data["remediation_outcomes"][0]["proposal_id"] == "prop-h1"


def test_operator_feedback_endpoint():
    tenant = f"tenant-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant, user_id="sre-lead")
    inc = _seed_incident(tenant)

    payload = {
        "feedback_type": "root_cause_confirmed",
        "root_cause_accurate": True,
        "remediation_effective": True,
        "lesson": "Always review connection pool config after DB upgrade",
        "comments": "Confirmed via DB metrics dashboard",
    }

    res = client.post(
        f"/api/v1/incidents/{inc.incident_id}/feedback",
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
    )
    assert res.status_code == 201
    data = res.json()
    assert data["feedback_type"] == "root_cause_confirmed"
    assert data["user_id"] == "sre-lead"
    assert data["lesson"] == "Always review connection pool config after DB upgrade"


def test_cross_tenant_memory_endpoints_isolated():
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"
    token_b = make_token(tenant_id=tenant_b)

    inc_a = _seed_incident(tenant_a)

    # Tenant B tries to access Tenant A's incident endpoints -> 404
    endpoints = [
        f"/api/v1/incidents/{inc_a.incident_id}/timeline",
        f"/api/v1/incidents/{inc_a.incident_id}/evidence",
        f"/api/v1/incidents/{inc_a.incident_id}/learning",
        f"/api/v1/incidents/{inc_a.incident_id}/history",
        f"/api/v1/incidents/{inc_a.incident_id}/similar",
    ]
    for ep in endpoints:
        res = client.get(ep, headers={"Authorization": f"Bearer {token_b}"})
        assert res.status_code == 404, f"{ep} allowed cross-tenant access!"
