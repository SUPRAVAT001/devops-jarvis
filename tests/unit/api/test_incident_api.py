from datetime import datetime, timezone
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.domain.incident import (
    CorrelationReason,
    EvidenceRelationship,
    Incident,
    IncidentEvidence,
    IncidentStatus,
)
from jarvis.domain.observability import EventSeverity, OperationalEventType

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


def test_incident_endpoints_require_authentication():
    res1 = client.get("/api/v1/incidents")
    assert res1.status_code == 401

    res2 = client.get("/api/v1/incidents/some-id")
    assert res2.status_code == 401

    res3 = client.post("/api/v1/incidents/correlate")
    assert res3.status_code == 401


def test_list_and_get_incidents_via_api():
    tenant = f"tenant-inc-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant)
    now = datetime.now(timezone.utc)

    # Ingest incident directly via repository or correlation
    from jarvis.correlation.repository import PostgresIncidentRepository
    repo = PostgresIncidentRepository()

    inc = Incident(
        incident_id=str(uuid4()),
        tenant_id=tenant,
        status=IncidentStatus.INVESTIGATING,
        severity=EventSeverity.CRITICAL,
        title="[CRITICAL] KubePodCrashLooping in api-gateway",
        summary="Crashloop detected in api-gateway",
        started_at=now,
        last_observed_at=now,
        service="api-gateway",
        workload="api-gateway",
        affected_resources=["deployment/api-gateway"],
        event_ids=["evt-1"],
        evidence=[
            IncidentEvidence(
                event_id="evt-1",
                event_type=OperationalEventType.ALERT,
                severity=EventSeverity.CRITICAL,
                source="alertmanager",
                timestamp=now,
                message="KubePodCrashLooping: api-gateway",
                service="api-gateway",
                role="trigger",
            )
        ],
        relationships=[],
        dedup_key=f"dedup-{uuid4().hex[:8]}",
    )
    repo.save(inc)

    # 1. List incidents
    res = client.get(
        "/api/v1/incidents",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    data = res.json()
    assert data["total"] == 1
    assert data["items"][0]["incident_id"] == inc.incident_id
    assert data["items"][0]["service"] == "api-gateway"
    assert data["items"][0]["status"] == "investigating"

    # 2. Get single incident
    get_res = client.get(
        f"/api/v1/incidents/{inc.incident_id}",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert get_res.status_code == 200
    detail = get_res.json()
    assert detail["incident_id"] == inc.incident_id
    assert len(detail["evidence"]) == 1
    assert detail["evidence"][0]["event_id"] == "evt-1"
    assert detail["evidence"][0]["role"] == "trigger"


def test_cross_tenant_incident_access_rejected():
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"
    token_a = make_token(tenant_id=tenant_a)
    token_b = make_token(tenant_id=tenant_b)
    now = datetime.now(timezone.utc)

    from jarvis.correlation.repository import PostgresIncidentRepository
    repo = PostgresIncidentRepository()

    inc_b = Incident(
        incident_id=str(uuid4()),
        tenant_id=tenant_b,
        status=IncidentStatus.OPEN,
        severity=EventSeverity.ERROR,
        title="[ERROR] Secret Tenant B Incident",
        summary="Internal Tenant B incident",
        started_at=now,
        last_observed_at=now,
        dedup_key=f"dedup-{uuid4().hex[:8]}",
    )
    repo.save(inc_b)

    # Tenant A attempts to fetch Tenant B's incident
    res = client.get(
        f"/api/v1/incidents/{inc_b.incident_id}",
        headers={"Authorization": f"Bearer {token_a}"},
    )
    assert res.status_code == 404

    # Tenant A queries list
    list_res = client.get(
        "/api/v1/incidents",
        headers={"Authorization": f"Bearer {token_a}"},
    )
    assert list_res.status_code == 200
    assert list_res.json()["total"] == 0


def test_trigger_correlation_endpoint():
    tenant = f"tenant-trig-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant)

    # Ingest two related operational events via existing Ingress API
    e1_res = client.post(
        "/api/v1/observability/events/raw",
        json={
            "source": "alertmanager",
            "payload": {
                "status": "firing",
                "labels": {
                    "alertname": "DatabaseDeadlock",
                    "severity": "critical",
                    "service": "order-service",
                    "workload": "order-service",
                },
                "annotations": {"summary": "Deadlock in order DB"},
            },
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert e1_res.status_code == 201

    e2_res = client.post(
        "/api/v1/observability/events/raw",
        json={
            "source": "log",
            "payload": {
                "level": "error",
                "message": "Deadlock detected on transactions table in order-service",
                "service": "order-service",
                "workload": "order-service",
            },
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert e2_res.status_code == 201

    # Trigger correlation
    trig_res = client.post(
        "/api/v1/incidents/correlate?lookback_minutes=30",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert trig_res.status_code == 200
    trig_data = trig_res.json()
    assert trig_data["synthesized_count"] == 1
    incident = trig_data["incidents"][0]
    assert incident["service"] == "order-service"
    assert incident["severity"] == "critical"
    assert len(incident["event_ids"]) == 2
