"""
Unit tests for RCA API endpoints (M2 Phase 3).
"""

from datetime import datetime, timezone
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.incident import Incident, IncidentEvidence, IncidentStatus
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


def _seed_incident(tenant_id: str, service: str = "payment-service") -> Incident:
    repo = PostgresIncidentRepository()
    now = datetime.now(timezone.utc)
    incident_id = str(uuid4())
    inc = Incident(
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=IncidentStatus.OPEN,
        severity=EventSeverity.CRITICAL,
        title=f"Incident for {service}",
        summary=f"Crash reported for {service}",
        started_at=now,
        last_observed_at=now,
        service=service,
        workload=service,
        namespace="default",
        evidence=[
            IncidentEvidence(
                event_id=f"evt-{uuid4().hex[:8]}",
                event_type=OperationalEventType.LOG,
                severity=EventSeverity.CRITICAL,
                source="loki",
                timestamp=now,
                message="Container payment-service terminated with exit code 137 (OOMKilled)",
                service=service,
                workload=service,
                role="trigger",
            )
        ],
        dedup_key=f"dedup-{incident_id}",
    )
    repo.save(inc)
    return inc


def test_rca_endpoints_require_authentication():
    res1 = client.post("/api/v1/incidents/some-id/rca/analyze")
    assert res1.status_code == 401

    res2 = client.get("/api/v1/incidents/some-id/rca")
    assert res2.status_code == 401

    res3 = client.get("/api/v1/incidents/some-id/rca/latest")
    assert res3.status_code == 401


def test_rca_analyze_and_retrieve_endpoints():
    tenant = f"tenant-rca-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant)
    headers = {"Authorization": f"Bearer {token}"}

    incident = _seed_incident(tenant_id=tenant)

    # 1. Trigger RCA Analyze
    res = client.post(
        f"/api/v1/incidents/{incident.incident_id}/rca/analyze",
        headers=headers,
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["incident_id"] == incident.incident_id
    assert body["tenant_id"] == tenant
    assert body["version"] == 1
    assert body["primary_category"] == "OOM"
    assert body["confidence"] >= 0.85
    assert len(body["hypotheses"]) >= 1
    assert body["root_cause_proposal"] is not None
    assert body["remediation_proposal"] is not None
    assert body["remediation_proposal"]["action_type"] == "restart"

    analysis_id = body["analysis_id"]

    # 2. Query latest
    latest_res = client.get(
        f"/api/v1/incidents/{incident.incident_id}/rca/latest",
        headers=headers,
    )
    assert latest_res.status_code == 200
    assert latest_res.json()["analysis_id"] == analysis_id

    # 3. Query history list
    list_res = client.get(
        f"/api/v1/incidents/{incident.incident_id}/rca",
        headers=headers,
    )
    assert list_res.status_code == 200
    assert list_res.json()["total"] == 1
    assert list_res.json()["items"][0]["version"] == 1

    # 4. Trigger second analysis run -> version 2
    res2 = client.post(
        f"/api/v1/incidents/{incident.incident_id}/rca/analyze",
        headers=headers,
    )
    assert res2.status_code == 200
    assert res2.json()["version"] == 2

    # Query list again -> 2 versions
    list_res2 = client.get(
        f"/api/v1/incidents/{incident.incident_id}/rca",
        headers=headers,
    )
    assert list_res2.status_code == 200
    assert list_res2.json()["total"] == 2


def test_rca_tenant_isolation_returns_404():
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"

    token_b = make_token(tenant_id=tenant_b)
    headers_b = {"Authorization": f"Bearer {token_b}"}

    incident_a = _seed_incident(tenant_id=tenant_a)

    # Tenant B tries to analyze Tenant A's incident -> 404
    res = client.post(
        f"/api/v1/incidents/{incident_a.incident_id}/rca/analyze",
        headers=headers_b,
    )
    assert res.status_code == 404

    # Tenant B tries to list Tenant A's RCA -> 404
    res_list = client.get(
        f"/api/v1/incidents/{incident_a.incident_id}/rca",
        headers=headers_b,
    )
    assert res_list.status_code == 404
