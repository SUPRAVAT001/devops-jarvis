from datetime import datetime, timezone
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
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


def test_observability_endpoints_require_authentication():
    res1 = client.get("/api/v1/observability/events")
    assert res1.status_code == 401

    res2 = client.post("/api/v1/observability/events/raw", json={"source": "log", "payload": {}})
    assert res2.status_code == 401

    res3 = client.get("/api/v1/observability/events/some-id")
    assert res3.status_code == 401


def test_ingest_raw_telemetry_via_api():
    tenant = f"tenant-api-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant)

    payload = {
        "source": "alertmanager",
        "payload": {
            "status": "firing",
            "labels": {
                "alertname": "PodCrashLoop",
                "severity": "critical",
                "service": "billing-service",
                "namespace": "production",
            },
            "annotations": {
                "summary": "Billing service container crashed",
            },
            "fingerprint": "alert-fp-xyz",
        },
        "environment": "production",
    }

    res = client.post(
        "/api/v1/observability/events/raw",
        json=payload,
        headers={"Authorization": f"Bearer {token}"},
    )

    assert res.status_code == 201
    data = res.json()
    assert data["created"] is True
    assert data["source"] == "alertmanager"
    assert data["event_type"] == "alert"
    assert data["severity"] == "critical"
    assert len(data["fingerprint"]) == 64

    # Duplicate ingestion must return created=False with the same event_id
    res_dup = client.post(
        "/api/v1/observability/events/raw",
        json=payload,
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res_dup.status_code == 201
    data_dup = res_dup.json()
    assert data_dup["created"] is False
    assert data_dup["event_id"] == data["event_id"]
    assert data_dup["fingerprint"] == data["fingerprint"]


def test_ingest_raw_telemetry_unknown_source_returns_400():
    token = make_token()
    res = client.post(
        "/api/v1/observability/events/raw",
        json={"source": "unsupported_vendor_xyz", "payload": {"foo": "bar"}},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 400
    assert "Unknown telemetry source" in res.json()["detail"]


def test_ingest_structured_operational_event_via_api():
    tenant = f"tenant-struct-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant)

    event_body = {
        "event_id": str(uuid4()),
        "tenant_id": "attempted-spoof-tenant",  # Overridden by caller context
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "log",
        "event_type": "log",
        "severity": "error",
        "environment": "staging",
        "service": "auth-service",
        "message": "Failed login attempt for user admin with password=secret",
    }

    res = client.post(
        "/api/v1/observability/events",
        json=event_body,
        headers={"Authorization": f"Bearer {token}"},
    )

    assert res.status_code == 201
    data = res.json()
    assert data["created"] is True
    assert data["event_type"] == "log"

    # Query event to verify tenant override and sanitization
    get_res = client.get(
        f"/api/v1/observability/events/{data['event_id']}",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert get_res.status_code == 200
    event_details = get_res.json()
    assert event_details["tenant_id"] == tenant
    assert event_details["tenant_id"] != "attempted-spoof-tenant"
    assert "password=[REDACTED]" in event_details["message"]
    assert "secret" not in event_details["message"]


def test_query_operational_events_and_tenant_isolation_via_api():
    tenant_a = f"tenant-qa-{uuid4().hex[:8]}"
    tenant_b = f"tenant-qb-{uuid4().hex[:8]}"
    token_a = make_token(tenant_id=tenant_a)
    token_b = make_token(tenant_id=tenant_b)

    # Ingest event for Tenant A
    res_a = client.post(
        "/api/v1/observability/events/raw",
        json={
            "source": "metric",
            "payload": {
                "metric_name": "cpu_utilization",
                "value": 92.5,
                "threshold": 80.0,
                "service": "order-service",
                "severity": "warning",
            },
        },
        headers={"Authorization": f"Bearer {token_a}"},
    )
    assert res_a.status_code == 201
    event_id_a = res_a.json()["event_id"]

    # Ingest event for Tenant B
    res_b = client.post(
        "/api/v1/observability/events/raw",
        json={
            "source": "log",
            "payload": {
                "message": "Tenant B private activity log",
                "level": "info",
                "service": "user-service",
            },
        },
        headers={"Authorization": f"Bearer {token_b}"},
    )
    assert res_b.status_code == 201
    event_id_b = res_b.json()["event_id"]

    # Tenant A queries events
    query_a = client.get(
        "/api/v1/observability/events?service=order-service",
        headers={"Authorization": f"Bearer {token_a}"},
    )
    assert query_a.status_code == 200
    data_a = query_a.json()
    assert data_a["total"] == 1
    assert data_a["items"][0]["service"] == "order-service"
    assert data_a["items"][0]["tenant_id"] == tenant_a

    # Tenant A attempts to fetch Tenant B's event directly by ID
    forbidden_fetch = client.get(
        f"/api/v1/observability/events/{event_id_b}",
        headers={"Authorization": f"Bearer {token_a}"},
    )
    assert forbidden_fetch.status_code == 404

    # Tenant B queries events
    query_b = client.get(
        "/api/v1/observability/events",
        headers={"Authorization": f"Bearer {token_b}"},
    )
    assert query_b.status_code == 200
    data_b = query_b.json()
    assert data_b["total"] == 1
    assert data_b["items"][0]["service"] == "user-service"
    assert data_b["items"][0]["tenant_id"] == tenant_b


def test_collect_k8s_events_endpoint():
    token = make_token()
    res = client.post(
        "/api/v1/observability/events/collect-k8s",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    data = res.json()
    assert "collected" in data
    assert "new" in data
    assert isinstance(data["items"], list)
