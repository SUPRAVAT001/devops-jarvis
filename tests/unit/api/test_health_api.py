"""
M4 Phase 3 — API Unit & Integration Tests for Health Intelligence Endpoints.

Covers:
- Authentication & authorization on all /api/v1/health-intelligence/* endpoints
- POST /api/v1/health-intelligence/scan (202 Accepted, enqueues control-loop event)
- GET /api/v1/health-intelligence/scans
- GET /api/v1/health-intelligence/workload-scores
- GET /api/v1/health-intelligence/findings
- GET /api/v1/health-intelligence/drift
- GET /api/v1/health-intelligence/capacity
- Strict multi-tenant isolation across all endpoints
"""

from datetime import datetime, timezone
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.domain.health import (
    CapacityHeadroom,
    DriftFinding,
    DriftSeverity,
    HeadroomClassification,
    HealthFinding,
    HealthFindingKind,
    HealthScanResult,
    HealthScanStatus,
    WorkloadHealthScore,
)
from jarvis.health.repository import HealthIntelligenceRepository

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


def test_health_endpoints_require_authentication():
    """All health intelligence endpoints must reject unauthenticated requests."""
    assert client.get("/api/v1/health-intelligence/scans").status_code == 401
    assert client.get("/api/v1/health-intelligence/workload-scores").status_code == 401
    assert client.get("/api/v1/health-intelligence/findings").status_code == 401
    assert client.get("/api/v1/health-intelligence/drift").status_code == 401
    assert client.get("/api/v1/health-intelligence/capacity").status_code == 401
    assert client.post("/api/v1/health-intelligence/scan").status_code == 401


def test_trigger_health_scan_endpoint():
    """POST /api/v1/health-intelligence/scan enqueues HEALTH_SCAN_REQUESTED event."""
    tenant = f"tenant-scan-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant)
    headers = {"Authorization": f"Bearer {token}"}

    resp = client.post(
        "/api/v1/health-intelligence/scan",
        params={"cluster_id": "k8s-prod-1"},
        headers=headers,
    )
    assert resp.status_code == 202
    data = resp.json()
    assert data["message"] == "Health scan enqueued"
    assert data["status"] == "PENDING"
    assert data["tenant_id"] == tenant
    assert data["cluster_id"] == "k8s-prod-1"
    assert "event_id" in data


def test_health_query_endpoints_with_stored_data():
    """Test querying scans, workload scores, findings, drift, and capacity."""
    tenant = f"tenant-health-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant)
    headers = {"Authorization": f"Bearer {token}"}

    repo = HealthIntelligenceRepository()
    scan_id = str(uuid4())
    now = datetime.now(timezone.utc)

    # 1. Seed scan result
    repo.save_scan_result(
        HealthScanResult(
            scan_id=scan_id,
            tenant_id=tenant,
            cluster_id="k8s-cluster",
            status=HealthScanStatus.FINDINGS_PRODUCED,
            scanned_at=now,
            duration_seconds=1.2,
        )
    )

    # 2. Seed workload score
    repo.save_workload_score(
        WorkloadHealthScore(
            scan_id=scan_id,
            tenant_id=tenant,
            cluster_id="k8s-cluster",
            namespace="payments",
            workload_name="payment-processor",
            score=0.6,
            contributing_factors=["1 pod crash looping", "Replica count mismatch"],
        )
    )

    # 3. Seed health finding
    repo.save_health_finding(
        HealthFinding(
            scan_id=scan_id,
            tenant_id=tenant,
            cluster_id="k8s-cluster",
            namespace="payments",
            workload_name="payment-processor",
            kind=HealthFindingKind.POD_CRASH_LOOP,
            severity="critical",
            title="Pod CrashLoopBackOff",
            description="payment-processor has pod in CrashLoopBackOff",
            incident_candidate=True,
            priority_score=85,
        )
    )

    # 4. Seed drift finding
    repo.save_drift_finding(
        DriftFinding(
            scan_id=scan_id,
            tenant_id=tenant,
            cluster_id="k8s-cluster",
            namespace="payments",
            workload_name="payment-processor",
            drift_kind=HealthFindingKind.REPLICA_DRIFT,
            severity=DriftSeverity.MEDIUM,
            field_path="spec.replicas",
            desired_value="4",
            observed_value="2",
            explanation="Expected 4 replicas, observed 2",
        )
    )

    # 5. Seed capacity headroom
    repo.save_capacity_headroom(
        CapacityHeadroom(
            scan_id=scan_id,
            tenant_id=tenant,
            cluster_id="k8s-cluster",
            classification=HeadroomClassification.LOW_HEADROOM,
            cpu_headroom_pct=15.0,
            memory_headroom_pct=18.0,
            is_low_headroom=True,
        )
    )

    # Query /scans
    res_scans = client.get("/api/v1/health-intelligence/scans", headers=headers)
    assert res_scans.status_code == 200
    scans = res_scans.json()["scans"]
    assert len(scans) >= 1
    assert scans[0]["scan_id"] == scan_id
    assert scans[0]["tenant_id"] == tenant

    # Query /workload-scores
    res_scores = client.get(
        "/api/v1/health-intelligence/workload-scores",
        params={"namespace": "payments"},
        headers=headers,
    )
    assert res_scores.status_code == 200
    scores = res_scores.json()["scores"]
    assert len(scores) >= 1
    assert scores[0]["workload_name"] == "payment-processor"
    assert scores[0]["score"] == 0.6

    # Query /findings
    res_findings = client.get(
        "/api/v1/health-intelligence/findings",
        headers=headers,
    )
    assert res_findings.status_code == 200
    findings = res_findings.json()["findings"]
    assert len(findings) >= 1
    assert findings[0]["workload_name"] == "payment-processor"
    assert findings[0]["severity"] == "critical"

    # Query /drift
    res_drift = client.get("/api/v1/health-intelligence/drift", headers=headers)
    assert res_drift.status_code == 200
    drift = res_drift.json()["drift_findings"]
    assert len(drift) >= 1
    assert drift[0]["workload_name"] == "payment-processor"

    # Query /capacity
    res_cap = client.get("/api/v1/health-intelligence/capacity", headers=headers)
    assert res_cap.status_code == 200
    caps = res_cap.json()["headroom"]
    assert len(caps) >= 1
    assert caps[0]["is_low_headroom"] is True
    assert caps[0]["cpu_headroom_pct"] == 15.0


def test_tenant_isolation_on_all_endpoints():
    """Verify that tenant B cannot see tenant A's health scans, findings, drift, or capacity."""
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"
    token_a = make_token(tenant_id=tenant_a)
    token_b = make_token(tenant_id=tenant_b)

    repo = HealthIntelligenceRepository()
    scan_id_a = str(uuid4())
    now = datetime.now(timezone.utc)

    # Directly persist records for Tenant A
    repo.save_scan_result(
        HealthScanResult(
            scan_id=scan_id_a,
            tenant_id=tenant_a,
            cluster_id="cluster-a",
            status=HealthScanStatus.FINDINGS_PRODUCED,
            scanned_at=now,
            duration_seconds=0.8,
        )
    )

    repo.save_workload_score(
        WorkloadHealthScore(
            scan_id=scan_id_a,
            tenant_id=tenant_a,
            cluster_id="cluster-a",
            namespace="prod",
            workload_name="billing-engine",
            score=0.45,
            contributing_factors=["CrashLoopBackOff detected"],
        )
    )

    repo.save_health_finding(
        HealthFinding(
            scan_id=scan_id_a,
            tenant_id=tenant_a,
            cluster_id="cluster-a",
            namespace="prod",
            workload_name="billing-engine",
            kind=HealthFindingKind.POD_CRASH_LOOP,
            severity="critical",
            title="CrashLoopBackOff Detected",
            description="Billing engine crashlooping",
            incident_candidate=True,
            priority_score=95,
        )
    )

    repo.save_drift_finding(
        DriftFinding(
            scan_id=scan_id_a,
            tenant_id=tenant_a,
            cluster_id="cluster-a",
            namespace="prod",
            workload_name="billing-engine",
            drift_kind=HealthFindingKind.REPLICA_DRIFT,
            severity=DriftSeverity.HIGH,
            field_path="spec.replicas",
            desired_value="5",
            observed_value="1",
            explanation="Expected 5 replicas, observed 1",
        )
    )

    repo.save_capacity_headroom(
        CapacityHeadroom(
            scan_id=scan_id_a,
            tenant_id=tenant_a,
            cluster_id="cluster-a",
            classification=HeadroomClassification.LOW_HEADROOM,
            cpu_headroom_pct=15.0,
            memory_headroom_pct=18.0,
            is_low_headroom=True,
        )
    )

    # Tenant B queries all endpoints
    headers_b = {"Authorization": f"Bearer {token_b}"}

    res_scans = client.get("/api/v1/health-intelligence/scans", headers=headers_b)
    assert res_scans.status_code == 200
    assert not any(s["tenant_id"] == tenant_a for s in res_scans.json().get("scans", []))
    assert not any(s["scan_id"] == scan_id_a for s in res_scans.json().get("scans", []))

    res_scores = client.get("/api/v1/health-intelligence/workload-scores", headers=headers_b)
    assert res_scores.status_code == 200
    assert not any(s["tenant_id"] == tenant_a for s in res_scores.json().get("scores", []))

    res_findings = client.get("/api/v1/health-intelligence/findings", headers=headers_b)
    assert res_findings.status_code == 200
    assert not any(f["tenant_id"] == tenant_a for f in res_findings.json().get("findings", []))

    res_drift = client.get("/api/v1/health-intelligence/drift", headers=headers_b)
    assert res_drift.status_code == 200
    assert not any(d["tenant_id"] == tenant_a for d in res_drift.json().get("drift_findings", []))

    res_cap = client.get("/api/v1/health-intelligence/capacity", headers=headers_b)
    assert res_cap.status_code == 200
    assert not any(c["tenant_id"] == tenant_a for c in res_cap.json().get("headroom", []))
