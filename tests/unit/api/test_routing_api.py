"""
API tests for Cluster Health and Routing endpoints:
- GET /api/v1/clusters/health
- GET /api/v1/clusters/{cluster_id}/health
- POST /api/v1/routing/evaluate

DevOps Jarvis — M3 Phase 3A: Capabilities 1, 6, 7, 11, 17, 18.
"""

from uuid import uuid4
from fastapi.testclient import TestClient
import jwt
import pytest

from jarvis.api.app import app
from jarvis.api.dependencies import (
    get_cluster_health_repository,
    get_cluster_repository,
    get_routing_engine,
)
from jarvis.domain.cluster import (
    CapacityStatus,
    CapacitySummary,
    Cluster,
    ClusterHealthSnapshot,
    ClusterHealthStatus,
    RoutingReasonCode,
)


client = TestClient(app)
SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str = "tenant-api-test", user_id: str = "user-api-test") -> str:
    return jwt.encode(
        {
            "sub": user_id,
            "tenant_id": tenant_id,
        },
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_jwt_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


def test_list_clusters_health_endpoint():
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant_id)
    headers = {"Authorization": f"Bearer {token}"}

    # Register a cluster
    cluster_repo = get_cluster_repository()
    cluster = cluster_repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-api-dev",
            provider="minikube",
            environment="development",
            endpoint_ref="local://context",
            credential_ref="kubeconfig:local",
        )
    )

    # Save a health snapshot
    health_repo = get_cluster_health_repository()
    snapshot = ClusterHealthSnapshot(
        cluster_id=cluster.cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="development",
        region="local",
        health_status=ClusterHealthStatus.HEALTHY,
        api_latency_ms=38.5,
        availability=1.0,
        capacity_summary=CapacitySummary(status=CapacityStatus.CAPACITY_UNKNOWN),
        reason_codes=[RoutingReasonCode.HEALTHY.value],
    )
    health_repo.save(snapshot)

    res = client.get("/api/v1/clusters/health", headers=headers)
    assert res.status_code == 200
    data = res.json()
    assert data["total"] >= 1
    item = next(i for i in data["items"] if i["cluster_id"] == cluster.cluster_id)
    assert item["health_status"] == "HEALTHY"
    assert item["api_latency_ms"] == 38.5
    assert item["capacity_summary"]["status"] == "capacity_unknown"
    # Never expose credentials
    assert "credential" not in item
    assert "kubeconfig" not in item


def test_get_cluster_health_and_history():
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant_id)
    headers = {"Authorization": f"Bearer {token}"}

    cluster_repo = get_cluster_repository()
    cluster = cluster_repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-api-history",
            provider="minikube",
            environment="staging",
            endpoint_ref="local://context",
            credential_ref="kubeconfig:local",
        )
    )

    health_repo = get_cluster_health_repository()
    s1 = ClusterHealthSnapshot(
        cluster_id=cluster.cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="staging",
        region="local",
        health_status=ClusterHealthStatus.HEALTHY,
        api_latency_ms=40.0,
    )
    s2 = ClusterHealthSnapshot(
        cluster_id=cluster.cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="staging",
        region="local",
        health_status=ClusterHealthStatus.DEGRADED,
        api_latency_ms=750.0,
    )
    health_repo.save(s1)
    health_repo.save(s2)

    # Get latest
    res_latest = client.get(f"/api/v1/clusters/{cluster.cluster_id}/health", headers=headers)
    assert res_latest.status_code == 200
    latest_data = res_latest.json()
    assert latest_data["health_status"] == "DEGRADED"

    # Get history
    res_hist = client.get(f"/api/v1/clusters/{cluster.cluster_id}/health?history=true", headers=headers)
    assert res_hist.status_code == 200
    hist_data = res_hist.json()
    assert hist_data["total"] >= 2


def test_routing_evaluate_api_deterministic_and_safe():
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    token = make_token(tenant_id=tenant_id)
    headers = {"Authorization": f"Bearer {token}"}

    cluster_repo = get_cluster_repository()
    health_repo = get_cluster_health_repository()

    # Cluster 1: Healthy
    c1 = cluster_repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-eval-1",
            provider="minikube",
            environment="development",
            endpoint_ref="local://context",
            credential_ref="kubeconfig:local",
        )
    )
    snap1 = ClusterHealthSnapshot(
        cluster_id=c1.cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="development",
        region="local",
        health_status=ClusterHealthStatus.HEALTHY,
        api_latency_ms=30.0,
    )
    health_repo.save(snap1)

    # Cluster 2: Degraded
    c2 = cluster_repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-eval-2",
            provider="minikube",
            environment="development",
            endpoint_ref="local://context",
            credential_ref="kubeconfig:local",
        )
    )
    snap2 = ClusterHealthSnapshot(
        cluster_id=c2.cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="development",
        region="local",
        health_status=ClusterHealthStatus.DEGRADED,
        api_latency_ms=800.0,
    )
    health_repo.save(snap2)

    # Evaluate routing via POST /api/v1/routing/evaluate
    payload = {
        "environment": "development",
        "workload": "payment-api",
        "namespace": "development",
    }
    res = client.post("/api/v1/routing/evaluate", json=payload, headers=headers)
    assert res.status_code == 200
    data = res.json()

    assert data["status"] == "SELECTED"
    assert data["selected_cluster_id"] == c1.cluster_id
    assert len(data["candidates"]) == 2
    assert "decision_reasons" in data
    assert RoutingReasonCode.SELECTED.value in data["decision_reasons"]
    # Verify no credential leakage
    for cand in data["candidates"]:
        assert "credential" not in cand
        assert "token" not in cand


def test_routing_evaluate_api_tenant_isolation():
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"
    token_b = make_token(tenant_id=tenant_b)
    headers_b = {"Authorization": f"Bearer {token_b}"}

    # Register cluster only under tenant A
    cluster_repo = get_cluster_repository()
    cluster_repo.register(
        Cluster(
            tenant_id=tenant_a,
            name="cluster-tenant-a-only",
            provider="minikube",
            environment="production",
            endpoint_ref="local://context",
            credential_ref="kubeconfig:local",
        )
    )

    # Tenant B evaluates routing for production
    payload = {"environment": "production"}
    res = client.post("/api/v1/routing/evaluate", json=payload, headers=headers_b)
    assert res.status_code == 200
    data = res.json()

    # Tenant B has no clusters
    assert data["status"] == "NO_ELIGIBLE_CLUSTER"
    assert data["selected_cluster_id"] is None
    assert len(data["candidates"]) == 0
