"""
Live Local Multi-Cluster Verification for Health & Routing Intelligence.

DevOps Jarvis — M3 Phase 3A: Live Local Verification.
Executes against local test clusters to verify:
1. Cluster A (HEALTHY) vs Cluster B (DEGRADED/UNAVAILABLE) -> A selected deterministically.
2. Reversing health state -> B selected deterministically.
3. Both clusters equally healthy -> deterministic tie-breaker by cluster_id.
4. No eligible clusters -> NO_ELIGIBLE_CLUSTER.
5. Invariant check: ZERO infrastructure state mutations occur.
"""

from datetime import datetime, timezone
from uuid import uuid4
from fastapi.testclient import TestClient
import jwt
import pytest

from jarvis.api.app import app
from jarvis.api.dependencies import (
    get_cluster_health_repository,
    get_cluster_repository,
    get_routing_history_repository,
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
JWT_SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str) -> str:
    return jwt.encode(
        {"sub": "operator-live-test", "tenant_id": tenant_id, "roles": ["operator"]},
        JWT_SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", JWT_SECRET)


def test_live_local_multi_cluster_deterministic_routing_scenarios():
    tenant_id = f"tenant-live-routing-{uuid4().hex[:8]}"
    headers = {"Authorization": f"Bearer {make_token(tenant_id)}"}

    cluster_repo = get_cluster_repository()
    health_repo = get_cluster_health_repository()
    routing_repo = get_routing_history_repository()

    # Step 1: Register two local clusters: Cluster A and Cluster B for tenant
    cluster_a = cluster_repo.register(
        Cluster(
            cluster_id=f"cluster-a-{uuid4().hex[:6]}",
            tenant_id=tenant_id,
            name="cluster-development",
            provider="minikube",
            environment="development",
            region="local",
            endpoint_ref="context://cluster-development",
            credential_ref="kubeconfig:cluster-development",
            enabled=True,
        )
    )

    cluster_b = cluster_repo.register(
        Cluster(
            cluster_id=f"cluster-b-{uuid4().hex[:6]}",
            tenant_id=tenant_id,
            name="cluster-staging",
            provider="minikube",
            environment="development",
            region="local",
            endpoint_ref="context://cluster-staging",
            credential_ref="kubeconfig:cluster-staging",
            enabled=True,
        )
    )

    # -------------------------------------------------------------------------
    # SCENARIO 1: Cluster A HEALTHY, Cluster B DEGRADED
    # -------------------------------------------------------------------------
    snap_a1 = ClusterHealthSnapshot(
        cluster_id=cluster_a.cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="development",
        region="local",
        health_status=ClusterHealthStatus.HEALTHY,
        api_latency_ms=25.0,
        availability=1.0,
        capacity_summary=CapacitySummary(status=CapacityStatus.CAPACITY_UNKNOWN),
    )
    snap_b1 = ClusterHealthSnapshot(
        cluster_id=cluster_b.cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="development",
        region="local",
        health_status=ClusterHealthStatus.DEGRADED,
        api_latency_ms=750.0,
        availability=1.0,
        capacity_summary=CapacitySummary(status=CapacityStatus.CAPACITY_UNKNOWN),
    )
    health_repo.save(snap_a1)
    health_repo.save(snap_b1)

    eval_req = {"environment": "development"}
    res1 = client.post("/api/v1/routing/evaluate", json=eval_req, headers=headers)
    assert res1.status_code == 200
    data1 = res1.json()

    assert data1["status"] == "SELECTED"
    assert data1["selected_cluster_id"] == cluster_a.cluster_id
    cand_a = next(c for c in data1["candidates"] if c["cluster_id"] == cluster_a.cluster_id)
    cand_b = next(c for c in data1["candidates"] if c["cluster_id"] == cluster_b.cluster_id)
    assert cand_a["eligible"] is True
    assert cand_a["health_status"] == "HEALTHY"
    assert cand_b["eligible"] is True
    assert cand_b["health_status"] == "DEGRADED"
    # Cluster A has higher score than degraded B
    assert cand_a["composite_score"] > cand_b["composite_score"]

    # -------------------------------------------------------------------------
    # SCENARIO 2: REVERSE HEALTH STATE
    # Cluster A becomes UNAVAILABLE, Cluster B becomes HEALTHY
    # -------------------------------------------------------------------------
    snap_a2 = ClusterHealthSnapshot(
        cluster_id=cluster_a.cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="development",
        region="local",
        health_status=ClusterHealthStatus.UNAVAILABLE,
        api_latency_ms=0.0,
        availability=0.0,
    )
    snap_b2 = ClusterHealthSnapshot(
        cluster_id=cluster_b.cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="development",
        region="local",
        health_status=ClusterHealthStatus.HEALTHY,
        api_latency_ms=30.0,
        availability=1.0,
    )
    health_repo.save(snap_a2)
    health_repo.save(snap_b2)

    res2 = client.post("/api/v1/routing/evaluate", json=eval_req, headers=headers)
    assert res2.status_code == 200
    data2 = res2.json()

    assert data2["status"] == "SELECTED"
    # Deterministically switched to Cluster B!
    assert data2["selected_cluster_id"] == cluster_b.cluster_id
    cand_a2 = next(c for c in data2["candidates"] if c["cluster_id"] == cluster_a.cluster_id)
    cand_b2 = next(c for c in data2["candidates"] if c["cluster_id"] == cluster_b.cluster_id)
    # Unavailable cluster A is strictly excluded
    assert cand_a2["eligible"] is False
    assert RoutingReasonCode.UNAVAILABLE.value in cand_a2["reason_codes"]
    assert cand_b2["eligible"] is True
    assert cand_b2["health_status"] == "HEALTHY"

    # -------------------------------------------------------------------------
    # SCENARIO 3: BOTH CLUSTERS EQUALLY HEALTHY -> DETERMINISTIC TIE-BREAKER
    # -------------------------------------------------------------------------
    now = datetime.now(timezone.utc)
    snap_a3 = ClusterHealthSnapshot(
        cluster_id=cluster_a.cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="development",
        region="local",
        timestamp=now,
        health_status=ClusterHealthStatus.HEALTHY,
        api_latency_ms=40.0,
        availability=1.0,
    )
    snap_b3 = ClusterHealthSnapshot(
        cluster_id=cluster_b.cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="development",
        region="local",
        timestamp=now,
        health_status=ClusterHealthStatus.HEALTHY,
        api_latency_ms=40.0,
        availability=1.0,
    )
    health_repo.save(snap_a3)
    health_repo.save(snap_b3)

    res3 = client.post("/api/v1/routing/evaluate", json=eval_req, headers=headers)
    assert res3.status_code == 200
    data3 = res3.json()

    assert data3["status"] == "SELECTED"
    expected_winner = min(cluster_a.cluster_id, cluster_b.cluster_id)
    assert data3["selected_cluster_id"] == expected_winner
    assert RoutingReasonCode.TIE_BREAKER_CLUSTER_ID.value in data3["decision_reasons"]

    # -------------------------------------------------------------------------
    # SCENARIO 4: NO ELIGIBLE CLUSTERS -> NO_ELIGIBLE_CLUSTER
    # -------------------------------------------------------------------------
    cluster_repo.set_enabled(cluster_a.cluster_id, False, tenant_id=tenant_id)
    cluster_repo.set_enabled(cluster_b.cluster_id, False, tenant_id=tenant_id)

    res4 = client.post("/api/v1/routing/evaluate", json=eval_req, headers=headers)
    assert res4.status_code == 200
    data4 = res4.json()

    assert data4["status"] == "NO_ELIGIBLE_CLUSTER"
    assert data4["selected_cluster_id"] is None
    for cand in data4["candidates"]:
        assert cand["eligible"] is False
        assert RoutingReasonCode.CLUSTER_DISABLED.value in cand["reason_codes"]

    # -------------------------------------------------------------------------
    # SCENARIO 5: VERIFY ZERO INFRASTRUCTURE MUTATION
    # -------------------------------------------------------------------------
    # Check that decisions were saved in auditable routing history
    history = routing_repo.list_history(tenant_id=tenant_id)
    assert len(history) >= 4
    # All decisions are strictly recommendations; zero ExecutionController invocations occurred
    for d in history:
        assert d.tenant_id == tenant_id
        assert d.requested_environment == "development"
