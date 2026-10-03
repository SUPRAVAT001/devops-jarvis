"""
Unit tests for Persistent Health Snapshots and Routing History.

DevOps Jarvis — M3 Phase 3A: Capabilities 4 & 15.
Tests both InMemory and Postgres implementations for tenant isolation,
append-only history, and query correctness.
"""

from datetime import datetime, timezone, timedelta
from uuid import uuid4

import pytest

from jarvis.cluster.health import (
    ClusterHealthRepository,
    InMemoryClusterHealthRepository,
    PostgresClusterHealthRepository,
)
from jarvis.cluster.routing import (
    InMemoryRoutingHistoryRepository,
    PostgresRoutingHistoryRepository,
    RoutingHistoryRepository,
)
from jarvis.domain.cluster import (
    CapacityStatus,
    CapacitySummary,
    ClusterHealthSnapshot,
    ClusterHealthStatus,
    RoutingCandidate,
    RoutingDecision,
    RoutingDecisionStatus,
    RoutingReasonCode,
)


# =========================================================================
# CAPABILITY 4: CLUSTER HEALTH REPOSITORY PERSISTENCE
# =========================================================================


@pytest.fixture(params=["in_memory", "postgres"])
def health_repo(request) -> ClusterHealthRepository:
    if request.param == "in_memory":
        return InMemoryClusterHealthRepository()
    return PostgresClusterHealthRepository()


def test_health_repository_append_only_history(health_repo: ClusterHealthRepository):
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    cluster_id = f"cluster-{uuid4().hex[:8]}"

    now = datetime.now(timezone.utc)
    s1 = ClusterHealthSnapshot(
        cluster_id=cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="development",
        region="local",
        timestamp=now - timedelta(minutes=10),
        health_status=ClusterHealthStatus.HEALTHY,
        api_latency_ms=25.0,
        availability=1.0,
        capacity_summary=CapacitySummary(status=CapacityStatus.CAPACITY_UNKNOWN),
    )
    s2 = ClusterHealthSnapshot(
        cluster_id=cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="development",
        region="local",
        timestamp=now - timedelta(minutes=5),
        health_status=ClusterHealthStatus.DEGRADED,
        api_latency_ms=650.0,
        availability=1.0,
        capacity_summary=CapacitySummary(status=CapacityStatus.CAPACITY_UNKNOWN),
    )

    health_repo.save(s1)
    health_repo.save(s2)

    # Verify both snapshots preserved (append-only, never overwritten)
    history = health_repo.get_history(tenant_id=tenant_id, cluster_id=cluster_id, limit=10)
    assert len(history) == 2
    # Newest first
    assert history[0].health_status == ClusterHealthStatus.DEGRADED
    assert history[1].health_status == ClusterHealthStatus.HEALTHY

    # Verify latest returns newest
    latest = health_repo.get_latest(tenant_id=tenant_id, cluster_id=cluster_id)
    assert latest is not None
    assert latest.health_status == ClusterHealthStatus.DEGRADED
    assert latest.api_latency_ms == 650.0


def test_health_repository_tenant_isolation(health_repo: ClusterHealthRepository):
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"
    cluster_id = f"cluster-{uuid4().hex[:8]}"

    snap_a = ClusterHealthSnapshot(
        cluster_id=cluster_id,
        tenant_id=tenant_a,
        provider="aws-eks",
        environment="production",
        region="us-east-1",
        health_status=ClusterHealthStatus.HEALTHY,
        api_latency_ms=45.0,
        availability=1.0,
    )
    health_repo.save(snap_a)

    # Tenant B query for tenant A cluster snapshot must return None / empty
    latest_b = health_repo.get_latest(tenant_id=tenant_b, cluster_id=cluster_id)
    assert latest_b is None

    history_b = health_repo.get_history(tenant_id=tenant_b, cluster_id=cluster_id)
    assert len(history_b) == 0


def test_health_repository_time_window_filtering(health_repo: ClusterHealthRepository):
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    cluster_id = f"cluster-{uuid4().hex[:8]}"

    now = datetime.now(timezone.utc)
    old_snap = ClusterHealthSnapshot(
        cluster_id=cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="staging",
        region="local",
        timestamp=now - timedelta(hours=2),
        health_status=ClusterHealthStatus.HEALTHY,
    )
    recent_snap = ClusterHealthSnapshot(
        cluster_id=cluster_id,
        tenant_id=tenant_id,
        provider="minikube",
        environment="staging",
        region="local",
        timestamp=now - timedelta(minutes=10),
        health_status=ClusterHealthStatus.HEALTHY,
    )

    health_repo.save(old_snap)
    health_repo.save(recent_snap)

    # Window covering last 30 minutes
    window_start = now - timedelta(minutes=30)
    windowed = health_repo.get_history(
        tenant_id=tenant_id,
        cluster_id=cluster_id,
        since=window_start,
    )
    assert len(windowed) == 1
    assert windowed[0].snapshot_id == recent_snap.snapshot_id


# =========================================================================
# CAPABILITY 15: ROUTING DECISION HISTORY PERSISTENCE
# =========================================================================


@pytest.fixture(params=["in_memory", "postgres"])
def history_repo(request) -> RoutingHistoryRepository:
    if request.param == "in_memory":
        return InMemoryRoutingHistoryRepository()
    return PostgresRoutingHistoryRepository()


def test_routing_history_save_and_retrieve(history_repo: RoutingHistoryRepository):
    tenant_id = f"tenant-{uuid4().hex[:8]}"
    cand1 = RoutingCandidate(
        cluster_id="cluster-dev-1",
        tenant_id=tenant_id,
        environment="development",
        region="local",
        provider="minikube",
        health_status=ClusterHealthStatus.HEALTHY,
        composite_score=0.95,
        eligible=True,
        reason_codes=[RoutingReasonCode.HEALTHY.value],
    )
    decision = RoutingDecision(
        tenant_id=tenant_id,
        requested_environment="development",
        selected_cluster_id="cluster-dev-1",
        status=RoutingDecisionStatus.SELECTED,
        candidate_cluster_ids=["cluster-dev-1"],
        candidates=[cand1],
        decision_reasons=[RoutingReasonCode.SELECTED.value, RoutingReasonCode.HEALTHY.value],
        policy_constraints={"namespace": "default"},
        metadata={"evaluated_by": "deterministic_engine"},
    )

    history_repo.save(decision)

    fetched = history_repo.get(decision.decision_id, tenant_id=tenant_id)
    assert fetched is not None
    assert fetched.decision_id == decision.decision_id
    assert fetched.selected_cluster_id == "cluster-dev-1"
    assert fetched.status == RoutingDecisionStatus.SELECTED
    assert len(fetched.candidates) == 1
    assert fetched.candidates[0].cluster_id == "cluster-dev-1"
    assert RoutingReasonCode.HEALTHY.value in fetched.decision_reasons


def test_routing_history_tenant_boundary(history_repo: RoutingHistoryRepository):
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"

    decision = RoutingDecision(
        tenant_id=tenant_a,
        requested_environment="production",
        selected_cluster_id="cluster-a-prod",
        status=RoutingDecisionStatus.SELECTED,
        candidate_cluster_ids=["cluster-a-prod"],
        decision_reasons=[RoutingReasonCode.SELECTED.value],
    )
    history_repo.save(decision)

    # Tenant B cannot access tenant A's routing decision
    fetched_b = history_repo.get(decision.decision_id, tenant_id=tenant_b)
    assert fetched_b is None

    list_b = history_repo.list_history(tenant_id=tenant_b)
    assert len(list_b) == 0
