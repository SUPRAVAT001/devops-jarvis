"""
Unit tests for M5 Phase 3 dependency-aware traversal and criticality detection.
"""

from uuid import uuid4
import pytest

from jarvis.domain.dependency_safety import CriticalityClassification
from jarvis.domain.graph import ConfidenceLevel, ContextEdge, ContextNode, EdgeType, NodeType
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.topology import (
    DeterministicTopologyBuilder,
    TopologyTraversal,
    classify_node_criticality,
)


@pytest.fixture
def repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def builder(repo):
    return DeterministicTopologyBuilder(repo)


@pytest.fixture
def traversal(repo):
    return TopologyTraversal(repo)


@pytest.fixture
def tenant():
    return f"tenant-m5-3-{uuid4().hex[:8]}"


def test_classify_node_criticality():
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)

    # 1. Critical by label
    node_crit = ContextNode(
        tenant_id="t1",
        node_type=NodeType.WORKLOAD,
        external_id="w1",
        name="payment-gateway",
        labels={"criticality": "critical"},
        observed_at=now,
    )
    crit, reason = classify_node_criticality(node_crit)
    assert crit == CriticalityClassification.CRITICAL
    assert "critical" in reason

    # 2. Critical by tier-0 label
    node_tier0 = ContextNode(
        tenant_id="t1",
        node_type=NodeType.WORKLOAD,
        external_id="w2",
        name="auth-service",
        labels={"tier": "tier-0"},
        observed_at=now,
    )
    crit, reason = classify_node_criticality(node_tier0)
    assert crit == CriticalityClassification.CRITICAL

    # 3. Critical by stateful property
    node_stateful = ContextNode(
        tenant_id="t1",
        node_type=NodeType.WORKLOAD,
        external_id="w3",
        name="postgres-cluster",
        properties={"is_stateful": True},
        observed_at=now,
    )
    crit, reason = classify_node_criticality(node_stateful)
    assert crit == CriticalityClassification.CRITICAL
    assert "Stateful" in reason

    # 4. Critical by production datastore role
    node_db = ContextNode(
        tenant_id="t1",
        node_type=NodeType.WORKLOAD,
        external_id="w4",
        name="order-db",
        environment="production",
        properties={"role": "database"},
        observed_at=now,
    )
    crit, reason = classify_node_criticality(node_db)
    assert crit == CriticalityClassification.CRITICAL
    assert "Production datastore" in reason

    # 5. Non-critical by label
    node_non_crit = ContextNode(
        tenant_id="t1",
        node_type=NodeType.WORKLOAD,
        external_id="w5",
        name="metrics-exporter",
        labels={"criticality": "low"},
        observed_at=now,
    )
    crit, reason = classify_node_criticality(node_non_crit)
    assert crit == CriticalityClassification.NON_CRITICAL

    # 6. Unknown by default (NEVER assume database or critical without metadata)
    node_unknown = ContextNode(
        tenant_id="t1",
        node_type=NodeType.WORKLOAD,
        external_id="w6",
        name="database-helper",  # Name has "database" but NO criticality metadata
        observed_at=now,
    )
    crit, reason = classify_node_criticality(node_unknown)
    assert crit == CriticalityClassification.UNKNOWN
    assert "No deterministic" in reason


def test_multi_hop_dependency_paths_and_bounds(builder, traversal, repo, tenant):
    # App -> Service -> Cache -> Database
    app = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="app-frontend",
    )
    svc = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="app-service",
    )
    cache = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="redis-cache",
    )
    db = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="primary-db",
        labels={"criticality": "critical"},
    )

    # Register dependencies: App -> svc -> cache -> db
    builder.register_dependency(tenant, app.node_id, svc.node_id, "app calls svc")
    builder.register_dependency(tenant, svc.node_id, cache.node_id, "svc calls cache")
    builder.register_dependency(tenant, cache.node_id, db.node_id, "cache writes db")

    # Discover upstream paths from app
    paths = traversal.find_dependency_paths(tenant, app.node_id, direction="upstream", max_depth=5)
    assert len(paths) >= 3  # app->svc, app->svc->cache, app->svc->cache->db

    longest_path = max(paths, key=len)
    assert len(longest_path) == 4
    path_node_names = [n.name for n, _ in longest_path]
    assert path_node_names == ["app-frontend", "app-service", "redis-cache", "primary-db"]

    # Verify downstream paths from db
    downstream_paths = traversal.find_dependency_paths(tenant, db.node_id, direction="downstream", max_depth=5)
    assert len(downstream_paths) >= 3

    # Test depth bounding (max_depth=1 should only find immediate dependency)
    bounded_paths = traversal.find_dependency_paths(tenant, app.node_id, direction="upstream", max_depth=1)
    assert all(len(p) <= 2 for p in bounded_paths)


def test_deterministic_ordering_and_node_limit(builder, traversal, tenant):
    root = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="orchestrator",
    )

    # Create 10 children
    for i in range(10):
        child = builder.build_workload_topology(
            tenant_id=tenant,
            cluster_id="c1",
            namespace="prod",
            workload_name=f"worker-{i:02d}",
        )
        builder.register_dependency(tenant, root.node_id, child.node_id, f"orchestrator to worker {i}")

    # Traversal with max_nodes=5
    limited = traversal.get_upstream_dependencies(tenant, root.node_id, max_depth=2, max_nodes=5)
    assert len(limited) == 5

    # Check deterministic ordering: workers are sorted by name
    names = [node.name for node, depth, rel in limited]
    assert names == sorted(names)
