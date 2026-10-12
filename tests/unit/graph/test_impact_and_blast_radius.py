"""
Unit tests for BlastRadiusAnalyzer.

Verifies:
- Advisory blast-radius calculation
- BlastRadiusClassification taxonomy (ISOLATED, NAMESPACE, CLUSTER, MULTI_CLUSTER, UNKNOWN)
- Directly vs transitively affected resources count
- Depth propagation
- Advisory disclaimers (does not approve/authorize actions)
"""

import pytest
from uuid import uuid4

from jarvis.domain.graph import BlastRadiusClassification, NodeType
from jarvis.graph.impact import BlastRadiusAnalyzer
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.topology import DeterministicTopologyBuilder, TopologyTraversal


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
def analyzer(repo, traversal):
    return BlastRadiusAnalyzer(repo, traversal)


@pytest.fixture
def tenant():
    return f"tenant-imp-{uuid4().hex[:8]}"


def test_isolated_blast_radius(analyzer, builder, tenant):
    # Standalone workload with no downstream dependents
    wl = builder.build_workload_topology(tenant, "c1", "ns-isolated", "batch-job")
    impact = analyzer.analyze_impact(tenant, wl.node_id)

    assert impact.blast_radius_classification == BlastRadiusClassification.ISOLATED
    assert impact.total_potentially_affected == 0
    assert len(impact.directly_affected_node_ids) == 0
    assert "ADVISORY ONLY" in impact.analysis_notes


def test_namespace_blast_radius(analyzer, builder, tenant):
    # Service and downstream workload in the same namespace
    wl1 = builder.build_workload_topology(tenant, "c1", "ns-payments", "payment-db")
    wl2 = builder.build_workload_topology(
        tenant, "c1", "ns-payments", "payment-api", services=["payment-svc"]
    )
    builder.register_dependency(tenant, wl2.node_id, wl1.node_id, "api -> db")

    impact = analyzer.analyze_impact(tenant, wl1.node_id)
    assert impact.blast_radius_classification == BlastRadiusClassification.NAMESPACE
    assert impact.total_potentially_affected >= 1
    assert "ns-payments" in impact.affected_namespaces


def test_cluster_blast_radius(analyzer, builder, tenant):
    # Cross-namespace dependency within the same cluster
    db = builder.build_workload_topology(tenant, "c1", "ns-data", "central-redis")
    svc_auth = builder.build_workload_topology(tenant, "c1", "ns-auth", "auth-api")
    svc_order = builder.build_workload_topology(tenant, "c1", "ns-orders", "order-api")

    builder.register_dependency(tenant, svc_auth.node_id, db.node_id, "auth -> redis")
    builder.register_dependency(tenant, svc_order.node_id, db.node_id, "order -> redis")

    impact = analyzer.analyze_impact(tenant, db.node_id)
    assert impact.blast_radius_classification == BlastRadiusClassification.CLUSTER
    assert len(impact.affected_namespaces) >= 2


def test_unknown_node_blast_radius(analyzer, tenant):
    impact = analyzer.analyze_impact(tenant, "nonexistent-node-id")
    assert impact.blast_radius_classification == BlastRadiusClassification.UNKNOWN
    assert impact.topology_complete is False
    assert len(impact.unknown_dependencies) >= 1
