"""
Unit tests for DeterministicTopologyBuilder & TopologyTraversal.

Verifies:
- Deterministic cluster hierarchy construction
- Workload topology creation with services and configmaps
- Upstream dependency traversal (depends_on, configured_by, runs_on)
- Downstream dependent traversal (who is affected if this node degrades)
- Cycle safety during traversal
"""

from datetime import datetime, timezone
import pytest
from uuid import uuid4

from jarvis.domain.graph import ConfidenceLevel, NodeType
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
def tenant():
    return f"tenant-topo-{uuid4().hex[:8]}"


def test_build_cluster_hierarchy(builder, repo, tenant):
    cl_node = builder.build_cluster_hierarchy(
        tenant_id=tenant,
        cluster_id="prod-cluster",
        cluster_name="Production US-East",
        environment="production",
        namespaces=["default", "payments", "auth"],
    )
    assert cl_node.node_type == NodeType.CLUSTER
    assert cl_node.external_id == "prod-cluster"

    # Verify namespace nodes created and edges established
    ns_nodes = repo.list_nodes(tenant, node_type=NodeType.NAMESPACE)
    assert len(ns_nodes) == 3

    outgoing = repo.get_outgoing_edges(tenant, cl_node.node_id)
    assert len(outgoing) == 3


def test_build_workload_topology_with_services_and_configs(builder, repo, tenant):
    # Setup cluster and namespace first
    builder.build_cluster_hierarchy(
        tenant_id=tenant,
        cluster_id="c1",
        cluster_name="c1",
        namespaces=["prod"],
    )

    wl_node = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="checkout-api",
        labels={"app": "checkout", "env": "prod"},
        replicas=3,
        containers=[{"name": "checkout", "image": "checkout:v2.1"}],
        services=["checkout-svc"],
        config_maps=["checkout-config"],
    )
    assert wl_node.name == "checkout-api"
    assert wl_node.properties["replicas"] == 3

    # Check incoming edges to workload (Namespace CONTAINS, Service SELECTS, Service ROUTES_TO)
    incoming = repo.get_incoming_edges(tenant, wl_node.node_id)
    incoming_types = {e.edge_type.value for e in incoming}
    assert "contains" in incoming_types
    assert "selects" in incoming_types
    assert "routes_to" in incoming_types

    # Check outgoing edges from workload (Workload CONFIGURED_BY checkout-config)
    outgoing = repo.get_outgoing_edges(tenant, wl_node.node_id)
    assert any(e.edge_type.value == "configured_by" for e in outgoing)


def test_upstream_and_downstream_traversal(builder, traversal, tenant):
    # Chain: Service (svc-fe) -> Workload (frontend) -> Workload (backend) -> Workload (database)
    # Plus ConfigMap (db-config) configured_by
    fe = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="fe-app",
        services=["fe-svc"],
    )
    be = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="be-api",
    )
    db = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="db-postgres",
        config_maps=["db-conf"],
    )

    # fe-app DEPENDS_ON be-api
    builder.register_dependency(
        tenant_id=tenant,
        consumer_node_id=fe.node_id,
        provider_node_id=be.node_id,
        rationale="fe calls backend REST API",
    )
    # be-api DEPENDS_ON db-postgres
    builder.register_dependency(
        tenant_id=tenant,
        consumer_node_id=be.node_id,
        provider_node_id=db.node_id,
        rationale="backend connects to postgres",
    )

    # Upstream of fe-app should include be-api and db-postgres
    upstream_fe = traversal.get_upstream_dependencies(tenant, fe.node_id, max_depth=3)
    upstream_ids = [n.node_id for n, _depth, _rel in upstream_fe]
    assert be.node_id in upstream_ids
    assert db.node_id in upstream_ids

    # Downstream of db-postgres should include be-api and fe-app (and fe-svc)
    downstream_db = traversal.get_downstream_dependents(tenant, db.node_id, max_depth=3)
    downstream_ids = [n.node_id for n, _depth, _rel in downstream_db]
    assert be.node_id in downstream_ids
    assert fe.node_id in downstream_ids


def test_traversal_cycle_safety(builder, traversal, tenant):
    # Create circular dependency: A -> B -> C -> A
    node_a = builder.build_workload_topology(tenant, "c1", "default", "service-a")
    node_b = builder.build_workload_topology(tenant, "c1", "default", "service-b")
    node_c = builder.build_workload_topology(tenant, "c1", "default", "service-c")

    builder.register_dependency(tenant, node_a.node_id, node_b.node_id, "A -> B")
    builder.register_dependency(tenant, node_b.node_id, node_c.node_id, "B -> C")
    builder.register_dependency(tenant, node_c.node_id, node_a.node_id, "C -> A (cycle)")

    # Traversal must terminate without infinite loop
    upstream = traversal.get_upstream_dependencies(tenant, node_a.node_id, max_depth=5)
    assert len(upstream) == 2  # B and C visited once
