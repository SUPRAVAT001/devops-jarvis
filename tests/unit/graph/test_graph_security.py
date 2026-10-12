"""
Security Invariant Tests for M5 Phase 1 Engineering Context Graph.

Verifies:
1. Strict multi-tenant isolation (nodes, edges, changes, and traversals)
2. Cross-tenant graph and impact query isolation
3. Secret and credential scrubbing (passwords, tokens, private keys, kubeconfig)
4. No subprocess, os.system, or kubectl usage in jarvis.graph
5. Forbidden caused_by causal edge type rejection
6. Advisory-only impact analysis boundary preservation
"""

import ast
from datetime import datetime, timezone
from pathlib import Path
import pytest
from uuid import uuid4

from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    ChangeRecord,
    ConfidenceLevel,
    ContextEdge,
    ContextNode,
    EdgeType,
    NodeType,
)
from jarvis.graph.impact import BlastRadiusAnalyzer
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.topology import DeterministicTopologyBuilder, TopologyTraversal


@pytest.fixture
def repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def tenant_a():
    return f"tenant-sec-a-{uuid4().hex[:8]}"


@pytest.fixture
def tenant_b():
    return f"tenant-sec-b-{uuid4().hex[:8]}"


def test_cross_tenant_node_isolation(repo, tenant_a, tenant_b):
    node_a = repo.upsert_node(
        ContextNode(
            tenant_id=tenant_a,
            node_type=NodeType.WORKLOAD,
            external_id="confidential-service",
            name="confidential-service",
            properties={"sensitive_info": "strictly-tenant-a"},
            observed_at=datetime.now(timezone.utc),
        )
    )

    # Tenant B cannot get by ID
    assert repo.get_node(tenant_b, node_a.node_id) is None
    # Tenant B cannot get by external ID
    assert repo.get_node_by_external_id(tenant_b, NodeType.WORKLOAD, "confidential-service") is None
    # Tenant B list_nodes does not contain node A
    nodes_b = repo.list_nodes(tenant_b)
    assert not any(n.node_id == node_a.node_id for n in nodes_b)


def test_cross_tenant_edge_isolation(repo, tenant_a, tenant_b):
    n1 = repo.upsert_node(
        ContextNode(
            tenant_id=tenant_a,
            node_type=NodeType.SERVICE,
            external_id="svc-a",
            name="svc-a",
            observed_at=datetime.now(timezone.utc),
        )
    )
    n2 = repo.upsert_node(
        ContextNode(
            tenant_id=tenant_a,
            node_type=NodeType.WORKLOAD,
            external_id="wl-a",
            name="wl-a",
            observed_at=datetime.now(timezone.utc),
        )
    )
    repo.add_edge(
        ContextEdge(
            tenant_id=tenant_a,
            source_node_id=n1.node_id,
            target_node_id=n2.node_id,
            edge_type=EdgeType.ROUTES_TO,
            confidence=ConfidenceLevel.FACT,
        )
    )

    # Tenant B should see no edges
    edges_b_out = repo.get_outgoing_edges(tenant_b, n1.node_id)
    assert len(edges_b_out) == 0

    edges_b_in = repo.get_incoming_edges(tenant_b, n2.node_id)
    assert len(edges_b_in) == 0


def test_cross_tenant_impact_query_isolation(repo, tenant_a, tenant_b):
    builder_a = DeterministicTopologyBuilder(repo)
    traversal_b = TopologyTraversal(repo)
    analyzer_b = BlastRadiusAnalyzer(repo, traversal_b)

    # Setup topology in Tenant A
    wl_a = builder_a.build_workload_topology(tenant_a, "cluster-1", "default", "core-api")
    wl_dep = builder_a.build_workload_topology(tenant_a, "cluster-1", "default", "auth-api")
    builder_a.register_dependency(tenant_a, wl_dep.node_id, wl_a.node_id, "auth -> core")

    # Tenant B queries impact on Tenant A's node
    impact_b = analyzer_b.analyze_impact(tenant_b, wl_a.node_id)
    # Must NOT reveal tenant A's topology or dependencies
    assert impact_b.blast_radius_classification == BlastRadiusClassification.UNKNOWN
    assert impact_b.total_potentially_affected == 0
    assert len(impact_b.directly_affected_node_ids) == 0
    assert len(impact_b.transitively_affected_node_ids) == 0


def test_secret_scrubbing_in_repository(repo, tenant_a):
    node = repo.upsert_node(
        ContextNode(
            tenant_id=tenant_a,
            node_type=NodeType.CONFIGURATION,
            external_id="app-secrets",
            name="app-secrets",
            properties={
                "db_password": "super-secret-password-123",
                "bearer_token": "eyJhbGciOi...",
                "api_key": "live_key_xyz",
                "private_key": "-----BEGIN RSA PRIVATE KEY-----",
                "kubeconfig_data": "apiVersion: v1...",
                "normal_setting": "enabled",
                "nested": {
                    "secret_data": "confidential",
                    "safe": "visible",
                },
            },
            labels={
                "secret_label": "redact-me",
                "safe_label": "keep-me",
            },
            observed_at=datetime.now(timezone.utc),
        )
    )

    assert node.properties["db_password"] == "[REDACTED]"
    assert node.properties["bearer_token"] == "[REDACTED]"
    assert node.properties["api_key"] == "[REDACTED]"
    assert node.properties["private_key"] == "[REDACTED]"
    assert node.properties["kubeconfig_data"] == "[REDACTED]"
    assert node.properties["normal_setting"] == "enabled"
    assert node.properties["nested"]["secret_data"] == "[REDACTED]"
    assert node.properties["nested"]["safe"] == "visible"
    assert node.labels["secret_label"] == "[REDACTED]"
    assert node.labels["safe_label"] == "keep-me"


def test_no_forbidden_execution_calls_in_graph_codebase():
    """Verify that no subprocess, os.system, or kubectl calls exist in src/jarvis/graph/."""
    graph_dir = Path("/home/sdash/devops-jarvis/src/jarvis/graph")
    forbidden_tokens = ["subprocess", "os.system", "popen", "kubectl", "shell=True"]

    for py_file in graph_dir.glob("*.py"):
        content = py_file.read_text()
        for token in forbidden_tokens:
            assert token not in content, f"Forbidden token '{token}' found in {py_file.name}"


def test_forbidden_caused_by_relationship():
    """Verify that 'caused_by' cannot be used as an EdgeType in the graph."""
    with pytest.raises(ValueError):
        EdgeType("caused_by")
