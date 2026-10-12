"""
Unit tests for PostgresContextGraphRepository.

Verifies:
- Node upsert, retrieval, filtering, and deletion
- Edge creation, retrieval, and cascade deletion
- Change record creation and retrieval
- Multi-tenant isolation (Tenant A cannot see Tenant B data)
- Secret scrubbing on nodes, edges, and changes
"""

from datetime import datetime, timezone
import pytest
from uuid import uuid4

from jarvis.domain.graph import (
    ChangeKind,
    ChangeRecord,
    ConfidenceLevel,
    ContextEdge,
    ContextNode,
    EdgeType,
    NodeType,
)
from jarvis.graph.repository import PostgresContextGraphRepository


@pytest.fixture
def repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def tenant_a():
    return f"tenant-a-{uuid4().hex[:8]}"


@pytest.fixture
def tenant_b():
    return f"tenant-b-{uuid4().hex[:8]}"


def test_upsert_and_get_node(repo, tenant_a):
    node = ContextNode(
        tenant_id=tenant_a,
        node_type=NodeType.WORKLOAD,
        external_id="order-service",
        name="order-service",
        namespace="default",
        cluster_id="cluster-1",
        properties={"replicas": 3, "secret_token": "SUPER_SECRET_VALUE"},
        observed_at=datetime.now(timezone.utc),
    )

    created = repo.upsert_node(node)
    assert created.node_id == node.node_id
    assert created.tenant_id == tenant_a
    # Verify secret scrubbing
    assert created.properties["secret_token"] == "[REDACTED]"
    assert created.properties["replicas"] == 3

    fetched = repo.get_node(tenant_a, created.node_id)
    assert fetched is not None
    assert fetched.name == "order-service"
    assert fetched.properties["secret_token"] == "[REDACTED]"

    # Test update
    node_updated = ContextNode(
        tenant_id=tenant_a,
        node_type=NodeType.WORKLOAD,
        external_id="order-service",
        name="order-service-v2",
        namespace="default",
        cluster_id="cluster-1",
        properties={"replicas": 5},
        observed_at=datetime.now(timezone.utc),
    )
    updated = repo.upsert_node(node_updated)
    assert updated.name == "order-service-v2"
    assert updated.properties["replicas"] == 5


def test_tenant_isolation_nodes(repo, tenant_a, tenant_b):
    node_a = repo.upsert_node(
        ContextNode(
            tenant_id=tenant_a,
            node_type=NodeType.WORKLOAD,
            external_id="app-1",
            name="app-1",
            observed_at=datetime.now(timezone.utc),
        )
    )

    # Tenant B should NOT be able to get or list Tenant A's node
    assert repo.get_node(tenant_b, node_a.node_id) is None
    assert repo.get_node_by_external_id(tenant_b, NodeType.WORKLOAD, "app-1") is None

    nodes_b = repo.list_nodes(tenant_b)
    assert not any(n.node_id == node_a.node_id for n in nodes_b)


def test_edge_creation_and_traversal(repo, tenant_a):
    node1 = repo.upsert_node(
        ContextNode(
            tenant_id=tenant_a,
            node_type=NodeType.SERVICE,
            external_id="svc-1",
            name="svc-1",
            observed_at=datetime.now(timezone.utc),
        )
    )
    node2 = repo.upsert_node(
        ContextNode(
            tenant_id=tenant_a,
            node_type=NodeType.WORKLOAD,
            external_id="wl-1",
            name="wl-1",
            observed_at=datetime.now(timezone.utc),
        )
    )

    edge = ContextEdge(
        tenant_id=tenant_a,
        source_node_id=node1.node_id,
        target_node_id=node2.node_id,
        edge_type=EdgeType.SELECTS,
        confidence=ConfidenceLevel.FACT,
        rationale="Selector matches deployment",
    )
    created_edge = repo.add_edge(edge)
    assert created_edge.edge_id == edge.edge_id

    outgoing = repo.get_outgoing_edges(tenant_a, node1.node_id)
    assert len(outgoing) == 1
    assert outgoing[0].target_node_id == node2.node_id

    incoming = repo.get_incoming_edges(tenant_a, node2.node_id)
    assert len(incoming) == 1
    assert incoming[0].source_node_id == node1.node_id


def test_cascade_delete_node(repo, tenant_a):
    node1 = repo.upsert_node(
        ContextNode(
            tenant_id=tenant_a,
            node_type=NodeType.CLUSTER,
            external_id="cl-1",
            name="cl-1",
            observed_at=datetime.now(timezone.utc),
        )
    )
    node2 = repo.upsert_node(
        ContextNode(
            tenant_id=tenant_a,
            node_type=NodeType.NAMESPACE,
            external_id="ns-1",
            name="ns-1",
            observed_at=datetime.now(timezone.utc),
        )
    )
    repo.add_edge(
        ContextEdge(
            tenant_id=tenant_a,
            source_node_id=node1.node_id,
            target_node_id=node2.node_id,
            edge_type=EdgeType.CONTAINS,
            confidence=ConfidenceLevel.FACT,
        )
    )

    # Deleting node1 cascades and removes edge
    deleted = repo.delete_node(tenant_a, node1.node_id)
    assert deleted is True
    assert repo.get_node(tenant_a, node1.node_id) is None
    outgoing = repo.get_outgoing_edges(tenant_a, node1.node_id)
    assert len(outgoing) == 0


def test_record_and_list_changes(repo, tenant_a, tenant_b):
    ch1 = ChangeRecord(
        tenant_id=tenant_a,
        change_kind=ChangeKind.IMAGE_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-100",
        workload_name="frontend",
        description="Changed image to v2",
        previous_value="v1",
        new_value="v2",
        changed_at=datetime.now(timezone.utc),
        metadata={"api_key": "PRIVATE_SECRET_123", "author": "devops"},
    )
    persisted = repo.record_change(ch1)
    assert persisted.change_id == ch1.change_id
    assert persisted.metadata["api_key"] == "[REDACTED]"
    assert persisted.metadata["author"] == "devops"

    fetched = repo.get_change(tenant_a, persisted.change_id)
    assert fetched is not None
    assert fetched.workload_name == "frontend"

    # Tenant B isolation
    assert repo.get_change(tenant_b, persisted.change_id) is None
    changes_b = repo.list_changes(tenant_b)
    assert not any(c.change_id == persisted.change_id for c in changes_b)

    changes_a = repo.list_changes(tenant_a, workload_name="frontend")
    assert len(changes_a) >= 1


def test_record_change_with_image_digest(repo, tenant_a, tenant_b):
    digest = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
    ch = ChangeRecord(
        tenant_id=tenant_a,
        change_kind=ChangeKind.IMAGE_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-digest-test",
        workload_name="api-gateway",
        description="Updated image with immutable digest",
        new_value="api-gateway:2.4.0",
        image_digest=digest,
        changed_at=datetime.now(timezone.utc),
    )
    persisted = repo.record_change(ch)
    assert persisted.image_digest == digest

    fetched = repo.get_change(tenant_a, persisted.change_id)
    assert fetched is not None
    assert fetched.image_digest == digest

    # Tenant isolation
    assert repo.get_change(tenant_b, persisted.change_id) is None
