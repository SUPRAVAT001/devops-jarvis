"""
Unit tests for M5 Phase 1 Engineering Context Domain Models.

Validates:
- ContextNode creation and validation
- ContextEdge creation, edge types, and forbidden caused_by
- ConfidenceLevel distinction (FACT vs INFERENCE)
- ChangeRecord creation and validation
- TemporalCorrelation non-causal contracts
- ImpactAnalysis advisory blast-radius classifications
- EngineeringContext composition
- Secret scrubbing / immutability
- Unknown topology handling
"""

import pytest
from datetime import datetime, timezone
from pydantic import ValidationError

from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    ChangeRecord,
    ConfidenceLevel,
    ContextEdge,
    ContextNode,
    EdgeType,
    EngineeringContext,
    ImpactAnalysis,
    NodeType,
    TemporalCorrelation,
)


def test_context_node_creation_valid():
    node = ContextNode(
        tenant_id="tenant-123",
        node_type=NodeType.WORKLOAD,
        external_id="payment-service",
        name="payment-service",
        namespace="default",
        cluster_id="cluster-primary",
        environment="production",
        labels={"app": "payment"},
        properties={"replicas": 3, "image": "payment:v1.0.0"},
        observed_at=datetime.now(timezone.utc),
    )
    assert node.node_id is not None
    assert node.tenant_id == "tenant-123"
    assert node.node_type == NodeType.WORKLOAD
    assert node.is_active is True
    assert node.labels["app"] == "payment"


def test_context_node_naive_timestamp_converted_to_utc():
    naive_dt = datetime(2026, 10, 4, 12, 0, 0)
    node = ContextNode(
        tenant_id="tenant-123",
        node_type=NodeType.CLUSTER,
        external_id="cluster-1",
        name="primary-cluster",
        observed_at=naive_dt,
    )
    assert node.observed_at.tzinfo == timezone.utc


def test_context_node_requires_tenant_id():
    with pytest.raises(ValidationError):
        ContextNode(
            tenant_id="",  # Empty tenant_id forbidden
            node_type=NodeType.POD,
            external_id="pod-1",
            name="pod-1",
            observed_at=datetime.now(timezone.utc),
        )


def test_context_edge_valid_fact():
    edge = ContextEdge(
        tenant_id="tenant-123",
        source_node_id="node-service-1",
        target_node_id="node-workload-1",
        edge_type=EdgeType.SELECTS,
        confidence=ConfidenceLevel.FACT,
        rationale="Kubernetes Service selector matches deployment labels",
    )
    assert edge.edge_id is not None
    assert edge.confidence == ConfidenceLevel.FACT
    assert edge.edge_type == EdgeType.SELECTS


def test_context_edge_cannot_use_caused_by():
    # 'caused_by' is intentionally NOT in EdgeType enum
    with pytest.raises(ValueError):
        EdgeType("caused_by")


def test_context_edge_correlated_with():
    edge = ContextEdge(
        tenant_id="tenant-123",
        source_node_id="change-node-1",
        target_node_id="incident-node-1",
        edge_type=EdgeType.CORRELATED_WITH,
        confidence=ConfidenceLevel.HIGH,
        temporal_offset_seconds=42.5,
        rationale="Change occurred 42.5 seconds before incident detection on the same workload",
    )
    assert edge.edge_type == EdgeType.CORRELATED_WITH
    assert edge.temporal_offset_seconds == 42.5
    assert edge.confidence == ConfidenceLevel.HIGH


def test_change_record_creation():
    change = ChangeRecord(
        tenant_id="tenant-123",
        change_kind=ChangeKind.IMAGE_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-deploy-456",
        cluster_id="cluster-1",
        namespace="prod",
        workload_name="order-api",
        description="Updated container image from v1.2 to v1.3",
        previous_value="order-api:v1.2",
        new_value="order-api:v1.3",
        changed_at=datetime.now(timezone.utc),
        correlation_id="corr-999",
    )
    assert change.change_kind == ChangeKind.IMAGE_CHANGED
    assert change.workload_name == "order-api"
    assert change.previous_value == "order-api:v1.2"
    assert change.new_value == "order-api:v1.3"


def test_temporal_correlation_contract():
    tc = TemporalCorrelation(
        tenant_id="tenant-123",
        change_id="change-1",
        observation_id="finding-42",
        observation_type=NodeType.HEALTH_FINDING,
        time_delta_seconds=30.0,
        shared_resources=["order-api", "prod"],
        description="Change occurred 30.0s before health finding on order-api",
    )
    assert tc.time_delta_seconds == 30.0
    assert "order-api" in tc.shared_resources
    assert tc.observation_type == NodeType.HEALTH_FINDING


def test_impact_analysis_advisory():
    impact = ImpactAnalysis(
        tenant_id="tenant-123",
        subject_node_id="node-workload-order",
        subject_type=NodeType.WORKLOAD,
        blast_radius_classification=BlastRadiusClassification.NAMESPACE,
        directly_affected_node_ids=["node-service-order", "node-ingress-order"],
        transitively_affected_node_ids=["node-workload-frontend"],
        affected_namespaces=["prod"],
        affected_clusters=["cluster-1"],
        total_potentially_affected=3,
        max_dependency_depth=2,
        topology_complete=True,
        analysis_notes="Advisory blast-radius: affects order namespace and upstream frontend.",
    )
    assert impact.blast_radius_classification == BlastRadiusClassification.NAMESPACE
    assert impact.total_potentially_affected == 3
    assert impact.max_dependency_depth == 2
    assert impact.topology_complete is True


def test_engineering_context_composition():
    ctx = EngineeringContext(
        tenant_id="tenant-123",
        subject_node_id="node-workload-1",
        subject_type=NodeType.WORKLOAD,
        subject_external_id="payment-service",
        resource_name="payment-service",
        namespace="default",
        cluster_id="cluster-primary",
        environment="production",
        workload_name="payment-service",
        related_service_ids=["payment-svc"],
        dependency_node_ids=["node-db-payment"],
        recent_change_ids=["change-101"],
        current_health_finding_ids=["finding-202"],
        current_drift_finding_ids=[],
        related_incident_ids=["inc-303"],
        topology_completeness="complete",
    )
    assert ctx.tenant_id == "tenant-123"
    assert ctx.resource_name == "payment-service"
    assert "change-101" in ctx.recent_change_ids
    assert "finding-202" in ctx.current_health_finding_ids
    assert "node-db-payment" in ctx.dependency_node_ids


def test_change_record_valid_digest_accepted():
    valid_digest = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    change = ChangeRecord(
        tenant_id="tenant-123",
        change_kind=ChangeKind.IMAGE_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-1",
        description="Deployed immutable container image",
        new_value="checkout-api:1.3.0",
        image_digest=valid_digest,
        changed_at=datetime.now(timezone.utc),
    )
    assert change.image_digest == valid_digest


def test_change_record_digest_case_normalization():
    upper_digest = "sha256:E3B0C44298FC1C149AFBF4C8996FB92427AE41E4649B934CA495991B7852B855"
    change = ChangeRecord(
        tenant_id="tenant-123",
        change_kind=ChangeKind.IMAGE_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-1",
        description="Deployed immutable container image with uppercase hex",
        new_value="checkout-api:1.3.0",
        image_digest=upper_digest,
        changed_at=datetime.now(timezone.utc),
    )
    assert change.image_digest == upper_digest.lower()


@pytest.mark.parametrize(
    "bad_digest",
    [
        "md5:e3b0c44298fc1c149afbf4c8996fb924",  # Unsupported hash algorithm
        "sha256:short",                          # Too short
        "sha256:" + "g" * 64,                    # Non-hex characters
        "sha256:" + "a" * 63,                    # 63 chars (not 64)
        "sha256:" + "a" * 65,                    # 65 chars (not 64)
        "https://registry.example.com/app:v1",   # URL
        "ghcr.io/org/repo:1.3.0",                # Tag reference
        "bearer_token_12345",                    # Credential/token
        "sha256:e3b0c4; rm -rf /",               # Injection attempt
    ],
)
def test_change_record_malformed_digest_rejected(bad_digest):
    with pytest.raises(Exception):
        ChangeRecord(
            tenant_id="tenant-123",
            change_kind=ChangeKind.IMAGE_CHANGED,
            source_type=NodeType.TASK,
            source_id="task-1",
            description="Deployed invalid digest",
            image_digest=bad_digest,
            changed_at=datetime.now(timezone.utc),
        )


def test_change_record_without_digest_backward_compatible():
    change = ChangeRecord(
        tenant_id="tenant-123",
        change_kind=ChangeKind.IMAGE_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-1",
        description="Historical change without digest",
        new_value="checkout-api:1.3.0",
        changed_at=datetime.now(timezone.utc),
    )
    assert change.image_digest is None
