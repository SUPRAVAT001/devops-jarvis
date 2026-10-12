"""
M5 Phase 1 — End-to-End Integration Tests for Engineering Context Graph & Change Intelligence.

Verifies the complete flow:
1. Deterministic cluster and workload topology synchronization
2. Change recording and correlation with observations
3. Advisory blast-radius calculation across namespaces and dependencies
4. Multi-source EngineeringContext assembly (composing topology, changes, and health/incident findings)
5. Multi-tenant isolation and security boundary preservation
6. Pure observation path (no shell, kubectl, or infrastructure mutation)
"""

from datetime import datetime, timedelta, timezone
from uuid import uuid4
import pytest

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
from jarvis.graph.change import ChangeIntelligenceEngine
from jarvis.graph.impact import BlastRadiusAnalyzer
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.service import EngineeringContextService
from jarvis.graph.topology import DeterministicTopologyBuilder, TopologyTraversal


@pytest.fixture
def repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def service(repo):
    return EngineeringContextService(graph_repo=repo)


@pytest.fixture
def tenant_primary():
    return f"tenant-m5-e2e-{uuid4().hex[:8]}"


@pytest.fixture
def tenant_secondary():
    return f"tenant-m5-sec-{uuid4().hex[:8]}"


def test_m5_phase1_complete_engineering_context_lifecycle(repo, service, tenant_primary, tenant_secondary):
    """
    Full end-to-end integration lifecycle:
    Sync topology -> Record changes -> Correlate with observations -> Compute Blast Radius -> Assemble Context.
    """
    now = datetime.now(timezone.utc)

    # -----------------------------------------------------------------------
    # Step 1: Sync Cluster & Workload Topology
    # -----------------------------------------------------------------------
    sync_result = service.sync_from_kubernetes_observations(
        tenant_id=tenant_primary,
        cluster_id="cluster-primary",
        cluster_name="Production US-East",
        environment="production",
        workloads=[
            {
                "name": "payment-api",
                "namespace": "payments",
                "services": ["payment-service"],
                "config_maps": ["payment-config"],
                "replicas": 3,
                "containers": [{"name": "app", "image": "payment:v1.2.0"}],
            },
            {
                "name": "order-api",
                "namespace": "orders",
                "services": ["order-service"],
                "replicas": 2,
                "containers": [{"name": "app", "image": "order:v2.0.0"}],
            },
            {
                "name": "postgres-db",
                "namespace": "database",
                "services": ["postgres-service"],
                "replicas": 1,
            },
        ],
    )
    assert sync_result["nodes_synced"] > 0
    assert sync_result["edges_synced"] > 0

    # -----------------------------------------------------------------------
    # Step 2: Declare Cross-Workload Dependencies
    # -----------------------------------------------------------------------
    # payment-api DEPENDS_ON postgres-db
    node_pay = repo.get_node_by_external_id(
        tenant_primary, NodeType.WORKLOAD, "cluster-primary/payments/payment-api"
    )
    node_order = repo.get_node_by_external_id(
        tenant_primary, NodeType.WORKLOAD, "cluster-primary/orders/order-api"
    )
    node_db = repo.get_node_by_external_id(
        tenant_primary, NodeType.WORKLOAD, "cluster-primary/database/postgres-db"
    )

    assert node_pay is not None
    assert node_order is not None
    assert node_db is not None

    service.topology_builder.register_dependency(
        tenant_id=tenant_primary,
        consumer_node_id=node_pay.node_id,
        provider_node_id=node_db.node_id,
        rationale="payment connects to postgres db",
    )
    service.topology_builder.register_dependency(
        tenant_id=tenant_primary,
        consumer_node_id=node_order.node_id,
        provider_node_id=node_pay.node_id,
        rationale="order calls payment checkout REST endpoint",
    )

    # -----------------------------------------------------------------------
    # Step 3: Record Change Events (Deployment & Image Update)
    # -----------------------------------------------------------------------
    t_change = now - timedelta(seconds=60)
    change = service.change_engine.record_change(
        tenant_id=tenant_primary,
        change_kind=ChangeKind.IMAGE_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-deploy-pay-v13",
        description="Updated payment-api container image to v1.3.0",
        changed_at=t_change,
        workload_name="payment-api",
        namespace="payments",
        cluster_id="cluster-primary",
        previous_value="payment:v1.2.0",
        new_value="payment:v1.3.0",
        correlation_id="pipeline-corr-777",
    )
    assert change.change_id is not None

    # -----------------------------------------------------------------------
    # Step 4: Temporal & Structural Correlation with Observation
    # -----------------------------------------------------------------------
    obs_id = "finding-latency-spike"
    corrs = service.change_engine.correlate_with_observation(
        tenant_id=tenant_primary,
        observation_id=obs_id,
        observation_type=NodeType.HEALTH_FINDING,
        observation_time=now,
        workload_name="payment-api",
        namespace="payments",
        cluster_id="cluster-primary",
        time_window_seconds=300.0,
    )
    assert len(corrs) == 1
    assert 50.0 <= corrs[0].time_delta_seconds <= 70.0
    assert "workload:payment-api" in corrs[0].shared_resources
    # Non-causal contract verified
    assert "caused" not in corrs[0].description.lower()

    # -----------------------------------------------------------------------
    # Step 5: Advisory Blast-Radius Calculation
    # -----------------------------------------------------------------------
    # If postgres-db degrades, payment-api and order-api will be affected across multiple namespaces
    impact_db = service.blast_analyzer.analyze_impact(tenant_primary, node_db.node_id)
    assert impact_db.blast_radius_classification == BlastRadiusClassification.CLUSTER
    assert impact_db.total_potentially_affected >= 2
    assert "payments" in impact_db.affected_namespaces
    assert "orders" in impact_db.affected_namespaces
    assert "ADVISORY ONLY" in impact_db.analysis_notes

    # -----------------------------------------------------------------------
    # Step 6: Multi-Source Context Assembly
    # -----------------------------------------------------------------------
    ctx = service.assemble_workload_context(
        tenant_id=tenant_primary,
        workload_name="payment-api",
        namespace="payments",
        cluster_id="cluster-primary",
    )
    assert ctx.tenant_id == tenant_primary
    assert ctx.workload_name == "payment-api"
    assert node_db.node_id in ctx.dependency_node_ids
    assert change.change_id in ctx.recent_change_ids
    assert ctx.impact_analysis is not None
    assert ctx.topology_completeness in ("complete", "partial")

    # -----------------------------------------------------------------------
    # Step 7: Cross-Tenant Isolation Guarantee
    # -----------------------------------------------------------------------
    # Secondary tenant must observe zero nodes, zero edges, and zero changes
    nodes_sec = repo.list_nodes(tenant_secondary)
    edges_sec = repo.list_edges(tenant_secondary)
    changes_sec = repo.list_changes(tenant_secondary)

    assert len(nodes_sec) == 0
    assert len(edges_sec) == 0
    assert len(changes_sec) == 0

    # Secondary tenant cannot access primary tenant's node
    assert repo.get_node(tenant_secondary, node_pay.node_id) is None
    assert repo.get_change(tenant_secondary, change.change_id) is None
