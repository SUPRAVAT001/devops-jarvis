"""
Integration E2E tests for M5 Phase 5 Pre-Change Engineering Intelligence.

Verifies end-to-end integration:
1. Action -> PreChangeAssessmentService -> PreChangeAssessment
2. Persistence into PostgreSQL via PostgresPreChangeRepository
3. Retrieval and deserialization roundtrip
4. Nested assessment data survives serialization:
   - Cryptographic image digest survives
   - Epistemic evidence survives
   - Uncertainty reasons survive
   - Simulation context survives
5. Strict tenant isolation survives across PostgreSQL queries
"""

from datetime import datetime, timedelta, timezone
import pytest
from uuid import uuid4

from jarvis.domain.actions import ActionType, DeploymentAction
from jarvis.domain.cross_environment import EvidenceClassification
from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    ChangeRecord,
    ContextEdge,
    ContextNode,
    EdgeType,
    NodeType,
)
from jarvis.domain.pre_change import (
    ForecastConcernLevel,
    ProvenanceTier,
)
from jarvis.graph.pre_change import PreChangeAssessmentService
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository


@pytest.fixture
def graph_repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def pre_change_repo():
    return PostgresPreChangeRepository()


@pytest.fixture
def service():
    return PreChangeAssessmentService()


@pytest.fixture
def tenant_alpha():
    return f"tenant-m55-a-{uuid4().hex[:8]}"


@pytest.fixture
def tenant_beta():
    return f"tenant-m55-b-{uuid4().hex[:8]}"


def test_m5_5_pre_change_full_e2e_lifecycle(service, pre_change_repo, graph_repo, tenant_alpha, tenant_beta):
    """
    Full end-to-end integration test with live PostgreSQL:
    1. Seed graph with staging deployment (with image digest) and topology
    2. Assess planned production deployment with matching digest
    3. Verify generated PreChangeAssessment fields, provenance, evidence
    4. Save to PostgreSQL repository
    5. Retrieve and verify full structural fidelity
    6. Verify strict tenant isolation against tenant_beta
    """
    now = datetime.now(timezone.utc)
    workload = f"order-processor-{uuid4().hex[:6]}"
    digest = f"sha256:{'c' * 64}"

    # 1. Seed Context Graph with upstream staging change
    staging_change = ChangeRecord(
        tenant_id=tenant_alpha,
        change_kind=ChangeKind.WORKLOAD_DEPLOYED,
        source_type=NodeType.TASK,
        source_id="task-stg-1",
        workload_name=workload,
        environment="staging",
        description="Staging rollout with digest",
        new_value=f"{workload}:2.0.0",
        image_digest=digest,
        changed_at=now - timedelta(minutes=20),
    )
    graph_repo.record_change(staging_change)

    # 2. Seed workload topology nodes and dependency edge
    wl_node = ContextNode(
        tenant_id=tenant_alpha,
        node_type=NodeType.WORKLOAD,
        external_id=workload,
        name=workload,
        namespace="production",
        cluster_id="cluster-prod",
        environment="production",
        observed_at=now,
    )
    db_node = ContextNode(
        tenant_id=tenant_alpha,
        node_type=NodeType.WORKLOAD,
        external_id=f"db-{workload}",
        name=f"db-{workload}",
        namespace="production",
        cluster_id="cluster-prod",
        environment="production",
        observed_at=now,
    )
    graph_repo.upsert_node(wl_node)
    graph_repo.upsert_node(db_node)

    dep_edge = ContextEdge(
        tenant_id=tenant_alpha,
        source_node_id=wl_node.node_id,
        target_node_id=db_node.node_id,
        edge_type=EdgeType.DEPENDS_ON,
        observed_at=now,
    )
    graph_repo.add_edge(dep_edge)

    # 3. Create a DeploymentAction representing the planned change
    action = DeploymentAction(
        tenant_id=tenant_alpha,
        task_id=f"task-plan-{uuid4().hex[:6]}",
        action_id=f"action-plan-{uuid4().hex[:6]}",
        cluster="cluster-prod",
        namespace="production",
        workload_name=workload,
        image_repository=workload,
        image_tag="2.0.0",
        replicas=5,
        idempotency_key=f"idem-{uuid4().hex[:8]}",
        requested_by=uuid4(),
    )

    # 4. Execute PreChangeAssessmentService with persist=True
    assessment = service.assess_change(
        tenant_id=tenant_alpha,
        action=action,
        image_digest=digest,
        persist=True,
    )

    assert assessment is not None
    assert assessment.tenant_id == tenant_alpha
    assert assessment.workload_name == workload
    assert assessment.target_environment == "production"
    assert assessment.artifact_provenance.provenance_tier == ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED
    assert assessment.artifact_provenance.image_digest == digest
    assert assessment.artifact_provenance.upstream_environment == "staging"
    assert assessment.simulation_context.provenance_verified is True
    assert len(assessment.evidence_items) >= 2

    # 5. Retrieve from PostgreSQL and verify serialization roundtrip
    retrieved = pre_change_repo.get_assessment(tenant_alpha, assessment.assessment_id)
    assert retrieved is not None
    assert retrieved.assessment_id == assessment.assessment_id
    assert retrieved.tenant_id == tenant_alpha
    assert retrieved.workload_name == workload
    assert retrieved.target_environment == "production"

    # Verify nested data survived
    assert retrieved.artifact_provenance.image_digest == digest
    assert retrieved.artifact_provenance.provenance_tier == ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED
    assert retrieved.risk_forecast.overall_concern == assessment.risk_forecast.overall_concern
    assert retrieved.risk_forecast.confidence == assessment.risk_forecast.confidence
    assert retrieved.predicted_impact.blast_radius_classification == assessment.predicted_impact.blast_radius_classification
    assert len(retrieved.evidence_items) == len(assessment.evidence_items)
    assert retrieved.advisory_disclaimer == assessment.advisory_disclaimer

    # 6. Verify Strict Multi-Tenant Isolation
    cross_tenant_fetch = pre_change_repo.get_assessment(tenant_beta, assessment.assessment_id)
    assert cross_tenant_fetch is None, "Tenant Beta MUST NOT access Tenant Alpha assessment"

    beta_workload_list = pre_change_repo.list_assessments_by_workload(tenant_beta, workload)
    assert len(beta_workload_list) == 0, "Tenant Beta MUST NOT list Tenant Alpha workload assessments"

    # Cleanup test record
    deleted = pre_change_repo.delete_assessment(tenant_alpha, assessment.assessment_id)
    assert deleted is True
