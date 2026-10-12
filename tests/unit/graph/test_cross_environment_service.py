"""
Unit tests for CrossEnvironmentIntelligenceService (M5 Phase 4).
"""

from datetime import datetime, timedelta, timezone
from uuid import uuid4
import pytest

from jarvis.domain.cross_environment import (
    DriftClassification,
    LineageRelationType,
)
from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    ChangeRecord,
    ContextNode,
    NodeType,
)
from jarvis.domain.health import WorkloadHealthScore
from jarvis.graph.cross_environment import CrossEnvironmentIntelligenceService
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.health.repository import HealthIntelligenceRepository


@pytest.fixture
def graph_repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def health_repo():
    return HealthIntelligenceRepository()


@pytest.fixture
def service(graph_repo, health_repo):
    return CrossEnvironmentIntelligenceService(graph_repo=graph_repo, health_repo=health_repo)


@pytest.fixture
def tenant():
    return f"tenant-cross-{uuid4().hex[:8]}"


def test_detect_lineage_sequential_promotion(service, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    t_dev = now - timedelta(hours=3)
    t_stg = now - timedelta(hours=2)
    t_prd = now - timedelta(hours=1)

    # DEV deployment
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-dev-1",
            workload_name="order-api",
            environment="development",
            description="Deployed order-api v2.0.0 to development",
            new_value="order-api:v2.0.0",
            metadata={"version": "v2.0.0", "image_tag": "v2.0.0"},
            changed_at=t_dev,
            correlation_id="pipe-123",
        )
    )

    # STAGING deployment
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-stg-1",
            workload_name="order-api",
            environment="staging",
            description="Promoted order-api v2.0.0 to staging",
            new_value="order-api:v2.0.0",
            metadata={"version": "v2.0.0", "image_tag": "v2.0.0"},
            changed_at=t_stg,
            correlation_id="pipe-123",
        )
    )

    # PRODUCTION deployment
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-prd-1",
            workload_name="order-api",
            environment="production",
            description="Promoted order-api v2.0.0 to production",
            new_value="order-api:v2.0.0",
            metadata={"version": "v2.0.0", "image_tag": "v2.0.0"},
            changed_at=t_prd,
            correlation_id="pipe-123",
        )
    )

    lineages = service.detect_lineage(tenant, "order-api")
    assert len(lineages) >= 2

    # Check staging -> production
    stg_to_prod = next(
        (l for l in lineages if l.source_environment == "staging" and l.target_environment == "production"),
        None,
    )
    assert stg_to_prod is not None
    assert stg_to_prod.is_promotion is True
    assert stg_to_prod.relationship_type == LineageRelationType.PROMOTION
    assert stg_to_prod.confidence >= 0.85
    assert any(e.evidence_type == "matching_image_tag" for e in stg_to_prod.evidence)
    assert any(e.evidence_type == "pipeline_correlation_id" for e in stg_to_prod.evidence)


def test_detect_lineage_divergent_version(service, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    # Staging has v2.1.0, Prod has v2.0.0
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-stg-2",
            workload_name="cart-svc",
            environment="staging",
            description="Deployed cart-svc v2.1.0 to staging",
            new_value="cart-svc:v2.1.0",
            metadata={"version": "v2.1.0"},
            changed_at=now - timedelta(hours=2),
        )
    )
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-prd-2",
            workload_name="cart-svc",
            environment="production",
            description="Deployed cart-svc v2.0.0 to production",
            new_value="cart-svc:v2.0.0",
            metadata={"version": "v2.0.0"},
            changed_at=now - timedelta(hours=1),
        )
    )

    lineages = service.detect_lineage(tenant, "cart-svc")
    assert len(lineages) == 1
    assert lineages[0].is_promotion is False
    assert lineages[0].relationship_type == LineageRelationType.DRIFTED_VERSION
    assert lineages[0].source_version == "v2.1.0"
    assert lineages[0].target_version == "v2.0.0"


def test_correlate_cross_environment_events(service, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    t_change = now - timedelta(minutes=25)

    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.CONFIGURATION_CHANGED,
            source_type=NodeType.TASK,
            source_id="task-cfg-1",
            workload_name="payment-gateway",
            environment="staging",
            description="Updated timeout config in staging",
            changed_at=t_change,
        )
    )

    corrs = service.correlate_cross_environment_events(
        tenant_id=tenant,
        observation_id="inc-999",
        observation_type="incident",
        observation_time=now,
        target_workload="payment-gateway",
        target_environment="production",
        time_window_seconds=3600.0,
    )

    assert len(corrs) == 1
    corr = corrs[0]
    assert corr.source_environment == "staging"
    assert corr.target_environment == "production"
    assert "Temporal correlation only — causality not asserted" in corr.description
    assert corr.evidence_strength >= 0.70
    assert corr.time_delta_seconds == pytest.approx(1500.0, abs=5.0)


def test_correlate_cross_environment_window_boundary(service, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    old_time = now - timedelta(hours=5)

    # Change 5 hours ago
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-old",
            workload_name="user-svc",
            environment="staging",
            description="Old deployment",
            changed_at=old_time,
        )
    )

    # Window of 1 hour -> should NOT correlate
    corrs = service.correlate_cross_environment_events(
        tenant_id=tenant,
        observation_id="inc-old",
        observation_type="incident",
        observation_time=now,
        target_workload="user-svc",
        target_environment="production",
        time_window_seconds=3600.0,
    )
    assert len(corrs) == 0


def test_detect_environment_drift(service, graph_repo, tenant):
    now = datetime.now(timezone.utc)

    # Create staging node
    graph_repo.upsert_node(
        ContextNode(
            tenant_id=tenant,
            node_type=NodeType.WORKLOAD,
            external_id="c1/staging/auth-svc",
            name="auth-svc",
            environment="staging",
            cluster_id="c1",
            namespace="staging",
            properties={"image": "auth-svc:v2.0.0", "replicas": 2},
            observed_at=now,
        )
    )

    # Create production node
    graph_repo.upsert_node(
        ContextNode(
            tenant_id=tenant,
            node_type=NodeType.WORKLOAD,
            external_id="c1/production/auth-svc",
            name="auth-svc",
            environment="production",
            cluster_id="c1",
            namespace="production",
            properties={"image": "auth-svc:v1.9.0", "replicas": 5},
            observed_at=now,
        )
    )

    drift = service.detect_environment_drift(tenant, "auth-svc", source_env="staging", target_env="production")
    assert drift.image_drift is True
    assert drift.replica_drift is True
    assert drift.source_image == "auth-svc:v2.0.0"
    assert drift.target_image == "auth-svc:v1.9.0"
    assert drift.source_replicas == 2
    assert drift.target_replicas == 5
    assert drift.classification == DriftClassification.OBSERVED
    assert len(drift.drift_details) == 2


def test_detect_environment_drift_missing_topology_is_unknown(service, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    # Staging node only
    graph_repo.upsert_node(
        ContextNode(
            tenant_id=tenant,
            node_type=NodeType.WORKLOAD,
            external_id="c1/staging/isolated-svc",
            name="isolated-svc",
            environment="staging",
            observed_at=now,
        )
    )

    drift = service.detect_environment_drift(tenant, "isolated-svc", source_env="staging", target_env="production")
    assert drift.is_unknown is True
    assert drift.classification == DriftClassification.UNKNOWN
    assert any("production" in d for d in drift.drift_details)


def test_forecast_change_impact(service, graph_repo, health_repo, tenant):
    now = datetime.now(timezone.utc)

    # Production workload exists
    graph_repo.upsert_node(
        ContextNode(
            tenant_id=tenant,
            node_type=NodeType.WORKLOAD,
            external_id="c1/production/checkout-svc",
            name="checkout-svc",
            environment="production",
            cluster_id="c1",
            namespace="production",
            observed_at=now,
        )
    )

    # Staging change
    ch = graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-stg-promo",
            workload_name="checkout-svc",
            environment="staging",
            description="Staging canary deployment",
            metadata={"version": "v3.0.0"},
            changed_at=now,
        )
    )

    # Record healthy staging score
    health_repo.save_workload_score(
        WorkloadHealthScore(
            tenant_id=tenant,
            cluster_id="c1",
            namespace="staging",
            workload_name="checkout-svc",
            score=0.95,
            observed_at=now,
        )
    )

    forecast = service.forecast_change_impact(tenant, ch.change_id, target_environment="production")
    assert forecast.source_workload == "checkout-svc"
    assert "checkout-svc" in forecast.related_production_workloads
    assert forecast.recent_source_health == "HEALTHY"
    assert "ADVISORY ONLY" in forecast.advisory_disclaimer
    assert forecast.confidence >= 0.80


def test_tenant_isolation_cross_environment(service, graph_repo):
    now = datetime.now(timezone.utc)
    tenant_a = f"tenant-a-{uuid4().hex[:6]}"
    tenant_b = f"tenant-b-{uuid4().hex[:6]}"

    # Tenant B has private change
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant_b,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="b-task",
            workload_name="shared-name",
            environment="staging",
            description="Confidential update",
            changed_at=now,
        )
    )

    # Tenant A asks for lineage of shared-name
    lineages = service.detect_lineage(tenant_a, "shared-name")
    assert len(lineages) == 0

    corrs = service.correlate_cross_environment_events(
        tenant_id=tenant_a,
        observation_id="inc-a",
        observation_type="incident",
        observation_time=now,
        target_workload="shared-name",
    )
    assert len(corrs) == 0


def test_detect_lineage_same_digest_strong_evidence(service, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    t_dev = now - timedelta(hours=2)
    t_stg = now - timedelta(hours=1)
    digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-dev-d1",
            workload_name="auth-api",
            environment="development",
            description="Deployed auth-api to dev",
            new_value="auth-api:1.3.0",
            image_digest=digest,
            metadata={"version": "1.3.0"},
            changed_at=t_dev,
        )
    )
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-stg-d1",
            workload_name="auth-api",
            environment="staging",
            description="Deployed auth-api to staging",
            new_value="auth-api:1.3.0",
            image_digest=digest,
            metadata={"version": "1.3.0"},
            changed_at=t_stg,
        )
    )

    lineages = service.detect_lineage(tenant, "auth-api")
    assert len(lineages) >= 1
    lin = lineages[0]
    assert lin.is_promotion is True
    assert lin.confidence == 0.90  # Tier 1: Strong artifact identity
    assert lin.source_digest == digest
    assert lin.target_digest == digest
    assert any(e.evidence_type == "matching_image_digest" for e in lin.evidence)
    assert any(e.evidence_type == "matching_image_tag" for e in lin.evidence)
    assert "Verified cryptographic artifact promotion" in lin.lineage_notes


def test_detect_lineage_same_digest_matching_correlation_strongest(service, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    t_dev = now - timedelta(hours=2)
    t_stg = now - timedelta(hours=1)
    digest = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-dev-c1",
            workload_name="payment-api",
            environment="development",
            description="Deployed payment-api to dev",
            new_value="payment-api:1.3.0",
            image_digest=digest,
            correlation_id="pipeline-release-99",
            changed_at=t_dev,
        )
    )
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-stg-c1",
            workload_name="payment-api",
            environment="staging",
            description="Promoted payment-api to staging",
            new_value="payment-api:1.3.0",
            image_digest=digest,
            correlation_id="pipeline-release-99",
            changed_at=t_stg,
        )
    )

    lineages = service.detect_lineage(tenant, "payment-api")
    assert len(lineages) >= 1
    lin = lineages[0]
    assert lin.is_promotion is True
    assert lin.confidence == 0.98  # Tier 2: Strongest promotion evidence
    assert any(e.evidence_type == "matching_image_digest" for e in lin.evidence)
    assert any(e.evidence_type == "pipeline_correlation_id" for e in lin.evidence)


def test_detect_lineage_same_tag_different_digest_divergence(service, graph_repo, tenant):
    """
    Critical GAP-4 test: DEV and PRODUCTION share tag 1.3.0, but have different
    immutable cryptographic image digests.
    System must distinguish them as different artifacts and NOT claim promotion.
    """
    now = datetime.now(timezone.utc)
    t_dev = now - timedelta(hours=3)
    t_prd = now - timedelta(hours=1)
    digest_a = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    digest_b = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-dev-div",
            workload_name="checkout-svc",
            environment="development",
            description="Dev deployment 1.3.0",
            new_value="checkout-svc:1.3.0",
            image_digest=digest_a,
            metadata={"version": "1.3.0"},
            changed_at=t_dev,
        )
    )
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-prd-div",
            workload_name="checkout-svc",
            environment="production",
            description="Production deployment 1.3.0 with different build digest",
            new_value="checkout-svc:1.3.0",
            image_digest=digest_b,
            metadata={"version": "1.3.0"},
            changed_at=t_prd,
        )
    )

    lineages = service.detect_lineage(tenant, "checkout-svc")
    assert len(lineages) >= 1
    lin = lineages[0]
    # Critical invariant: NOT a promotion!
    assert lin.is_promotion is False
    assert lin.relationship_type == LineageRelationType.DRIFTED_VERSION
    assert lin.confidence == 0.95
    assert lin.source_digest == digest_a
    assert lin.target_digest == digest_b
    assert any(e.evidence_type == "digest_divergence" for e in lin.evidence)
    assert not any(e.evidence_type == "matching_image_digest" for e in lin.evidence)
    assert "Divergent immutable artifact identity" in lin.lineage_notes


def test_detect_lineage_same_tag_without_digest_weaker_evidence(service, graph_repo, tenant):
    """Historical records without digest fall back to weaker tag-based heuristic."""
    now = datetime.now(timezone.utc)
    t_dev = now - timedelta(hours=2)
    t_stg = now - timedelta(hours=1)

    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-dev-nodig",
            workload_name="legacy-svc",
            environment="development",
            description="Legacy deploy",
            new_value="legacy-svc:1.1.0",
            image_digest=None,
            metadata={"version": "1.1.0"},
            changed_at=t_dev,
        )
    )
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-stg-nodig",
            workload_name="legacy-svc",
            environment="staging",
            description="Legacy promote",
            new_value="legacy-svc:1.1.0",
            image_digest=None,
            metadata={"version": "1.1.0"},
            changed_at=t_stg,
        )
    )

    lineages = service.detect_lineage(tenant, "legacy-svc")
    assert len(lineages) >= 1
    lin = lineages[0]
    assert lin.is_promotion is True
    # Confidence is 0.70 without correlation, weaker than 0.90 for digest
    assert lin.confidence == 0.70
    assert lin.source_digest is None
    assert lin.target_digest is None
    assert any(e.evidence_type == "matching_image_tag" for e in lin.evidence)
    assert not any(e.evidence_type == "matching_image_digest" for e in lin.evidence)


def test_detect_lineage_missing_digest_does_not_fabricate(service, graph_repo, tenant):
    now = datetime.now(timezone.utc)
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t-nofab-1",
            workload_name="plain-workload",
            environment="development",
            description="Deploy without digest",
            new_value="plain-workload:v1",
            image_digest=None,
            changed_at=now - timedelta(minutes=10),
        )
    )
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t-nofab-2",
            workload_name="plain-workload",
            environment="staging",
            description="Deploy without digest",
            new_value="plain-workload:v1",
            image_digest=None,
            changed_at=now,
        )
    )
    lineages = service.detect_lineage(tenant, "plain-workload")
    assert len(lineages) >= 1
    assert lineages[0].source_digest is None
    assert lineages[0].target_digest is None


def test_tenant_isolation_with_digests(service, graph_repo):
    now = datetime.now(timezone.utc)
    t_a = f"tenant-iso-a-{uuid4().hex[:6]}"
    t_b = f"tenant-iso-b-{uuid4().hex[:6]}"
    digest = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

    # Tenant A dev change
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=t_a,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t-a-1",
            workload_name="common-svc",
            environment="development",
            description="Tenant A deploy",
            image_digest=digest,
            changed_at=now - timedelta(hours=2),
        )
    )
    # Tenant B staging change with identical digest
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=t_b,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t-b-1",
            workload_name="common-svc",
            environment="staging",
            description="Tenant B deploy",
            image_digest=digest,
            changed_at=now - timedelta(hours=1),
        )
    )

    # Tenant A asks for lineage — must NOT see tenant B's change
    lineages_a = service.detect_lineage(t_a, "common-svc")
    assert len(lineages_a) == 0

    # Tenant B asks for lineage — must NOT see tenant A's change
    lineages_b = service.detect_lineage(t_b, "common-svc")
    assert len(lineages_b) == 0
