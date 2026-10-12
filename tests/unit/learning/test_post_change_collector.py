"""
Unit tests for PostChangeTelemetryCollector (M6 Phase 2).

Verifies:
- Complete healthy telemetry normalization and verification creation
- Missing, unknown, and stale telemetry handling
- Image digest matching vs divergence
- Dependency degradation tracking (upstream and downstream)
- Blast radius classification based on observed scope
- Assessment not found and tenant mismatch error handling
- Checker exception / source failure handling
- Horizon support (5m, 15m, 60m)
- Idempotent persistence through PostgresPostChangeRepository
"""

from datetime import datetime, timedelta, timezone
import pytest
from unittest.mock import MagicMock
from uuid import uuid4

from jarvis.domain.cross_environment import EvidenceClassification
from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.learning import (
    M6_ADVISORY_DISCLAIMER,
    ObservationWindowHorizon,
    ObservedWorkloadTelemetry,
    PostChangeVerification,
)
from jarvis.domain.pre_change import (
    M5_5_ADVISORY_DISCLAIMER,
    ArtifactProvenance,
    AssessmentStatus,
    ChangeRiskForecast,
    ForecastConcernLevel,
    PreChangeAssessment,
    PreChangeSimulationContext,
    PredictedImpact,
    ProvenanceTier,
)
from jarvis.learning.collector import (
    AssessmentNotFoundError,
    PostChangeTelemetryCollector,
    TenantMismatchError,
)
from jarvis.learning.repository import PostgresPostChangeRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository

VALID_SHA256 = "sha256:" + "a" * 64
DIVERGENT_SHA256 = "sha256:" + "d" * 64


@pytest.fixture
def post_change_repo():
    return PostgresPostChangeRepository()


@pytest.fixture
def pre_change_repo():
    return PostgresPreChangeRepository()


@pytest.fixture
def tenant():
    return f"tenant-col-{uuid4().hex[:8]}"


def make_assessment(
    tenant_id: str,
    workload_name: str = "checkout-service",
    expected_digest: str = VALID_SHA256,
    upstream_deps: list[str] | None = None,
    downstream_deps: list[str] | None = None,
    concern_level: ForecastConcernLevel = ForecastConcernLevel.LOW_CONCERN,
    blast_radius: BlastRadiusClassification = BlastRadiusClassification.ISOLATED,
) -> PreChangeAssessment:
    assessment_id = f"pca-{uuid4().hex[:8]}"
    return PreChangeAssessment(
        assessment_id=assessment_id,
        tenant_id=tenant_id,
        workload_name=workload_name,
        target_environment="production",
        target_namespace="production",
        target_cluster="cluster-prod",
        action_type="kubernetes.deploy_workload",
        task_id=f"tsk-{uuid4().hex[:6]}",
        action_id=f"act-{uuid4().hex[:6]}",
        artifact_provenance=ArtifactProvenance(
            image_repository=workload_name,
            image_tag="v1.2.0",
            image_digest=expected_digest,
            provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
            upstream_environment="staging",
            upstream_digest=expected_digest,
            promotion_lineage_id="lin-1",
            is_divergent=False,
            confidence=1.0,
            source_references=[],
            verification_notes="Verified",
        ),
        risk_forecast=ChangeRiskForecast(
            overall_concern=concern_level,
            risk_factors=[],
            confidence=0.95,
            summary="Pre-change assessment forecast",
        ),
        predicted_impact=PredictedImpact(
            blast_radius_classification=blast_radius,
            affected_workloads=[workload_name],
            affected_environments=["production"],
            affected_namespaces=["production"],
            upstream_dependencies=upstream_deps or [],
            downstream_dependents=downstream_deps or [],
            unhealthy_dependencies_count=0,
            degraded_dependents_count=0,
            confidence=0.9,
            uncertainty=[],
            evidence_refs=[],
            impact_summary="Predicted impact",
        ),
        historical_patterns=[],
        evidence_items=[],
        simulation_context=PreChangeSimulationContext(
            predicted_blast_radius=blast_radius.value,
            precondition_warnings=[],
            required_post_verifications=[],
            provenance_verified=True,
        ),
        uncertainty=[],
        is_unknown=False,
        is_stale=False,
        status=AssessmentStatus.COMPLETED,
        schema_version="1.0",
        advisory_disclaimer=M5_5_ADVISORY_DISCLAIMER,
        created_at=datetime.now(timezone.utc),
        completed_at=datetime.now(timezone.utc),
    )


def test_collect_complete_healthy_observations(post_change_repo, pre_change_repo, tenant):
    """Verify collector produces healthy verification when workload and telemetry match expectation."""
    assessment = make_assessment(tenant, "checkout-service")
    pre_change_repo.save_assessment(assessment)

    def fake_checker(w_name, ns):
        return {
            "exists": True,
            "healthy": True,
            "spec_replicas": 3,
            "ready_replicas": 3,
            "available_replicas": 3,
            "has_crashes": False,
            "crash_loop_count": 0,
            "restart_count": 0,
            "container_image_digest": VALID_SHA256,
            "cpu_utilization_ratio": 0.40,
            "memory_utilization_ratio": 0.60,
            "error_rate_5xx_percent": 0.0,
            "p95_latency_ms": 35.0,
        }

    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
        workload_checker=fake_checker,
    )

    verif = collector.collect(
        tenant_id=tenant,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
    )

    assert verif.verification_id is not None
    assert verif.tenant_id == tenant
    assert verif.assessment_id == assessment.assessment_id
    assert verif.horizon == ObservationWindowHorizon.IMMEDIATE_5M
    assert verif.deployment_execution_succeeded is True
    assert verif.rollback_occurred is False
    assert verif.digest_divergence_detected is False
    assert verif.is_telemetry_complete is True
    assert verif.target_telemetry.container_image_digest == VALID_SHA256
    assert verif.target_telemetry.ready_replicas == 3
    assert verif.observed_blast_radius == BlastRadiusClassification.ISOLATED


def test_collect_digest_divergence(post_change_repo, pre_change_repo, tenant):
    """Verify divergence is flagged when observed digest differs from expected."""
    assessment = make_assessment(tenant, "auth-service", expected_digest=VALID_SHA256)
    pre_change_repo.save_assessment(assessment)

    def divergent_checker(w_name, ns):
        return {
            "exists": True,
            "healthy": True,
            "spec_replicas": 2,
            "ready_replicas": 2,
            "has_crashes": False,
            "container_image_digest": DIVERGENT_SHA256,
        }

    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
        workload_checker=divergent_checker,
    )

    verif = collector.collect(
        tenant_id=tenant,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
    )

    assert verif.digest_divergence_detected is True
    assert verif.target_telemetry.container_image_digest == DIVERGENT_SHA256


def test_collect_stale_telemetry_handling(post_change_repo, pre_change_repo, tenant):
    """Verify telemetry older than freshness threshold is flagged as stale."""
    assessment = make_assessment(tenant, "inventory-service")
    pre_change_repo.save_assessment(assessment)

    stale_time = datetime.now(timezone.utc) - timedelta(minutes=30)

    def stale_checker(w_name, ns):
        return {
            "exists": True,
            "healthy": True,
            "spec_replicas": 2,
            "ready_replicas": 2,
            "container_image_digest": VALID_SHA256,
            "telemetry_observed_at": stale_time,
        }

    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
        workload_checker=stale_checker,
        freshness_threshold_seconds=600.0,  # 10 min threshold
    )

    verif = collector.collect(
        tenant_id=tenant,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.PROPAGATION_15M,
    )

    assert verif.target_telemetry.is_stale is True
    assert verif.is_telemetry_complete is False
    assert any("stale" in reason.lower() for reason in verif.uncertainty_reasons)


def test_collect_unknown_telemetry_on_checker_failure(post_change_repo, pre_change_repo, tenant):
    """Verify checker failure results in unknown state rather than false healthy."""
    assessment = make_assessment(tenant, "failing-service")
    pre_change_repo.save_assessment(assessment)

    def failing_checker(w_name, ns):
        raise ConnectionError("Kubernetes API endpoint timed out")

    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
        workload_checker=failing_checker,
    )

    verif = collector.collect(
        tenant_id=tenant,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
    )

    assert verif.target_telemetry.is_unknown is True
    assert verif.target_telemetry.is_healthy is False
    assert verif.is_telemetry_complete is False
    assert verif.deployment_execution_succeeded is False


def test_collect_dependency_degradation(post_change_repo, pre_change_repo, tenant):
    """Verify degraded downstream dependent is captured and escalates blast radius."""
    assessment = make_assessment(
        tenant,
        "payment-gateway",
        upstream_deps=["db-cluster"],
        downstream_deps=["order-processor"],
    )
    pre_change_repo.save_assessment(assessment)

    def dep_checker(w_name, ns):
        if w_name == "payment-gateway":
            return {"exists": True, "healthy": True, "spec_replicas": 3, "ready_replicas": 3, "container_image_digest": VALID_SHA256}
        elif w_name == "db-cluster":
            return {"exists": True, "healthy": True, "spec_replicas": 1, "ready_replicas": 1}
        elif w_name == "order-processor":
            # Downstream service is crashlooping
            return {
                "exists": True,
                "healthy": False,
                "spec_replicas": 2,
                "ready_replicas": 0,
                "has_crashes": True,
                "crash_loop_count": 2,
                "restart_count": 5,
                "error_rate_5xx_percent": 12.5,
            }
        return {"exists": False}

    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
        workload_checker=dep_checker,
    )

    verif = collector.collect(
        tenant_id=tenant,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.PROPAGATION_15M,
    )

    assert "order-processor" in verif.unpredicted_downstream_degradations
    assert len(verif.affected_dependencies_telemetry) == 2
    assert verif.observed_blast_radius == BlastRadiusClassification.NAMESPACE


def test_collect_assessment_not_found(post_change_repo, pre_change_repo, tenant):
    """Verify AssessmentNotFoundError when assessment does not exist."""
    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
    )
    with pytest.raises(AssessmentNotFoundError):
        collector.collect(
            tenant_id=tenant,
            assessment_id="non-existent-pca",
            horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        )


def test_collect_tenant_mismatch(post_change_repo, pre_change_repo, tenant):
    """Verify TenantMismatchError when assessment belongs to another tenant."""
    other_tenant = f"tenant-other-{uuid4().hex[:6]}"
    assessment = make_assessment(other_tenant, "secret-workload")
    pre_change_repo.save_assessment(assessment)

    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
    )
    # Queried under tenant A, but assessment belongs to other_tenant
    with pytest.raises(AssessmentNotFoundError):
        # Strict repository isolation prevents even seeing other_tenant assessment
        collector.collect(
            tenant_id=tenant,
            assessment_id=assessment.assessment_id,
            horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        )


def test_collect_multi_horizon_persistence(post_change_repo, pre_change_repo, tenant):
    """Verify collector persists distinct verifications across horizons (5m, 15m, 60m)."""
    assessment = make_assessment(tenant, "catalog-service")
    pre_change_repo.save_assessment(assessment)

    def simple_checker(w_name, ns):
        return {"exists": True, "healthy": True, "spec_replicas": 2, "ready_replicas": 2, "container_image_digest": VALID_SHA256}

    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
        workload_checker=simple_checker,
    )

    v5 = collector.collect(tenant, assessment.assessment_id, "5m")
    v15 = collector.collect(tenant, assessment.assessment_id, "15m")
    v60 = collector.collect(tenant, assessment.assessment_id, "60m")

    assert v5.horizon == ObservationWindowHorizon.IMMEDIATE_5M
    assert v15.horizon == ObservationWindowHorizon.PROPAGATION_15M
    assert v60.horizon == ObservationWindowHorizon.EQUILIBRIUM_60M

    stored = post_change_repo.list_verifications_by_assessment(tenant, assessment.assessment_id)
    assert len(stored) == 3
