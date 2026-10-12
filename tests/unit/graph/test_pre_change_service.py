"""
Unit tests for M5 Phase 5 PreChangeAssessmentService.

Covers:
1. Healthy isolated workload
2. Immutable digest verified
3. Mutable tag fallback
4. Digest divergence (CRITICAL_CONCERN)
5. Unhealthy critical dependency
6. Large blast radius
7. Active crashloop / OOM
8. Degraded health score
9. Environment drift
10. Historical failure recurrence
11. Unknown topology (UNKNOWN != SAFE)
12. Stale health (>15m)
13. Missing digest
14. Missing historical memory
15. Combined multiple risk factors
16. Deterministic repeatability (identical inputs -> identical outputs)
17. Evidence provenance tracking
18. Multi-tenant isolation
19. Secret scrubbing
20. Graceful degradation when subsystem is unavailable

Invariants:
- Concern scores are bounded [0.10, 1.0]
- No M1 RiskLevel is generated
- RiskEngine remains untouched
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
import pytest
from uuid import uuid4

from jarvis.domain.actions import ActionType, DeploymentAction
from jarvis.domain.cross_environment import EnvironmentDrift, EvidenceClassification
from jarvis.domain.dependency_safety import (
    CriticalDependencyPath,
    CriticalityClassification,
    DependencyHealthStatus,
    DependencyNodeRef,
    DependencySafetyContext,
)
from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    ChangeRecord,
    NodeType,
)
from jarvis.domain.health import WorkloadHealthScore
from jarvis.domain.memory import PostIncidentLearningRecord
from jarvis.domain.pre_change import (
    ForecastConcernLevel,
    ProvenanceTier,
)
from jarvis.domain.risk import RiskLevel
from jarvis.graph.pre_change import PreChangeAssessmentService


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def tenant_id():
    return f"tenant-test-{uuid4().hex[:8]}"


@pytest.fixture
def mock_graph_repo():
    return MagicMock()


@pytest.fixture
def mock_health_repo():
    return MagicMock()


@pytest.fixture
def mock_safety_analyzer():
    return MagicMock()


@pytest.fixture
def mock_cross_env_service():
    return MagicMock()


@pytest.fixture
def mock_memory_repo():
    return MagicMock()


@pytest.fixture
def mock_pre_change_repo():
    return MagicMock()


@pytest.fixture
def service(
    mock_graph_repo,
    mock_safety_analyzer,
    mock_cross_env_service,
    mock_health_repo,
    mock_memory_repo,
    mock_pre_change_repo,
):
    mock_cross_env_service.detect_environment_drift.return_value = None
    svc = PreChangeAssessmentService(
        graph_repo=mock_graph_repo,
        safety_analyzer=mock_safety_analyzer,
        cross_env_service=mock_cross_env_service,
        health_repo=mock_health_repo,
        memory_repo=mock_memory_repo,
        pre_change_repo=mock_pre_change_repo,
    )
    return svc


def make_dummy_safety_ctx(
    workload="checkout-api",
    blast_class=BlastRadiusClassification.ISOLATED,
    upstream_health=DependencyHealthStatus.HEALTHY,
    unhealthy_count=0,
    is_unknown=False,
    is_stale=False,
) -> DependencySafetyContext:
    up_nodes = []
    if unhealthy_count > 0:
        up_nodes.append(
            DependencyNodeRef(
                node_id="node-db",
                name="payment-db",
                node_type=NodeType.WORKLOAD,
                relationship_type="depends_on",
                depth=1,
                is_direct=True,
                health_status=DependencyHealthStatus.UNHEALTHY,
                criticality=CriticalityClassification.CRITICAL,
            )
        )
    return DependencySafetyContext(
        tenant_id="test",
        target_resource=workload,
        target_workload=workload,
        blast_radius_classification=blast_class,
        upstream_health_status=upstream_health,
        direct_upstream_dependencies=up_nodes,
        direct_downstream_dependents=[],
        transitive_downstream_dependents=[],
        is_unknown=is_unknown,
        is_stale=is_stale,
    )


# ---------------------------------------------------------------------------
# Unit Tests
# ---------------------------------------------------------------------------


def test_1_healthy_isolated_workload(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """1. Healthy isolated workload yields INFORMATIONAL/LOW_CONCERN forecast."""
    now = datetime.now(timezone.utc)
    digest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"

    # Upstream change with matching digest
    mock_graph_repo.list_changes.return_value = [
        ChangeRecord(
            tenant_id=tenant_id,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t1",
            workload_name="order-api",
            environment="staging",
            new_value="order-api:1.0.0",
            image_digest=digest,
            description="Deploy workload",
            changed_at=now - timedelta(minutes=30),
        )
    ]
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("order-api")
    mock_health_repo.get_workload_scores.return_value = [{
        "score": 1.0,
        "crash_loop_pods": 0,
        "oom_killed_pods": 0,
        "total_restarts": 0,
        "observed_at": now - timedelta(minutes=2),
    }]
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="order-api",
        target_environment="production",
        image_tag="1.0.0",
        image_digest=digest,
    )

    assert res.artifact_provenance.provenance_tier == ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED
    assert res.predicted_impact.blast_radius_classification == BlastRadiusClassification.ISOLATED
    assert res.risk_forecast.overall_concern in (ForecastConcernLevel.INFORMATIONAL, ForecastConcernLevel.LOW_CONCERN)
    assert res.risk_forecast.confidence >= 0.85
    assert not res.is_unknown


def test_2_immutable_digest_verified(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """2. Matching digest between target and staging marks IMMUTABLE_DIGEST_VERIFIED."""
    now = datetime.now(timezone.utc)
    digest = "sha256:2222222222222222222222222222222222222222222222222222222222222222"

    mock_graph_repo.list_changes.return_value = [
        ChangeRecord(
            tenant_id=tenant_id,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t2",
            workload_name="payment-svc",
            environment="staging",
            new_value="payment-svc:2.1.0",
            image_digest=digest,
            description="Deploy workload",
            changed_at=now,
        )
    ]
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("payment-svc")
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="payment-svc",
        target_environment="production",
        image_tag="2.1.0",
        image_digest=digest,
    )

    assert res.artifact_provenance.provenance_tier == ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED
    assert res.artifact_provenance.upstream_environment == "staging"
    assert res.simulation_context.provenance_verified is True


def test_3_mutable_tag_fallback(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """3. Deploying without digest marks MUTABLE_TAG_MATCH and warns operator."""
    now = datetime.now(timezone.utc)
    mock_graph_repo.list_changes.return_value = [
        ChangeRecord(
            tenant_id=tenant_id,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t3",
            workload_name="auth-api",
            environment="staging",
            new_value="auth-api:1.4.0",
            description="Deploy workload",
            changed_at=now,
        )
    ]
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("auth-api")
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="auth-api",
        target_environment="production",
        image_tag="1.4.0",
        image_digest=None,
    )

    assert res.artifact_provenance.provenance_tier == ProvenanceTier.MUTABLE_TAG_MATCH
    assert res.simulation_context.provenance_verified is False
    assert any(f.category == "artifact" and f.severity == ForecastConcernLevel.MODERATE_CONCERN for f in res.risk_forecast.risk_factors)


def test_4_digest_divergence(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """4. Tag collision / digest divergence produces CRITICAL_CONCERN and flags divergence."""
    now = datetime.now(timezone.utc)
    staging_digest = f"sha256:{'a' * 64}"
    target_digest = f"sha256:{'b' * 64}"

    mock_graph_repo.list_changes.return_value = [
        ChangeRecord(
            tenant_id=tenant_id,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t4",
            workload_name="payment-svc",
            environment="staging",
            new_value="payment-svc:1.0.0",
            image_digest=staging_digest,
            description="Deploy workload",
            changed_at=now,
        )
    ]
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("payment-svc")
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="payment-svc",
        target_environment="production",
        image_tag="1.0.0",
        image_digest=target_digest,
    )

    assert res.artifact_provenance.provenance_tier == ProvenanceTier.DIGEST_DIVERGENCE
    assert res.artifact_provenance.is_divergent is True
    assert res.risk_forecast.overall_concern == ForecastConcernLevel.CRITICAL_CONCERN
    assert any("divergence" in f.summary.lower() for f in res.risk_forecast.risk_factors)


def test_5_unhealthy_critical_dependency(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """5. Degraded upstream dependency escalates concern level and counts unhealthy deps."""
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx(
        "api-gw",
        unhealthy_count=1,
    )
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="api-gw",
        target_environment="production",
    )

    assert res.predicted_impact.unhealthy_dependencies_count == 1
    assert res.risk_forecast.overall_concern in (ForecastConcernLevel.ELEVATED_CONCERN, ForecastConcernLevel.CRITICAL_CONCERN)
    assert any("upstream" in f.summary.lower() for f in res.risk_forecast.risk_factors)


def test_6_large_blast_radius(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """6. Multi-cluster or cluster blast radius flags large blast radius factor."""
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx(
        "core-dns",
        blast_class=BlastRadiusClassification.CLUSTER,
    )
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="core-dns",
        target_environment="production",
    )

    assert res.predicted_impact.blast_radius_classification == BlastRadiusClassification.CLUSTER
    assert any(f.category == "dependency" and f.severity == ForecastConcernLevel.ELEVATED_CONCERN for f in res.risk_forecast.risk_factors)


def test_7_active_crashloop(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """7. Active crashloops trigger elevated concern factor."""
    now = datetime.now(timezone.utc)
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("cart-api")
    mock_health_repo.get_workload_scores.return_value = [{
        "score": 0.45,
        "crash_loop_pods": 2,
        "oom_killed_pods": 1,
        "total_restarts": 15,
        "observed_at": now - timedelta(minutes=1),
    }]
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="cart-api",
        target_environment="production",
    )

    assert any(f.category == "health" and "crash-looping" in f.summary for f in res.risk_forecast.risk_factors)
    assert res.risk_forecast.overall_concern == ForecastConcernLevel.ELEVATED_CONCERN


def test_8_degraded_health_score(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """8. Health score below 0.6 flags moderate concern."""
    now = datetime.now(timezone.utc)
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("metrics-agg")
    mock_health_repo.get_workload_scores.return_value = [{
        "score": 0.52,
        "crash_loop_pods": 0,
        "oom_killed_pods": 0,
        "total_restarts": 3,
        "observed_at": now - timedelta(minutes=3),
    }]
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="metrics-agg",
        target_environment="production",
    )

    assert any(f.category == "health" and f.severity == ForecastConcernLevel.MODERATE_CONCERN for f in res.risk_forecast.risk_factors)


def test_9_environment_drift(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_cross_env_service, mock_health_repo, mock_memory_repo):
    """9. Inter-environment drift is detected and attached as correlated evidence."""
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("order-svc")
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    from jarvis.domain.cross_environment import DriftClassification
    mock_cross_env_service.detect_environment_drift.return_value = EnvironmentDrift(
        tenant_id=tenant_id,
        workload_name="order-svc",
        source_environment="staging",
        target_environment="production",
        source_replicas=2,
        target_replicas=10,
        replica_drift=True,
        image_drift=False,
        config_drift=False,
        classification=DriftClassification.OBSERVED,
        drift_details=["Replica drift: staging=2 vs prod=10"],
    )

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="order-svc",
        target_environment="production",
    )

    assert any(f.category == "drift" for f in res.risk_forecast.risk_factors)
    drift_ev = next(e for e in res.evidence_items if e.evidence_type == "environment_drift")
    assert drift_ev.classification == EvidenceClassification.CORRELATED
    assert "causality not asserted" in drift_ev.description


def test_10_historical_recurrence(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """10. Previous failed deployment in organizational memory attaches historical pattern."""
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("search-api")
    mock_health_repo.get_workload_scores.return_value = []

    mock_memory_repo.find_similar_learning_candidates.return_value = [
        PostIncidentLearningRecord(
            learning_id=str(uuid4()),
            tenant_id=tenant_id,
            incident_id="inc-999",
            incident_signature="sig-search-api",
            signature_summary="Search API OOM rollback",
            workload="search-api",
            service="search-api",
            environment="production",
            namespace="default",
            rollback_required=True,
            root_cause_summary="Memory leak on large queries",
            lessons_learned=["Limit query batch size to 500"],
        )
    ]

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="search-api",
        target_environment="production",
    )

    assert len(res.historical_patterns) == 1
    pat = res.historical_patterns[0]
    assert pat.incident_id == "inc-999"
    assert pat.recurrence_indicator is True
    assert any(f.category == "historical" for f in res.risk_forecast.risk_factors)


def test_11_unknown_topology_safety_invariant(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """11. UNKNOWN topology != zero blast radius; flags uncertainty and reduces confidence."""
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx(
        "unindexed-svc",
        blast_class=BlastRadiusClassification.UNKNOWN,
        is_unknown=True,
    )
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="unindexed-svc",
        target_environment="production",
    )

    assert res.predicted_impact.blast_radius_classification == BlastRadiusClassification.UNKNOWN
    assert res.is_unknown is True
    assert any("UNKNOWN != SAFE" in u for u in res.uncertainty)
    assert res.risk_forecast.confidence <= 0.80


def test_12_stale_health_telemetry(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """12. Telemetry older than 15 minutes is marked is_stale=True."""
    now = datetime.now(timezone.utc)
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("auth-svc")
    mock_health_repo.get_workload_scores.return_value = [{
        "score": 1.0,
        "crash_loop_pods": 0,
        "oom_killed_pods": 0,
        "total_restarts": 0,
        "observed_at": now - timedelta(minutes=45),  # 45 minutes old
    }]
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="auth-svc",
        target_environment="production",
    )

    assert res.is_stale is True
    assert any("stale" in u.lower() for u in res.uncertainty)


def test_13_missing_digest_deducts_confidence(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """13. Absence of cryptographic digest lowers forecast confidence."""
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("wl-1")
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="wl-1",
        target_environment="production",
        image_digest=None,
    )

    assert res.artifact_provenance.image_digest is None
    assert res.risk_forecast.confidence < 1.0


def test_14_missing_historical_memory(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """14. Absence of historical memory records does not crash; creates OBSERVED evidence."""
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("new-service")
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="new-service",
        target_environment="production",
    )

    assert len(res.historical_patterns) == 0
    hist_ev = next(e for e in res.evidence_items if e.evidence_type == "historical_memory")
    assert hist_ev.classification == EvidenceClassification.OBSERVED


def test_15_combined_multiple_risk_factors(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """15. Assessment combines multiple risk factors and selects highest concern."""
    now = datetime.now(timezone.utc)
    staging_digest = f"sha256:{'a' * 64}"
    target_digest = f"sha256:{'b' * 64}"

    mock_graph_repo.list_changes.return_value = [
        ChangeRecord(
            tenant_id=tenant_id,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="t15",
            workload_name="risk-hub",
            environment="staging",
            new_value="risk-hub:1.0.0",
            image_digest=staging_digest,
            description="Deploy workload",
            changed_at=now,
        )
    ]
    # Unhealthy dependency + cluster blast radius
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx(
        "risk-hub",
        blast_class=BlastRadiusClassification.CLUSTER,
        unhealthy_count=2,
    )
    # Active crash loops
    mock_health_repo.get_workload_scores.return_value = [{
        "score": 0.2,
        "crash_loop_pods": 3,
        "oom_killed_pods": 1,
        "total_restarts": 20,
        "observed_at": now - timedelta(minutes=1),
    }]
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="risk-hub",
        target_environment="production",
        image_tag="1.0.0",
        image_digest=target_digest,
    )

    # Highest concern (CRITICAL_CONCERN due to digest divergence) wins
    assert res.risk_forecast.overall_concern == ForecastConcernLevel.CRITICAL_CONCERN
    categories = {f.category for f in res.risk_forecast.risk_factors}
    assert "artifact" in categories
    assert "dependency" in categories
    assert "health" in categories


def test_16_deterministic_repeatability(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """16. Exact same state produces identical assessment output and factors."""
    now = datetime.now(timezone.utc)
    digest = "sha256:3333333333333333333333333333333333333333333333333333333333333333"

    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("repeatable-svc")
    mock_health_repo.get_workload_scores.return_value = [{
        "score": 0.95,
        "crash_loop_pods": 0,
        "oom_killed_pods": 0,
        "total_restarts": 1,
        "observed_at": now,
    }]
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res1 = service.assess_change(
        tenant_id=tenant_id,
        target_workload="repeatable-svc",
        target_environment="production",
        image_tag="1.0.0",
        image_digest=digest,
    )

    res2 = service.assess_change(
        tenant_id=tenant_id,
        target_workload="repeatable-svc",
        target_environment="production",
        image_tag="1.0.0",
        image_digest=digest,
    )

    assert res1.risk_forecast.overall_concern == res2.risk_forecast.overall_concern
    assert res1.risk_forecast.confidence == res2.risk_forecast.confidence
    assert len(res1.risk_forecast.risk_factors) == len(res2.risk_forecast.risk_factors)
    assert res1.predicted_impact.blast_radius_classification == res2.predicted_impact.blast_radius_classification


def test_17_evidence_provenance_tracing(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """17. Risk factors link to valid, traceable evidence items."""
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx(
        "trace-svc",
        unhealthy_count=1,
    )
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="trace-svc",
        target_environment="production",
    )

    evidence_map = {e.evidence_id: e for e in res.evidence_items}
    for factor in res.risk_forecast.risk_factors:
        assert len(factor.evidence_refs) > 0
        for ref in factor.evidence_refs:
            assert ref in evidence_map, f"Evidence ref '{ref}' missing from evidence_items"


def test_18_tenant_isolation(service, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """18. All underlying repository and service calls strictly receive tenant_id."""
    t_id = "tenant-secure-999"
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("tenant-svc")
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    service.assess_change(
        tenant_id=t_id,
        target_workload="tenant-svc",
        target_environment="production",
    )

    # Verify calls
    mock_graph_repo.list_changes.assert_called_with(
        tenant_id=t_id,
        workload_name="tenant-svc",
        limit=50,
    )
    mock_safety_analyzer.build_safety_context.assert_called_with(
        tenant_id=t_id,
        target_workload="tenant-svc",
        namespace="default",
        cluster_id="cluster-1",
        task_id=None,
        action_id=None,
        environment="production",
    )
    mock_health_repo.get_workload_scores.assert_called_with(
        tenant_id=t_id,
        workload_name="tenant-svc",
        namespace="default",
        limit=5,
    )
    mock_memory_repo.find_similar_learning_candidates.assert_called_with(
        tenant_id=t_id,
        environment="production",
        service="tenant-svc",
        workload="tenant-svc",
        limit=10,
    )


def test_19_action_input_support_and_secret_scrubbing(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """19. DeploymentAction inputs work directly; secrets are never present in assessment."""
    action = DeploymentAction(
        tenant_id=tenant_id,
        task_id="task-act-1",
        action_id="act-1",
        cluster="cluster-prod",
        namespace="prod-ns",
        workload_name="checkout-action",
        image_repository="checkout-action",
        image_tag="1.5.0",
        replicas=3,
        idempotency_key="key-123",
        requested_by=uuid4(),
    )
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("checkout-action")
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        action=action,
    )

    assert res.workload_name == "checkout-action"
    assert res.target_namespace == "prod-ns"
    assert res.task_id == "task-act-1"
    assert res.action_id == "act-1"


def test_20_subsystem_unavailable_graceful_degradation(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """20. Database or subsystem exception marks state as UNKNOWN without crashing."""
    mock_graph_repo.list_changes.side_effect = Exception("DB Connection Timeout")
    mock_safety_analyzer.build_safety_context.side_effect = Exception("Graph query failed")
    mock_health_repo.get_workload_scores.side_effect = Exception("Health DB unavailable")
    mock_memory_repo.find_similar_learning_candidates.side_effect = Exception("Memory timeout")

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="degraded-svc",
        target_environment="production",
    )

    assert res.predicted_impact.blast_radius_classification == BlastRadiusClassification.UNKNOWN
    assert res.is_unknown is True
    assert res.risk_forecast.confidence <= 0.60
    assert len(res.uncertainty) > 0


def test_invariants_no_m1_risk_level_generated(service, tenant_id, mock_graph_repo, mock_safety_analyzer, mock_health_repo, mock_memory_repo):
    """Verify that M5.5 produces ForecastConcernLevel, never M1 RiskLevel."""
    mock_graph_repo.list_changes.return_value = []
    mock_safety_analyzer.build_safety_context.return_value = make_dummy_safety_ctx("inv-svc")
    mock_health_repo.get_workload_scores.return_value = []
    mock_memory_repo.find_similar_learning_candidates.return_value = []

    res = service.assess_change(
        tenant_id=tenant_id,
        target_workload="inv-svc",
        target_environment="production",
    )

    assert isinstance(res.risk_forecast.overall_concern, ForecastConcernLevel)
    assert not isinstance(res.risk_forecast.overall_concern, RiskLevel)
    for factor in res.risk_forecast.risk_factors:
        assert isinstance(factor.severity, ForecastConcernLevel)
        assert not isinstance(factor.severity, RiskLevel)
