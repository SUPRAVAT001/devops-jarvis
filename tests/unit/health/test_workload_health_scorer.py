"""
M4 Phase 3 — Unit Tests for WorkloadHealthScorer.

Tests:
- Deterministic score calculation bounded in [0.0, 1.0]
- Availability penalty
- CrashLoopBackOff penalty
- OOMKilled penalty
- Pending stuck penalty
- Restart surge penalty
- Explainability (contributing_factors list populated)
- Zero desired replicas (scaled-to-zero) handled safely
- Determinism (identical inputs yield identical score)
- No ML, no randomness, no subprocess
"""

import pytest
from jarvis.domain.health import HealthFindingKind
from jarvis.health.scorer import WorkloadHealthScorer


@pytest.fixture
def scorer():
    return WorkloadHealthScorer()


def test_perfect_health_score(scorer):
    """A workload with all replicas ready and no crashes gets 1.0."""
    score, findings = scorer.score(
        scan_id="scan-1",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="default",
        workload_name="api-gateway",
        desired_replicas=3,
        ready_replicas=3,
        available_replicas=3,
        crash_loop_pods=0,
        oom_killed_pods=0,
        pending_pods=0,
        total_restarts=0,
    )
    assert score.score == 1.0
    assert len(score.contributing_factors) == 0
    assert len(findings) == 0
    assert score.tenant_id == "tenant-alpha"
    assert score.cluster_id == "minikube"


def test_scaled_to_zero_workload(scorer):
    """Desired 0 replicas is intended scale-down, score should be 1.0."""
    score, findings = scorer.score(
        scan_id="scan-1",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="default",
        workload_name="batch-worker",
        desired_replicas=0,
        ready_replicas=0,
        available_replicas=0,
    )
    assert score.score == 1.0
    assert len(findings) == 0


def test_partial_availability_penalty_and_explainability(scorer):
    """Partial replica availability penalizes score and produces findings."""
    score, findings = scorer.score(
        scan_id="scan-2",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="checkout",
        desired_replicas=4,
        ready_replicas=2,  # 50% availability
        available_replicas=2,
    )
    assert 0.0 <= score.score < 1.0
    assert len(score.contributing_factors) >= 1
    assert any("2/4 replicas ready" in f for f in score.contributing_factors)

    avail_findings = [f for f in findings if f.kind in {HealthFindingKind.WORKLOAD_DEGRADED, HealthFindingKind.WORKLOAD_UNAVAILABLE}]
    assert len(avail_findings) == 1
    assert avail_findings[0].observed_value == 2.0
    assert avail_findings[0].threshold_value == 4.0


def test_crash_loop_backoff_penalty(scorer):
    """CrashLoopBackOff pods reduce score and generate POD_CRASH_LOOP finding."""
    score, findings = scorer.score(
        scan_id="scan-3",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="payment-service",
        desired_replicas=3,
        ready_replicas=2,
        available_replicas=2,
        crash_loop_pods=1,
    )
    assert score.score < 0.8
    assert any("CrashLoopBackOff" in f for f in score.contributing_factors)

    crash_findings = [f for f in findings if f.kind == HealthFindingKind.POD_CRASH_LOOP]
    assert len(crash_findings) == 1
    assert crash_findings[0].severity == "error"
    assert "CrashLoopBackOff" in crash_findings[0].title


def test_oom_killed_pods_penalty(scorer):
    """OOMKilled pods generate POD_OOMKILLED finding."""
    score, findings = scorer.score(
        scan_id="scan-4",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="indexer",
        desired_replicas=2,
        ready_replicas=2,
        available_replicas=2,
        oom_killed_pods=2,
    )
    assert score.score < 1.0
    assert any("OOMKilled" in f for f in score.contributing_factors)
    oom_findings = [f for f in findings if f.kind == HealthFindingKind.POD_OOMKILLED]
    assert len(oom_findings) == 1


def test_pending_pods_penalty(scorer):
    """Pending pods generate POD_PENDING_STUCK finding."""
    score, findings = scorer.score(
        scan_id="scan-5",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="db-proxy",
        desired_replicas=2,
        ready_replicas=1,
        available_replicas=1,
        pending_pods=1,
    )
    assert score.score < 1.0
    pending_findings = [f for f in findings if f.kind == HealthFindingKind.POD_PENDING_STUCK]
    assert len(pending_findings) == 1


def test_restart_surge_penalty(scorer):
    """High restart counts generate CONTAINER_RESTART_SURGE warning."""
    score, findings = scorer.score(
        scan_id="scan-6",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="logger",
        desired_replicas=1,
        ready_replicas=1,
        available_replicas=1,
        total_restarts=25,
    )
    assert score.score < 1.0
    restart_findings = [f for f in findings if f.kind == HealthFindingKind.CONTAINER_RESTART_SURGE]
    assert len(restart_findings) == 1
    assert restart_findings[0].severity == "warning"


def test_score_is_bounded_and_deterministic(scorer):
    """Score must never drop below 0.0 and must be identical on repeat evaluation."""
    kwargs = dict(
        scan_id="scan-7",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="catastrophic-service",
        desired_replicas=5,
        ready_replicas=0,
        available_replicas=0,
        crash_loop_pods=5,
        oom_killed_pods=5,
        pending_pods=5,
        total_restarts=100,
    )
    score1, findings1 = scorer.score(**kwargs)
    score2, findings2 = scorer.score(**kwargs)

    assert 0.0 <= score1.score <= 1.0
    assert score1.score == 0.0  # Fully degraded
    assert score1.score == score2.score
    assert len(findings1) == len(findings2)
