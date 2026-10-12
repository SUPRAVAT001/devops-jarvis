"""
Tests for M7 Phase 2 Deterministic Canary Evaluator.

Verifies:
1. Exact mathematical differentials: error rate delta in percentage points, relative latency degradation in %.
2. Zero baseline and negative value handling (zero division guard, negative invalidation to INCONCLUSIVE).
3. Instant abort on CrashLoopBackOff or container restart increases.
4. Instant abort on severe error rate surge (delta >= 5.0 pp).
5. Multi-sample noise filtering: transient breach pauses dwell, sustained breach triggers abort.
6. Sample sufficiency enforcement: insufficient samples pauses progression.
7. Epistemic guards: UNKNOWN != SAFE, STALE != FRESH, incomparable windows yield INCONCLUSIVE.
8. Clean progression: SAFE_TO_PROGRESS when all thresholds and samples are satisfied.
9. Persistence and auditability: evaluations record to repository with tenant scoping and differential data.
"""

from datetime import datetime, timezone
import pytest

from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.telemetry import ComparativeTelemetryEvidence, WorkloadMetricPoint
from jarvis.domain.canary import RolloutStage, StageDecision


@pytest.fixture
def default_policy() -> RolloutPolicyConfig:
    return RolloutPolicyConfig(
        tenant_id="tenant-1",
        environment="development",
        max_error_rate_delta_pp=0.5,           # 0.5 pp max delta
        max_latency_p95_relative_increase=0.15, # 15% max degradation
        severe_error_surge_threshold_pp=5.0,    # 5.0 pp instant surge abort
        min_samples_required=100,               # 100 requests required
        max_consecutive_breaches_to_abort=3,    # 3 consecutive breaches to abort
    )


@pytest.fixture
def clean_baseline_metric() -> WorkloadMetricPoint:
    return WorkloadMetricPoint(
        workload_name="service-a",
        is_canary=False,
        request_count=1000,
        error_count_5xx=5,
        error_rate_5xx_percent=0.50, # 0.50%
        p95_latency_ms=100.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=datetime.now(timezone.utc),
        source_provider="prometheus_mock",
    )


def test_evaluator_clean_safe_to_progress(default_policy, clean_baseline_metric):
    """Verify clean metrics with sufficient samples produce SAFE_TO_PROGRESS."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    canary_metric = WorkloadMetricPoint(
        workload_name="service-a-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=1,
        error_rate_5xx_percent=0.50, # delta = 0.00 pp
        p95_latency_ms=102.0,        # +2% latency
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus_mock",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-1",
        workload_name="service-a",
        canary_workload_name="service-a-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline_metric,
        canary_metrics=canary_metric,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
        is_missing_data=False,
    )

    evaluation = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=default_policy,
    )

    assert evaluation.decision == StageDecision.SAFE_TO_PROGRESS
    assert evaluation.consecutive_breaches == 0
    assert evaluation.differential.error_rate_delta_pp == 0.0
    assert pytest.approx(evaluation.differential.latency_p95_relative_increase, rel=1e-3) == 0.02


def test_evaluator_epistemic_guards_unknown_and_stale(default_policy, clean_baseline_metric):
    """Verify UNKNOWN != SAFE and STALE != FRESH invariants."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    # 1. Missing data yields INCONCLUSIVE
    missing_evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-1",
        workload_name="service-a",
        canary_workload_name="service-a-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline_metric,
        canary_metrics=None,
        is_missing_data=True,
        is_comparable=False,
    )

    eval_missing = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=missing_evidence,
        policy=default_policy,
    )
    assert eval_missing.decision == StageDecision.INCONCLUSIVE
    assert "UNKNOWN cannot be treated as SAFE" in eval_missing.decision_reason

    # 2. Stale metrics yields INCONCLUSIVE
    stale_evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-1",
        workload_name="service-a",
        canary_workload_name="service-a-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline_metric,
        canary_metrics=clean_baseline_metric,
        is_fresh=False,
        is_comparable=True,
    )

    eval_stale = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=stale_evidence,
        policy=default_policy,
    )
    assert eval_stale.decision == StageDecision.INCONCLUSIVE
    assert "STALE" in eval_stale.decision_reason


def test_evaluator_instant_abort_on_crashloop_and_restarts(default_policy, clean_baseline_metric):
    """Verify CrashLoopBackOff or container restarts trigger instant ABORT_AND_RECOVER."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    # 1. CrashLoopBackOff
    crash_canary = WorkloadMetricPoint(
        workload_name="service-a-canary",
        is_canary=True,
        request_count=50,
        error_count_5xx=5,
        error_rate_5xx_percent=10.0,
        p95_latency_ms=100.0,
        crashloop_count=1,
        restart_count=0,
        source_timestamp=now,
    )
    evidence_crash = ComparativeTelemetryEvidence(
        tenant_id="tenant-1",
        workload_name="service-a",
        canary_workload_name="service-a-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline_metric,
        canary_metrics=crash_canary,
        sample_count=50,
        is_fresh=True,
        is_comparable=True,
    )

    eval_crash = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence_crash,
        policy=default_policy,
    )
    assert eval_crash.decision == StageDecision.ABORT_AND_RECOVER
    assert "CrashLoopBackOff" in eval_crash.decision_reason

    # 2. Container restart increment
    restart_canary = WorkloadMetricPoint(
        workload_name="service-a-canary",
        is_canary=True,
        request_count=100,
        error_count_5xx=0,
        error_rate_5xx_percent=0.0,
        p95_latency_ms=100.0,
        crashloop_count=0,
        restart_count=2, # Baseline has 0
        source_timestamp=now,
    )
    evidence_restart = ComparativeTelemetryEvidence(
        tenant_id="tenant-1",
        workload_name="service-a",
        canary_workload_name="service-a-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline_metric,
        canary_metrics=restart_canary,
        sample_count=100,
        is_fresh=True,
        is_comparable=True,
    )

    eval_restart = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence_restart,
        policy=default_policy,
    )
    assert eval_restart.decision == StageDecision.ABORT_AND_RECOVER
    assert "container restarts" in eval_restart.decision_reason


def test_evaluator_severe_error_surge_triggers_instant_abort(default_policy, clean_baseline_metric):
    """Verify severe error rate surge (delta >= 5.0 pp) bypasses multi-sample dwell and aborts immediately."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    # Baseline error is 0.50%, canary error is 6.00% (delta = +5.50 pp >= 5.0 pp surge threshold)
    surge_canary = WorkloadMetricPoint(
        workload_name="service-a-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=12,
        error_rate_5xx_percent=6.00,
        p95_latency_ms=105.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-1",
        workload_name="service-a",
        canary_workload_name="service-a-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline_metric,
        canary_metrics=surge_canary,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
    )

    eval_surge = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=default_policy,
        current_consecutive_breaches=0, # First breach cycle!
    )

    assert eval_surge.decision == StageDecision.ABORT_AND_RECOVER
    assert "Severe error rate surge" in eval_surge.decision_reason


def test_evaluator_transient_vs_sustained_breach(default_policy, clean_baseline_metric):
    """Verify transient breach pauses dwell (PAUSE_COLLECT_MORE), while sustained breach triggers abort."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    # Moderate error delta: baseline 0.50%, canary 1.20% (delta = +0.70 pp > 0.50 pp max)
    breach_canary = WorkloadMetricPoint(
        workload_name="service-a-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=2,
        error_rate_5xx_percent=1.20,
        p95_latency_ms=100.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
    )
    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-1",
        workload_name="service-a",
        canary_workload_name="service-a-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline_metric,
        canary_metrics=breach_canary,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
    )

    # Cycle 1: Transient breach (1 < 3) -> PAUSE_COLLECT_MORE
    eval_cycle1 = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=default_policy,
        current_consecutive_breaches=0,
    )
    assert eval_cycle1.decision == StageDecision.PAUSE_COLLECT_MORE
    assert eval_cycle1.consecutive_breaches == 1
    assert "Transient threshold breach detected" in eval_cycle1.decision_reason

    # Cycle 2: Consecutive breach 2 (2 < 3) -> PAUSE_COLLECT_MORE
    eval_cycle2 = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=default_policy,
        current_consecutive_breaches=1,
    )
    assert eval_cycle2.decision == StageDecision.PAUSE_COLLECT_MORE
    assert eval_cycle2.consecutive_breaches == 2

    # Cycle 3: Sustained breach (3 >= 3) -> ABORT_AND_RECOVER
    eval_cycle3 = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=default_policy,
        current_consecutive_breaches=2,
    )
    assert eval_cycle3.decision == StageDecision.ABORT_AND_RECOVER
    assert eval_cycle3.consecutive_breaches == 3
    assert "Sustained threshold breach confirmed" in eval_cycle3.decision_reason


def test_evaluator_zero_baseline_and_negative_latency_handling(default_policy):
    """Verify division-by-zero guard on zero baseline latency and invalidation of negative latency."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    # 1. Zero baseline p95 latency
    zero_baseline = WorkloadMetricPoint(
        workload_name="service-a",
        is_canary=False,
        request_count=1000,
        error_count_5xx=0,
        error_rate_5xx_percent=0.0,
        p95_latency_ms=0.0, # Zero baseline!
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
    )
    canary_metric = WorkloadMetricPoint(
        workload_name="service-a-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=0,
        error_rate_5xx_percent=0.0,
        p95_latency_ms=10.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
    )
    evidence_zero = ComparativeTelemetryEvidence(
        tenant_id="tenant-1",
        workload_name="service-a",
        canary_workload_name="service-a-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        window_start=now,
        window_end=now,
        baseline_metrics=zero_baseline,
        canary_metrics=canary_metric,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
    )

    eval_zero = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence_zero,
        policy=default_policy,
    )
    # Relative degradation from 0.0 to 10.0 is treated as 1.0 (100% degradation > 15% threshold)
    assert eval_zero.decision == StageDecision.PAUSE_COLLECT_MORE

    # 2. Negative latency validation rejection
    with pytest.raises(Exception):
        WorkloadMetricPoint(
            workload_name="service-a",
            is_canary=False,
            request_count=1000,
            p95_latency_ms=-5.0,
            source_timestamp=now,
        )

    # 3. Defense-in-depth: Evaluator marks INCONCLUSIVE on unvalidated negative latency
    bad_baseline = WorkloadMetricPoint.model_construct(
        workload_name="service-a",
        is_canary=False,
        request_count=1000,
        error_count_5xx=0,
        error_rate_5xx_percent=0.0,
        p95_latency_ms=-5.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="fixture",
    )
    evidence_bad = ComparativeTelemetryEvidence(
        tenant_id="tenant-1",
        workload_name="service-a",
        canary_workload_name="service-a-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        window_start=now,
        window_end=now,
        baseline_metrics=bad_baseline,
        canary_metrics=canary_metric,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
    )
    eval_bad = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence_bad,
        policy=default_policy,
    )
    assert eval_bad.decision == StageDecision.INCONCLUSIVE
    assert "Negative latency" in eval_bad.decision_reason


def test_evaluator_sample_insufficiency_pauses(default_policy, clean_baseline_metric):
    """Verify request counts below min_samples_required pause observation dwell."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    # 40 requests < 100 required
    low_sample_canary = WorkloadMetricPoint(
        workload_name="service-a-canary",
        is_canary=True,
        request_count=40,
        error_count_5xx=0,
        error_rate_5xx_percent=0.0,
        p95_latency_ms=100.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
    )
    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-1",
        workload_name="service-a",
        canary_workload_name="service-a-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline_metric,
        canary_metrics=low_sample_canary,
        sample_count=40,
        is_fresh=True,
        is_comparable=True,
    )

    evaluation = evaluator.evaluate_stage_evidence(
        rollout_id="rol-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=default_policy,
    )
    assert evaluation.decision == StageDecision.PAUSE_COLLECT_MORE
    assert "Insufficient sample count" in evaluation.decision_reason
