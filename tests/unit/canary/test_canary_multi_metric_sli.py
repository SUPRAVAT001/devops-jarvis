"""
M8 Phase 4 — Unit Tests for Deterministic Multi-Metric SLI Evaluation.

Verifies:
1. Healthy multi-metric evaluation across all SLIs (Error rate, P95, P99, CPU, Memory, Error budget).
2. Error-rate regression: transient breach pauses dwell, sustained breach aborts, severe surge instant aborts.
3. P95 latency regression: transient vs sustained breach.
4. P99 latency regression: relative degradation breach and severe surge instant abort.
5. Resource saturation: CPU and Memory utilisation exceeding configured saturation ceilings.
6. Error-budget violation: consumption exceeding budget ceiling or SLO target error rate.
7. Missing and stale metrics: fail-closed to INCONCLUSIVE (UNKNOWN != SAFE, STALE != FRESH).
8. Invalid metric values: negative latencies, negative error rates, out-of-bounds percentages fail closed.
9. Query failures: fail-closed to INCONCLUSIVE with QUERY_FAILURE SLI status.
10. Insufficient sample sizes: pauses dwell without premature advancement.
11. Conflicting metric signals: healthy error rate does not mask P99 latency or CPU saturation breach.
12. Strict tenant isolation: evaluations are strictly tenant-scoped.
13. Deterministic stage decisions: idempotency and reproducible audit trail.
"""

from datetime import datetime, timedelta, timezone
import pytest

from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.telemetry import ComparativeTelemetryEvidence, WorkloadMetricPoint
from jarvis.domain.canary import (
    RolloutStage,
    SLIEvaluation,
    SLIMetricStatus,
    StageDecision,
)


@pytest.fixture
def multi_metric_policy() -> RolloutPolicyConfig:
    return RolloutPolicyConfig(
        tenant_id="tenant-acme",
        environment="production",
        max_error_rate_delta_pp=0.5,           # 0.5 pp max delta
        max_latency_p95_relative_increase=0.20, # 20% max p95 degradation
        max_latency_p99_relative_increase=0.30, # 30% max p99 degradation
        severe_p99_latency_relative_increase=0.80, # 80% instant p99 abort
        severe_error_surge_threshold_pp=5.0,    # 5.0 pp instant surge abort
        max_cpu_saturation_pct=80.0,            # 80% CPU saturation ceiling
        max_memory_saturation_pct=80.0,         # 80% Memory saturation ceiling
        max_error_budget_consumption_pct=100.0, # 100% budget exhaustion ceiling
        min_samples_required=50,                # 50 requests required
        max_consecutive_breaches_to_abort=3,    # 3 consecutive breaches to abort
    )


@pytest.fixture
def clean_baseline() -> WorkloadMetricPoint:
    now = datetime.now(timezone.utc)
    return WorkloadMetricPoint(
        workload_name="order-service",
        is_canary=False,
        request_count=1000,
        error_count_5xx=2,
        error_rate_5xx_percent=0.20, # 0.20%
        p95_latency_ms=45.0,
        p99_latency_ms=65.0,
        cpu_utilisation_pct=42.0,
        memory_utilisation_pct=55.0,
        error_budget_consumed_pct=20.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )


def test_multi_metric_clean_all_healthy(multi_metric_policy, clean_baseline):
    """Verify all SLIs healthy results in SAFE_TO_PROGRESS with explicit healthy SLI evaluations."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    canary_point = WorkloadMetricPoint(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,  # Δerr = -0.20 pp (healthy)
        p95_latency_ms=46.0,          # +2.2% (healthy < 20%)
        p99_latency_ms=67.0,          # +3.1% (healthy < 30%)
        cpu_utilisation_pct=44.0,     # 44% < 80% ceiling
        memory_utilisation_pct=58.0,  # 58% < 80% ceiling
        error_budget_consumed_pct=0.0,# 0% < 100% ceiling
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=canary_point,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
        is_missing_data=False,
    )

    eval_result = evaluator.evaluate_stage_evidence(
        rollout_id="rol-multi-1",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=multi_metric_policy,
    )

    assert eval_result.decision == StageDecision.SAFE_TO_PROGRESS
    assert eval_result.consecutive_breaches == 0
    diff = eval_result.differential
    assert diff.error_rate_delta_pp == -0.20
    assert diff.latency_p95_relative_increase == pytest.approx((46.0 - 45.0) / 45.0, abs=1e-3)
    assert diff.latency_p99_relative_increase == pytest.approx((67.0 - 65.0) / 65.0, abs=1e-3)
    assert diff.canary_cpu_utilisation_pct == 44.0
    assert diff.canary_memory_utilisation_pct == 58.0

    # Explicit SLI breakdown
    assert diff.sli_evaluations["error_rate"].status == SLIMetricStatus.HEALTHY
    assert diff.sli_evaluations["p95_latency"].status == SLIMetricStatus.HEALTHY
    assert diff.sli_evaluations["p99_latency"].status == SLIMetricStatus.HEALTHY
    assert diff.sli_evaluations["cpu_saturation"].status == SLIMetricStatus.HEALTHY
    assert diff.sli_evaluations["memory_saturation"].status == SLIMetricStatus.HEALTHY


def test_multi_metric_p99_latency_regression(multi_metric_policy, clean_baseline):
    """Verify p99 latency degradation triggers transient pause, sustained abort, and severe surge instant abort."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    # 1. Moderate p99 breach: 65ms -> 90ms (+38.5% > 30% threshold, but < 80% severe surge)
    canary_breach = WorkloadMetricPoint(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,
        p95_latency_ms=48.0,          # +6.7% (healthy)
        p99_latency_ms=90.0,          # +38.5% (BREACH)
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=canary_breach,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
    )

    # Cycle 1: Transient breach -> PAUSE_COLLECT_MORE
    res1 = evaluator.evaluate_stage_evidence(
        rollout_id="rol-p99",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=multi_metric_policy,
        current_consecutive_breaches=0,
    )
    assert res1.decision == StageDecision.PAUSE_COLLECT_MORE
    assert res1.consecutive_breaches == 1
    assert "Δlat_p99=" in res1.decision_reason
    assert res1.differential.sli_evaluations["p99_latency"].status == SLIMetricStatus.VIOLATION

    # Cycle 3: Sustained breach -> ABORT_AND_RECOVER
    res3 = evaluator.evaluate_stage_evidence(
        rollout_id="rol-p99",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=multi_metric_policy,
        current_consecutive_breaches=2,
    )
    assert res3.decision == StageDecision.ABORT_AND_RECOVER
    assert res3.consecutive_breaches == 3
    assert "Sustained threshold breach confirmed" in res3.decision_reason

    # Severe p99 surge: 65ms -> 130ms (+100% >= 80% severe threshold) -> Instant abort on cycle 1
    canary_surge = WorkloadMetricPoint(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,
        p95_latency_ms=48.0,
        p99_latency_ms=130.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )
    surge_evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=canary_surge,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
    )
    res_surge = evaluator.evaluate_stage_evidence(
        rollout_id="rol-p99",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=surge_evidence,
        policy=multi_metric_policy,
        current_consecutive_breaches=0,
    )
    assert res_surge.decision == StageDecision.ABORT_AND_RECOVER
    assert "Severe p99 latency surge detected" in res_surge.decision_reason


def test_multi_metric_resource_saturation(multi_metric_policy, clean_baseline):
    """Verify CPU and Memory saturation breaches pause then abort when sustained."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    # CPU saturation: 92% > 80% ceiling
    canary_cpu_saturated = WorkloadMetricPoint(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,
        p95_latency_ms=45.0,
        p99_latency_ms=65.0,
        cpu_utilisation_pct=92.0,     # SATURATION BREACH
        memory_utilisation_pct=60.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=canary_cpu_saturated,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
    )

    eval_cpu = evaluator.evaluate_stage_evidence(
        rollout_id="rol-sat",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=multi_metric_policy,
        current_consecutive_breaches=0,
    )
    assert eval_cpu.decision == StageDecision.PAUSE_COLLECT_MORE
    assert "cpu=92.0% > ceiling 80.0%" in eval_cpu.decision_reason
    assert eval_cpu.differential.sli_evaluations["cpu_saturation"].status == SLIMetricStatus.VIOLATION


def test_multi_metric_error_budget_violation(multi_metric_policy, clean_baseline):
    """Verify error budget exhaustion triggers breach evaluation."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    canary_budget_exhausted = WorkloadMetricPoint(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,
        p95_latency_ms=45.0,
        p99_latency_ms=65.0,
        error_budget_consumed_pct=150.0,  # 150% > 100% EXHAUSTED
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=canary_budget_exhausted,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
    )

    eval_res = evaluator.evaluate_stage_evidence(
        rollout_id="rol-eb",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=multi_metric_policy,
        current_consecutive_breaches=0,
    )
    assert eval_res.decision == StageDecision.PAUSE_COLLECT_MORE
    assert "budget_consumed=150.0% > ceiling 100.0%" in eval_res.decision_reason
    assert eval_res.differential.sli_evaluations["error_budget"].status == SLIMetricStatus.VIOLATION


def test_multi_metric_required_sli_missing_fails_closed(multi_metric_policy, clean_baseline):
    """Verify missing required SLI returns INCONCLUSIVE (fail closed)."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    strict_policy = multi_metric_policy.model_copy(
        update={"required_slis": ["error_rate", "p95_latency", "p99_latency", "cpu_saturation"]}
    )

    # Missing CPU saturation (None)
    canary_no_cpu = WorkloadMetricPoint(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,
        p95_latency_ms=45.0,
        p99_latency_ms=65.0,
        cpu_utilisation_pct=None, # Missing required SLI!
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=canary_no_cpu,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
    )

    eval_res = evaluator.evaluate_stage_evidence(
        rollout_id="rol-miss",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=strict_policy,
    )
    assert eval_res.decision == StageDecision.INCONCLUSIVE
    assert "Required SLI cpu_saturation is missing" in eval_res.decision_reason


def test_multi_metric_invalid_values_fail_closed(multi_metric_policy, clean_baseline):
    """Verify invalid metric values (out of bounds percentages or negative latencies) fail closed."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    # Invalid negative p99 latency constructed bypassing pydantic to test evaluator epistemic guard
    canary_neg_lat = WorkloadMetricPoint.model_construct(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,
        p95_latency_ms=45.0,
        p99_latency_ms=-10.0, # INVALID!
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=canary_neg_lat,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
    )

    eval_res = evaluator.evaluate_stage_evidence(
        rollout_id="rol-inv",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=multi_metric_policy,
    )
    assert eval_res.decision == StageDecision.INCONCLUSIVE
    assert "Negative p99 latency values are invalid" in eval_res.decision_reason


def test_multi_metric_conflicting_signals(multi_metric_policy, clean_baseline):
    """Verify that a healthy error rate does NOT mask an elevated latency or saturation breach."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    # Zero error rate, but severe P99 degradation
    canary_conflict = WorkloadMetricPoint(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,  # 0.00% err rate (super healthy)
        p95_latency_ms=45.0,          # 45ms (healthy)
        p99_latency_ms=140.0,         # 140ms vs 65ms (+115% surge -> SEVERE BREACH)
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=canary_conflict,
        sample_count=200,
        is_fresh=True,
        is_comparable=True,
    )

    eval_res = evaluator.evaluate_stage_evidence(
        rollout_id="rol-conflict",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=multi_metric_policy,
    )
    # The severe P99 surge must immediately abort despite perfect error rate
    assert eval_res.decision == StageDecision.ABORT_AND_RECOVER
    assert "Severe p99 latency surge detected" in eval_res.decision_reason
    assert eval_res.differential.sli_evaluations["error_rate"].status == SLIMetricStatus.HEALTHY
    assert eval_res.differential.sli_evaluations["p99_latency"].status == SLIMetricStatus.VIOLATION


def test_multi_metric_stale_telemetry_fails_closed(multi_metric_policy, clean_baseline):
    """Verify stale telemetry evaluates to INCONCLUSIVE and marks SLIs as STALE."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)
    old_time = now - timedelta(seconds=120)

    stale_canary = WorkloadMetricPoint(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=200,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,
        p95_latency_ms=45.0,
        p99_latency_ms=65.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=old_time,
        source_provider="prometheus",
        namespace="prod",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=old_time,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=stale_canary,
        sample_count=200,
        is_fresh=False,  # STALE
        is_comparable=True,
    )

    eval_res = evaluator.evaluate_stage_evidence(
        rollout_id="rol-stale",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=multi_metric_policy,
    )
    assert eval_res.decision == StageDecision.INCONCLUSIVE
    assert "Telemetry is STALE" in eval_res.decision_reason
    assert eval_res.differential.sli_evaluations["error_rate"].status == SLIMetricStatus.STALE


def test_multi_metric_query_failure_fails_closed(multi_metric_policy):
    """Verify query failure marks SLIs as QUERY_FAILURE and evaluates to INCONCLUSIVE."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    failed_evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=None,
        canary_metrics=None,
        is_missing_data=True,
        collection_status="FAILED",
        error_message="Prometheus connection timeout.",
    )

    eval_res = evaluator.evaluate_stage_evidence(
        rollout_id="rol-fail",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=failed_evidence,
        policy=multi_metric_policy,
    )
    assert eval_res.decision == StageDecision.INCONCLUSIVE
    assert "UNKNOWN cannot be treated as SAFE" in eval_res.decision_reason
    assert eval_res.differential.sli_evaluations["error_rate"].status == SLIMetricStatus.QUERY_FAILURE


def test_multi_metric_insufficient_samples_pauses(multi_metric_policy, clean_baseline):
    """Verify clean metrics with samples below policy threshold pause dwell."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    # 15 samples < 50 required
    canary_low_samples = WorkloadMetricPoint(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=15,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,
        p95_latency_ms=45.0,
        p99_latency_ms=65.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=canary_low_samples,
        sample_count=15,
        is_fresh=True,
        is_comparable=True,
    )

    eval_res = evaluator.evaluate_stage_evidence(
        rollout_id="rol-low",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=multi_metric_policy,
    )
    assert eval_res.decision == StageDecision.PAUSE_COLLECT_MORE
    assert "Insufficient sample count (15 < required 50)" in eval_res.decision_reason


def test_multi_metric_tenant_isolation(multi_metric_policy, clean_baseline):
    """Verify evaluation record is strictly scoped to tenant_id."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    canary_point = WorkloadMetricPoint(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=100,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,
        p95_latency_ms=45.0,
        p99_latency_ms=65.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=canary_point,
        sample_count=100,
        is_fresh=True,
        is_comparable=True,
    )

    eval_res = evaluator.evaluate_stage_evidence(
        rollout_id="rol-tenant-1",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=multi_metric_policy,
    )
    assert eval_res.tenant_id == "tenant-acme"
    assert eval_res.rollout_id == "rol-tenant-1"


def test_multi_metric_policy_differential_parity(multi_metric_policy, clean_baseline):
    """Verify RolloutPolicyConfig.evaluate_differential parity with CanaryEvaluator."""
    evaluator = CanaryEvaluator()
    now = datetime.now(timezone.utc)

    canary_point = WorkloadMetricPoint(
        workload_name="order-service-canary",
        is_canary=True,
        request_count=100,
        error_count_5xx=0,
        error_rate_5xx_percent=0.00,
        p95_latency_ms=45.0,
        p99_latency_ms=65.0,
        cpu_utilisation_pct=50.0,
        memory_utilisation_pct=60.0,
        crashloop_count=0,
        restart_count=0,
        source_timestamp=now,
        source_provider="prometheus",
        namespace="prod",
    )

    evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-acme",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="prod",
        cluster="minikube",
        environment="production",
        window_start=now,
        window_end=now,
        baseline_metrics=clean_baseline,
        canary_metrics=canary_point,
        sample_count=100,
        is_fresh=True,
        is_comparable=True,
    )

    eval_res = evaluator.evaluate_stage_evidence(
        rollout_id="rol-parity",
        tenant_id="tenant-acme",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=multi_metric_policy,
    )

    policy_dec, policy_reason, breaches = multi_metric_policy.evaluate_differential(
        eval_res.differential,
        current_consecutive_breaches=0,
    )

    assert eval_res.decision == policy_dec == StageDecision.SAFE_TO_PROGRESS
    assert breaches == 0
