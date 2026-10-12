"""
Unit tests for M7 Phase 1 — Progressive Rollout Policy Configuration & Evaluation.

Verifies:
- Configurable environment defaults (Dev: 180s, Staging: 180s, Prod: 600s)
- Instant abort on CrashLoopBackOff or container restarts
- Instant abort on severe error rate surge (>= 5.0 pp)
- Transient threshold breach handling (pausing observation rather than immediate abort)
- Sustained threshold breach handling (aborting after K consecutive cycles)
- Insufficient sample count handling (pausing dwell progress)
- Epistemic invariants: UNKNOWN and STALE telemetry evaluate to INCONCLUSIVE
"""

import pytest

from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.domain.canary import CanaryMetricDifferential, StageDecision


def test_environment_policy_defaults():
    """Verify environment-tailored defaults for dwell windows and approval thresholds."""
    dev_policy = RolloutPolicyConfig.default_for_environment("tenant-1", "development")
    assert dev_policy.dwell_seconds == 180
    assert dev_policy.min_samples_required == 10
    assert dev_policy.allow_replica_approximation is True
    assert dev_policy.require_human_approval_above_weight is None

    prod_policy = RolloutPolicyConfig.default_for_environment("tenant-1", "production")
    assert prod_policy.dwell_seconds == 600  # 10 minutes
    assert prod_policy.min_samples_required == 30
    assert prod_policy.allow_replica_approximation is False  # Real routing mandatory in prod
    assert prod_policy.require_human_approval_above_weight == 50.0


def test_instant_abort_on_crashloops_or_restarts():
    """Verify pod crashloops trigger immediate abort on the very first cycle."""
    policy = RolloutPolicyConfig.default_for_environment("tenant-1", "production")

    diff = CanaryMetricDifferential.calculate(
        baseline_err=0.0,
        canary_err=0.0,
        baseline_p95=50.0,
        canary_p95=50.0,
        canary_crashloops=1,
        sample_count=20,
        min_samples=10,
    )
    decision, reason, breaches = policy.evaluate_differential(diff, current_consecutive_breaches=0)
    assert decision == StageDecision.ABORT_AND_RECOVER
    assert "CrashLoopBackOff" in reason


def test_instant_abort_on_severe_error_surge():
    """Verify catastrophic error rate surge (>= 5.0 pp) triggers immediate abort."""
    policy = RolloutPolicyConfig.default_for_environment("tenant-1", "production")

    # Baseline: 0.1%, Canary: 6.0% -> Delta = +5.9 pp
    diff = CanaryMetricDifferential.calculate(
        baseline_err=0.1,
        canary_err=6.0,
        baseline_p95=50.0,
        canary_p95=50.0,
        sample_count=20,
        min_samples=10,
    )
    decision, reason, breaches = policy.evaluate_differential(diff, current_consecutive_breaches=0)
    assert decision == StageDecision.ABORT_AND_RECOVER
    assert "Severe error rate surge" in reason


def test_transient_vs_sustained_breach_handling():
    """Verify multi-sample noise rejection: transient spike pauses, sustained breach aborts."""
    policy = RolloutPolicyConfig.default_for_environment("tenant-1", "production")
    # Thresholds: delta_err > 1.0 pp, max_consecutive_breaches = 3

    # Breach sample: Delta err = +1.5 pp
    breach_diff = CanaryMetricDifferential.calculate(
        baseline_err=0.2,
        canary_err=1.7,
        baseline_p95=50.0,
        canary_p95=50.0,
        sample_count=35,
        min_samples=30,
    )

    # Cycle 1: Transient breach -> PAUSE_COLLECT_MORE
    decision1, reason1, breaches1 = policy.evaluate_differential(breach_diff, current_consecutive_breaches=0)
    assert decision1 == StageDecision.PAUSE_COLLECT_MORE
    assert breaches1 == 1

    # Cycle 2: Second consecutive breach -> PAUSE_COLLECT_MORE
    decision2, reason2, breaches2 = policy.evaluate_differential(breach_diff, current_consecutive_breaches=1)
    assert decision2 == StageDecision.PAUSE_COLLECT_MORE
    assert breaches2 == 2

    # Cycle 3: Third consecutive breach -> Sustained breach confirmed -> ABORT_AND_RECOVER
    decision3, reason3, breaches3 = policy.evaluate_differential(breach_diff, current_consecutive_breaches=2)
    assert decision3 == StageDecision.ABORT_AND_RECOVER
    assert "Sustained threshold breach confirmed" in reason3
    assert breaches3 == 3


def test_insufficient_samples_pauses_observation():
    """Verify low sample counts pause observation and prevent premature advancement."""
    policy = RolloutPolicyConfig.default_for_environment("tenant-1", "production")

    diff = CanaryMetricDifferential.calculate(
        baseline_err=0.0,
        canary_err=0.0,
        baseline_p95=50.0,
        canary_p95=50.0,
        sample_count=5,  # Requires 30
        min_samples=30,
    )
    decision, reason, _ = policy.evaluate_differential(diff, current_consecutive_breaches=0)
    assert decision == StageDecision.PAUSE_COLLECT_MORE
    assert "Insufficient sample count" in reason


def test_epistemic_inconclusive_decisions():
    """Verify UNKNOWN and STALE telemetry evaluate to INCONCLUSIVE."""
    policy = RolloutPolicyConfig.default_for_environment("tenant-1", "production")

    diff_unknown = CanaryMetricDifferential.calculate(
        baseline_err=None,
        canary_err=None,
        baseline_p95=None,
        canary_p95=None,
        is_unknown=True,
    )
    decision1, reason1, _ = policy.evaluate_differential(diff_unknown)
    assert decision1 == StageDecision.INCONCLUSIVE
    assert "unknown" in reason1

    diff_stale = CanaryMetricDifferential.calculate(
        baseline_err=0.0,
        canary_err=0.0,
        baseline_p95=50.0,
        canary_p95=50.0,
        is_stale=True,
    )
    decision2, reason2, _ = policy.evaluate_differential(diff_stale)
    assert decision2 == StageDecision.INCONCLUSIVE
    assert "stale" in reason2


def test_clean_metrics_allow_progression():
    """Verify nominal telemetry differences allow stage progression."""
    policy = RolloutPolicyConfig.default_for_environment("tenant-1", "production")

    diff = CanaryMetricDifferential.calculate(
        baseline_err=0.10,
        canary_err=0.12,  # +0.02 pp (well below 1.0 pp threshold)
        baseline_p95=100.0,
        canary_p95=105.0,  # +5% (well below 25% threshold)
        sample_count=40,
        min_samples=30,
    )
    decision, reason, breaches = policy.evaluate_differential(diff, current_consecutive_breaches=0)
    assert decision == StageDecision.SAFE_TO_PROGRESS
    assert breaches == 0
    assert "All stage criteria satisfied" in reason
