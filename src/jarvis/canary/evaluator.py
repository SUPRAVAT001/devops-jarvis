"""
M7 Phase 2 — Deterministic Canary Stage Evaluator.

Implements deterministic evaluation of comparative telemetry evidence:
- Error-rate difference: delta_error_pp = canary_error_rate - baseline_error_rate (pp)
- Relative p95 latency: delta_latency_pct = ((canary_p95 - baseline_p95) / baseline_p95) * 100 (%)
- Zero/negative/missing baseline handling without division by zero
- Workload health: CrashLoopBackOff and container restarts
- Multi-sample noise filtering: transient spikes pause dwell, sustained breaches abort
- 5-state decision contract: SAFE_TO_PROGRESS, PAUSE_COLLECT_MORE, REQUIRE_SUPERVISION, ABORT_AND_RECOVER, INCONCLUSIVE
- Epistemic invariants: UNKNOWN != SAFE, STALE != FRESH. Timer expiry alone never progresses.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any
from uuid import uuid4

from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.telemetry import ComparativeTelemetryEvidence
from jarvis.domain.canary import (
    CanaryMetricDifferential,
    RolloutStage,
    RolloutStageEvaluation,
    StageDecision,
    ensure_utc,
)

logger = logging.getLogger("jarvis.canary.evaluator")


class CanaryEvaluator:
    """
    Deterministic rule-based evaluator for progressive delivery stage evidence.

    Produces stage evaluations without mutating infrastructure or acting as a risk engine.
    """

    def evaluate_stage_evidence(
        self,
        *,
        rollout_id: str,
        tenant_id: str,
        stage: RolloutStage,
        stage_number: int,
        evidence: ComparativeTelemetryEvidence,
        policy: RolloutPolicyConfig,
        current_consecutive_breaches: int = 0,
    ) -> RolloutStageEvaluation:
        """
        Evaluate comparative telemetry evidence under deterministic policy rules.

        Returns an immutable RolloutStageEvaluation audit record.
        """
        now = datetime.now(timezone.utc)

        # -------------------------------------------------------------------
        # 1. Epistemic Guard: Missing, Unobserved, or Telemetry Errors
        # -------------------------------------------------------------------
        if evidence.is_missing_data or evidence.baseline_metrics is None or evidence.canary_metrics is None:
            err_msg = evidence.error_message or "Missing or incomplete telemetry for workload."
            diff = CanaryMetricDifferential.calculate(
                baseline_err=None,
                canary_err=None,
                baseline_p95=None,
                canary_p95=None,
                sample_count=evidence.sample_count,
                min_samples=policy.min_samples_required,
                is_fresh=evidence.is_fresh,
                is_comparable=False,
                is_unknown=True,
                is_stale=False,
                collected_at=evidence.collection_timestamp,
            )
            return RolloutStageEvaluation(
                evaluation_id=f"eval-{uuid4().hex[:12]}",
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                stage=stage,
                stage_number=stage_number,
                decision=StageDecision.INCONCLUSIVE,
                differential=diff,
                consecutive_breaches=current_consecutive_breaches,
                decision_reason=f"INCONCLUSIVE: {err_msg} UNKNOWN cannot be treated as SAFE.",
                evaluated_at=now,
            )

        # -------------------------------------------------------------------
        # 2. Epistemic Guard: Stale Telemetry
        # -------------------------------------------------------------------
        if not evidence.is_fresh:
            diff = CanaryMetricDifferential.calculate(
                baseline_err=evidence.baseline_metrics.error_rate_5xx_percent,
                canary_err=evidence.canary_metrics.error_rate_5xx_percent,
                baseline_p95=evidence.baseline_metrics.p95_latency_ms,
                canary_p95=evidence.canary_metrics.p95_latency_ms,
                sample_count=evidence.sample_count,
                min_samples=policy.min_samples_required,
                is_fresh=False,
                is_comparable=evidence.is_comparable,
                is_unknown=False,
                is_stale=True,
                collected_at=evidence.collection_timestamp,
            )
            return RolloutStageEvaluation(
                evaluation_id=f"eval-{uuid4().hex[:12]}",
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                stage=stage,
                stage_number=stage_number,
                decision=StageDecision.INCONCLUSIVE,
                differential=diff,
                consecutive_breaches=current_consecutive_breaches,
                decision_reason="INCONCLUSIVE: Telemetry is STALE. Outdated metrics cannot authorize progression.",
                evaluated_at=now,
            )

        # -------------------------------------------------------------------
        # 3. Epistemic Guard: Comparability
        # -------------------------------------------------------------------
        if not evidence.is_comparable:
            reason = evidence.incomparability_reason or "Telemetry timestamps or windows are not comparable."
            diff = CanaryMetricDifferential.calculate(
                baseline_err=evidence.baseline_metrics.error_rate_5xx_percent,
                canary_err=evidence.canary_metrics.error_rate_5xx_percent,
                baseline_p95=evidence.baseline_metrics.p95_latency_ms,
                canary_p95=evidence.canary_metrics.p95_latency_ms,
                sample_count=evidence.sample_count,
                min_samples=policy.min_samples_required,
                is_fresh=True,
                is_comparable=False,
                is_unknown=False,
                is_stale=False,
                collected_at=evidence.collection_timestamp,
            )
            return RolloutStageEvaluation(
                evaluation_id=f"eval-{uuid4().hex[:12]}",
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                stage=stage,
                stage_number=stage_number,
                decision=StageDecision.INCONCLUSIVE,
                differential=diff,
                consecutive_breaches=current_consecutive_breaches,
                decision_reason=f"INCONCLUSIVE: {reason}",
                evaluated_at=now,
            )

        bm = evidence.baseline_metrics
        cm = evidence.canary_metrics

        # -------------------------------------------------------------------
        # 4. Workload Health: CrashLoops or Container Restarts
        # -------------------------------------------------------------------
        if cm.crashloop_count > 0:
            diff = CanaryMetricDifferential.calculate(
                baseline_err=bm.error_rate_5xx_percent,
                canary_err=cm.error_rate_5xx_percent,
                baseline_p95=bm.p95_latency_ms,
                canary_p95=cm.p95_latency_ms,
                canary_crashloops=cm.crashloop_count,
                canary_restarts=cm.restart_count,
                sample_count=cm.request_count,
                min_samples=policy.min_samples_required,
                collected_at=evidence.collection_timestamp,
            )
            return RolloutStageEvaluation(
                evaluation_id=f"eval-{uuid4().hex[:12]}",
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                stage=stage,
                stage_number=stage_number,
                decision=StageDecision.ABORT_AND_RECOVER,
                differential=diff,
                consecutive_breaches=current_consecutive_breaches + 1,
                decision_reason=f"ABORT_AND_RECOVER: Canary pod entered CrashLoopBackOff (count={cm.crashloop_count}). Instant abort.",
                evaluated_at=now,
            )

        if cm.restart_count > bm.restart_count:
            restart_inc = cm.restart_count - bm.restart_count
            diff = CanaryMetricDifferential.calculate(
                baseline_err=bm.error_rate_5xx_percent,
                canary_err=cm.error_rate_5xx_percent,
                baseline_p95=bm.p95_latency_ms,
                canary_p95=cm.p95_latency_ms,
                canary_crashloops=0,
                canary_restarts=restart_inc,
                sample_count=cm.request_count,
                min_samples=policy.min_samples_required,
                collected_at=evidence.collection_timestamp,
            )
            return RolloutStageEvaluation(
                evaluation_id=f"eval-{uuid4().hex[:12]}",
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                stage=stage,
                stage_number=stage_number,
                decision=StageDecision.ABORT_AND_RECOVER,
                differential=diff,
                consecutive_breaches=current_consecutive_breaches + 1,
                decision_reason=f"ABORT_AND_RECOVER: Canary container restarts incremented (+{restart_inc}). Instant abort.",
                evaluated_at=now,
            )

        # -------------------------------------------------------------------
        # 5. Mathematical Differentials
        # -------------------------------------------------------------------
        # A. Error rate delta in percentage points
        delta_err_pp = cm.error_rate_5xx_percent - bm.error_rate_5xx_percent

        # B. Latency relative degradation (handled safely without division by zero)
        if bm.p95_latency_ms < 0.0 or cm.p95_latency_ms < 0.0:
            return RolloutStageEvaluation(
                evaluation_id=f"eval-{uuid4().hex[:12]}",
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                stage=stage,
                stage_number=stage_number,
                decision=StageDecision.INCONCLUSIVE,
                differential=CanaryMetricDifferential.calculate(
                    baseline_err=bm.error_rate_5xx_percent,
                    canary_err=cm.error_rate_5xx_percent,
                    baseline_p95=None,
                    canary_p95=None,
                    is_unknown=True,
                    is_comparable=False,
                ),
                consecutive_breaches=current_consecutive_breaches,
                decision_reason="INCONCLUSIVE: Negative latency values are invalid.",
                evaluated_at=now,
            )

        if bm.p95_latency_ms > 0.0:
            rel_latency = (cm.p95_latency_ms - bm.p95_latency_ms) / bm.p95_latency_ms
        else:
            # Baseline is 0.0 ms
            if cm.p95_latency_ms > 0.0:
                rel_latency = 1.0  # Degraded from zero baseline
            else:
                rel_latency = 0.0

        diff = CanaryMetricDifferential.calculate(
            baseline_err=bm.error_rate_5xx_percent,
            canary_err=cm.error_rate_5xx_percent,
            baseline_p95=bm.p95_latency_ms,
            canary_p95=cm.p95_latency_ms,
            canary_crashloops=cm.crashloop_count,
            canary_restarts=cm.restart_count,
            sample_count=cm.request_count,
            min_samples=policy.min_samples_required,
            collected_at=evidence.collection_timestamp,
        )

        # -------------------------------------------------------------------
        # 6. Severe Error Rate Surge Check (Instant Abort)
        # -------------------------------------------------------------------
        if delta_err_pp >= policy.severe_error_surge_threshold_pp:
            return RolloutStageEvaluation(
                evaluation_id=f"eval-{uuid4().hex[:12]}",
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                stage=stage,
                stage_number=stage_number,
                decision=StageDecision.ABORT_AND_RECOVER,
                differential=diff,
                consecutive_breaches=current_consecutive_breaches + 1,
                decision_reason=(
                    f"ABORT_AND_RECOVER: Severe error rate surge detected (Δerr={delta_err_pp:+.2f}pp >= {policy.severe_error_surge_threshold_pp}pp). Instant abort."
                ),
                evaluated_at=now,
            )

        # -------------------------------------------------------------------
        # 7. Threshold Breaches & Multi-Sample Noise Filtering
        # -------------------------------------------------------------------
        is_error_breach = delta_err_pp > policy.max_error_rate_delta_pp
        is_latency_breach = rel_latency > policy.max_latency_p95_relative_increase

        if is_error_breach or is_latency_breach:
            updated_breaches = current_consecutive_breaches + 1
            breach_notes = []
            if is_error_breach:
                breach_notes.append(f"Δerr={delta_err_pp:+.2f}pp > {policy.max_error_rate_delta_pp}pp")
            if is_latency_breach:
                breach_notes.append(f"Δlat={rel_latency*100:+.1f}% > {policy.max_latency_p95_relative_increase*100:.1f}%")

            breach_summary = ", ".join(breach_notes)

            if updated_breaches >= policy.max_consecutive_breaches_to_abort:
                return RolloutStageEvaluation(
                    evaluation_id=f"eval-{uuid4().hex[:12]}",
                    rollout_id=rollout_id,
                    tenant_id=tenant_id,
                    stage=stage,
                    stage_number=stage_number,
                    decision=StageDecision.ABORT_AND_RECOVER,
                    differential=diff,
                    consecutive_breaches=updated_breaches,
                    decision_reason=(
                        f"ABORT_AND_RECOVER: Sustained threshold breach confirmed ({updated_breaches}/{policy.max_consecutive_breaches_to_abort} consecutive cycles): {breach_summary}."
                    ),
                    evaluated_at=now,
                )
            else:
                return RolloutStageEvaluation(
                    evaluation_id=f"eval-{uuid4().hex[:12]}",
                    rollout_id=rollout_id,
                    tenant_id=tenant_id,
                    stage=stage,
                    stage_number=stage_number,
                    decision=StageDecision.PAUSE_COLLECT_MORE,
                    differential=diff,
                    consecutive_breaches=updated_breaches,
                    decision_reason=(
                        f"PAUSE_COLLECT_MORE: Transient threshold breach detected ({updated_breaches}/{policy.max_consecutive_breaches_to_abort} cycles): {breach_summary}. Pausing observation."
                    ),
                    evaluated_at=now,
                )

        # Reset consecutive breach counter on clean evaluation
        updated_breaches = 0

        # -------------------------------------------------------------------
        # 8. Sample Sufficiency Check
        # -------------------------------------------------------------------
        if cm.request_count < policy.min_samples_required:
            return RolloutStageEvaluation(
                evaluation_id=f"eval-{uuid4().hex[:12]}",
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                stage=stage,
                stage_number=stage_number,
                decision=StageDecision.PAUSE_COLLECT_MORE,
                differential=diff,
                consecutive_breaches=0,
                decision_reason=(
                    f"PAUSE_COLLECT_MORE: Insufficient sample count ({cm.request_count} < required {policy.min_samples_required}). Collecting more evidence."
                ),
                evaluated_at=now,
            )

        # -------------------------------------------------------------------
        # 9. Clean Progression Eligibility
        # -------------------------------------------------------------------
        return RolloutStageEvaluation(
            evaluation_id=f"eval-{uuid4().hex[:12]}",
            rollout_id=rollout_id,
            tenant_id=tenant_id,
            stage=stage,
            stage_number=stage_number,
            decision=StageDecision.SAFE_TO_PROGRESS,
            differential=diff,
            consecutive_breaches=0,
            decision_reason=(
                f"SAFE_TO_PROGRESS: All stage criteria satisfied: Δerr={delta_err_pp:+.2f}pp, Δlat={rel_latency*100:+.1f}%, samples={cm.request_count}."
            ),
            evaluated_at=now,
        )
