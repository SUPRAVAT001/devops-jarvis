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
    SLIEvaluation,
    SLIMetricStatus,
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
            sli_status = SLIMetricStatus.QUERY_FAILURE if evidence.collection_status in ("FAILED", "ERROR") else SLIMetricStatus.MISSING
            missing_evals = {
                "error_rate": SLIEvaluation(
                    metric_name="error_rate",
                    status=sli_status,
                    message=err_msg,
                ),
                "p95_latency": SLIEvaluation(
                    metric_name="p95_latency",
                    status=sli_status,
                    message=err_msg,
                ),
            }
            diff = CanaryMetricDifferential.calculate(
                baseline_err=None,
                canary_err=None,
                baseline_p95=None,
                canary_p95=None,
                sample_count=evidence.sample_count,
                min_samples=policy.min_samples_required,
                sli_evaluations=missing_evals,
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
            stale_evals = {
                "error_rate": SLIEvaluation(
                    metric_name="error_rate",
                    status=SLIMetricStatus.STALE,
                    message="Metric timestamp exceeds freshness threshold.",
                ),
                "p95_latency": SLIEvaluation(
                    metric_name="p95_latency",
                    status=SLIMetricStatus.STALE,
                    message="Metric timestamp exceeds freshness threshold.",
                ),
            }
            diff = CanaryMetricDifferential.calculate(
                baseline_err=evidence.baseline_metrics.error_rate_5xx_percent,
                canary_err=evidence.canary_metrics.error_rate_5xx_percent,
                baseline_p95=evidence.baseline_metrics.p95_latency_ms,
                canary_p95=evidence.canary_metrics.p95_latency_ms,
                sample_count=evidence.sample_count,
                min_samples=policy.min_samples_required,
                sli_evaluations=stale_evals,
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
        # 5. Invalid Metric Values Check
        # -------------------------------------------------------------------
        if bm.error_rate_5xx_percent < 0.0 or cm.error_rate_5xx_percent < 0.0:
            return RolloutStageEvaluation(
                evaluation_id=f"eval-{uuid4().hex[:12]}",
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                stage=stage,
                stage_number=stage_number,
                decision=StageDecision.INCONCLUSIVE,
                differential=CanaryMetricDifferential.calculate(
                    baseline_err=None,
                    canary_err=None,
                    baseline_p95=None,
                    canary_p95=None,
                    is_unknown=True,
                    is_comparable=False,
                ),
                consecutive_breaches=current_consecutive_breaches,
                decision_reason="INCONCLUSIVE: Negative error rate values are invalid.",
                evaluated_at=now,
            )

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

        if bm.p99_latency_ms < 0.0 or cm.p99_latency_ms < 0.0:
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
                    baseline_p95=bm.p95_latency_ms,
                    canary_p95=cm.p95_latency_ms,
                    is_unknown=True,
                    is_comparable=False,
                ),
                consecutive_breaches=current_consecutive_breaches,
                decision_reason="INCONCLUSIVE: Negative p99 latency values are invalid.",
                evaluated_at=now,
            )

        if (cm.cpu_utilisation_pct is not None and (cm.cpu_utilisation_pct < 0.0 or cm.cpu_utilisation_pct > 100.0)) or (
            bm.cpu_utilisation_pct is not None and (bm.cpu_utilisation_pct < 0.0 or bm.cpu_utilisation_pct > 100.0)
        ):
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
                    baseline_p95=bm.p95_latency_ms,
                    canary_p95=cm.p95_latency_ms,
                    is_unknown=True,
                    is_comparable=False,
                ),
                consecutive_breaches=current_consecutive_breaches,
                decision_reason="INCONCLUSIVE: CPU utilisation percentage out of bounds [0, 100].",
                evaluated_at=now,
            )

        if (cm.memory_utilisation_pct is not None and (cm.memory_utilisation_pct < 0.0 or cm.memory_utilisation_pct > 100.0)) or (
            bm.memory_utilisation_pct is not None and (bm.memory_utilisation_pct < 0.0 or bm.memory_utilisation_pct > 100.0)
        ):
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
                    baseline_p95=bm.p95_latency_ms,
                    canary_p95=cm.p95_latency_ms,
                    is_unknown=True,
                    is_comparable=False,
                ),
                consecutive_breaches=current_consecutive_breaches,
                decision_reason="INCONCLUSIVE: Memory utilisation percentage out of bounds [0, 100].",
                evaluated_at=now,
            )

        # -------------------------------------------------------------------
        # 6. Check Required SLIs Presence
        # -------------------------------------------------------------------
        if "p99_latency" in policy.required_slis and (cm.p99_latency_ms == 0.0 and bm.p99_latency_ms == 0.0 and cm.request_count > 0):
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
                    baseline_p95=bm.p95_latency_ms,
                    canary_p95=cm.p95_latency_ms,
                    is_unknown=True,
                    is_comparable=False,
                ),
                consecutive_breaches=current_consecutive_breaches,
                decision_reason="INCONCLUSIVE: Required SLI p99_latency is missing from telemetry.",
                evaluated_at=now,
            )

        if "cpu_saturation" in policy.required_slis and cm.cpu_utilisation_pct is None:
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
                    baseline_p95=bm.p95_latency_ms,
                    canary_p95=cm.p95_latency_ms,
                    is_unknown=True,
                    is_comparable=False,
                ),
                consecutive_breaches=current_consecutive_breaches,
                decision_reason="INCONCLUSIVE: Required SLI cpu_saturation is missing from telemetry.",
                evaluated_at=now,
            )

        if "memory_saturation" in policy.required_slis and cm.memory_utilisation_pct is None:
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
                    baseline_p95=bm.p95_latency_ms,
                    canary_p95=cm.p95_latency_ms,
                    is_unknown=True,
                    is_comparable=False,
                ),
                consecutive_breaches=current_consecutive_breaches,
                decision_reason="INCONCLUSIVE: Required SLI memory_saturation is missing from telemetry.",
                evaluated_at=now,
            )

        if "error_budget" in policy.required_slis and cm.error_budget_consumed_pct is None and policy.slo_target_error_rate_pct is None:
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
                    baseline_p95=bm.p95_latency_ms,
                    canary_p95=cm.p95_latency_ms,
                    is_unknown=True,
                    is_comparable=False,
                ),
                consecutive_breaches=current_consecutive_breaches,
                decision_reason="INCONCLUSIVE: Required SLI error_budget is missing from telemetry.",
                evaluated_at=now,
            )

        # -------------------------------------------------------------------
        # 7. Mathematical Differentials & SLI Evaluations
        # -------------------------------------------------------------------
        sli_evals: dict[str, SLIEvaluation] = {}
        breach_notes: list[str] = []

        # A. Error rate delta in percentage points
        delta_err_pp = cm.error_rate_5xx_percent - bm.error_rate_5xx_percent
        is_error_breach = delta_err_pp > policy.max_error_rate_delta_pp
        if policy.slo_target_error_rate_pct is not None and cm.error_rate_5xx_percent > policy.slo_target_error_rate_pct:
            is_error_breach = True
            breach_notes.append(f"err_rate={cm.error_rate_5xx_percent:.2f}% > SLO {policy.slo_target_error_rate_pct:.2f}%")
        elif is_error_breach:
            breach_notes.append(f"Δerr={delta_err_pp:+.2f}pp > {policy.max_error_rate_delta_pp}pp")

        sli_evals["error_rate"] = SLIEvaluation(
            metric_name="error_rate",
            status=SLIMetricStatus.VIOLATION if is_error_breach else SLIMetricStatus.HEALTHY,
            baseline_value=bm.error_rate_5xx_percent,
            canary_value=cm.error_rate_5xx_percent,
            delta_or_ratio=round(delta_err_pp, 4),
            threshold=policy.max_error_rate_delta_pp,
            unit="pp",
            message=f"Δerr={delta_err_pp:+.2f}pp (baseline={bm.error_rate_5xx_percent:.2f}%, canary={cm.error_rate_5xx_percent:.2f}%)",
        )

        # B. Latency relative degradation (p95)
        if bm.p95_latency_ms > 0.0:
            rel_latency = (cm.p95_latency_ms - bm.p95_latency_ms) / bm.p95_latency_ms
        else:
            rel_latency = 1.0 if cm.p95_latency_ms > 0.0 else 0.0

        is_p95_breach = rel_latency > policy.max_latency_p95_relative_increase
        if policy.slo_target_p95_latency_ms is not None and cm.p95_latency_ms > policy.slo_target_p95_latency_ms:
            is_p95_breach = True
            breach_notes.append(f"p95={cm.p95_latency_ms:.1f}ms > SLO {policy.slo_target_p95_latency_ms:.1f}ms")
        elif is_p95_breach:
            breach_notes.append(f"Δlat_p95={rel_latency*100:+.1f}% > {policy.max_latency_p95_relative_increase*100:.1f}%")

        sli_evals["p95_latency"] = SLIEvaluation(
            metric_name="p95_latency",
            status=SLIMetricStatus.VIOLATION if is_p95_breach else SLIMetricStatus.HEALTHY,
            baseline_value=bm.p95_latency_ms,
            canary_value=cm.p95_latency_ms,
            delta_or_ratio=round(rel_latency, 4),
            threshold=policy.max_latency_p95_relative_increase,
            unit="ratio",
            message=f"Δp95={rel_latency*100:+.1f}% (baseline={bm.p95_latency_ms:.1f}ms, canary={cm.p95_latency_ms:.1f}ms)",
        )

        # C. Latency relative degradation (p99)
        rel_p99: float | None = None
        is_p99_breach = False
        if cm.p99_latency_ms > 0.0 or bm.p99_latency_ms > 0.0:
            if bm.p99_latency_ms > 0.0:
                rel_p99 = (cm.p99_latency_ms - bm.p99_latency_ms) / bm.p99_latency_ms
            else:
                rel_p99 = 1.0 if cm.p99_latency_ms > 0.0 else 0.0

            is_p99_breach = rel_p99 > policy.max_latency_p99_relative_increase
            if policy.slo_target_p99_latency_ms is not None and cm.p99_latency_ms > policy.slo_target_p99_latency_ms:
                is_p99_breach = True
                breach_notes.append(f"p99={cm.p99_latency_ms:.1f}ms > SLO {policy.slo_target_p99_latency_ms:.1f}ms")
            elif is_p99_breach:
                breach_notes.append(f"Δlat_p99={rel_p99*100:+.1f}% > {policy.max_latency_p99_relative_increase*100:.1f}%")

            sli_evals["p99_latency"] = SLIEvaluation(
                metric_name="p99_latency",
                status=SLIMetricStatus.VIOLATION if is_p99_breach else SLIMetricStatus.HEALTHY,
                baseline_value=bm.p99_latency_ms,
                canary_value=cm.p99_latency_ms,
                delta_or_ratio=round(rel_p99, 4),
                threshold=policy.max_latency_p99_relative_increase,
                unit="ratio",
                message=f"Δp99={rel_p99*100:+.1f}% (baseline={bm.p99_latency_ms:.1f}ms, canary={cm.p99_latency_ms:.1f}ms)",
            )

        # D. CPU Saturation SLI
        is_cpu_breach = False
        if cm.cpu_utilisation_pct is not None:
            is_cpu_breach = policy.max_cpu_saturation_pct is not None and cm.cpu_utilisation_pct > policy.max_cpu_saturation_pct
            if is_cpu_breach:
                breach_notes.append(f"cpu={cm.cpu_utilisation_pct:.1f}% > ceiling {policy.max_cpu_saturation_pct:.1f}%")
            sli_evals["cpu_saturation"] = SLIEvaluation(
                metric_name="cpu_saturation",
                status=SLIMetricStatus.VIOLATION if is_cpu_breach else SLIMetricStatus.HEALTHY,
                baseline_value=bm.cpu_utilisation_pct,
                canary_value=cm.cpu_utilisation_pct,
                delta_or_ratio=round(cm.cpu_utilisation_pct - (bm.cpu_utilisation_pct or 0.0), 2) if bm.cpu_utilisation_pct is not None else None,
                threshold=policy.max_cpu_saturation_pct,
                unit="%",
                message=f"canary_cpu={cm.cpu_utilisation_pct:.1f}% (limit_threshold={policy.max_cpu_saturation_pct}%)",
            )

        # E. Memory Saturation SLI
        is_mem_breach = False
        if cm.memory_utilisation_pct is not None:
            is_mem_breach = policy.max_memory_saturation_pct is not None and cm.memory_utilisation_pct > policy.max_memory_saturation_pct
            if is_mem_breach:
                breach_notes.append(f"mem={cm.memory_utilisation_pct:.1f}% > ceiling {policy.max_memory_saturation_pct:.1f}%")
            sli_evals["memory_saturation"] = SLIEvaluation(
                metric_name="memory_saturation",
                status=SLIMetricStatus.VIOLATION if is_mem_breach else SLIMetricStatus.HEALTHY,
                baseline_value=bm.memory_utilisation_pct,
                canary_value=cm.memory_utilisation_pct,
                delta_or_ratio=round(cm.memory_utilisation_pct - (bm.memory_utilisation_pct or 0.0), 2) if bm.memory_utilisation_pct is not None else None,
                threshold=policy.max_memory_saturation_pct,
                unit="%",
                message=f"canary_mem={cm.memory_utilisation_pct:.1f}% (limit_threshold={policy.max_memory_saturation_pct}%)",
            )

        # F. Error Budget / SLO Compliance SLI
        budget_consumed = cm.error_budget_consumed_pct
        if budget_consumed is None and policy.slo_target_error_rate_pct is not None and policy.slo_target_error_rate_pct > 0:
            budget_consumed = (cm.error_rate_5xx_percent / policy.slo_target_error_rate_pct) * 100.0

        is_budget_breach = False
        if budget_consumed is not None:
            is_budget_breach = policy.max_error_budget_consumption_pct is not None and budget_consumed > policy.max_error_budget_consumption_pct
            if is_budget_breach:
                breach_notes.append(f"budget_consumed={budget_consumed:.1f}% > ceiling {policy.max_error_budget_consumption_pct:.1f}%")
            sli_evals["error_budget"] = SLIEvaluation(
                metric_name="error_budget",
                status=SLIMetricStatus.VIOLATION if is_budget_breach else SLIMetricStatus.HEALTHY,
                baseline_value=None,
                canary_value=budget_consumed,
                delta_or_ratio=round(budget_consumed, 2),
                threshold=policy.max_error_budget_consumption_pct,
                unit="%",
                message=f"budget_consumed={budget_consumed:.1f}% (limit={policy.max_error_budget_consumption_pct}%)",
            )

        diff = CanaryMetricDifferential.calculate(
            baseline_err=bm.error_rate_5xx_percent,
            canary_err=cm.error_rate_5xx_percent,
            baseline_p95=bm.p95_latency_ms,
            canary_p95=cm.p95_latency_ms,
            baseline_p99=bm.p99_latency_ms,
            canary_p99=cm.p99_latency_ms,
            baseline_cpu=bm.cpu_utilisation_pct,
            canary_cpu=cm.cpu_utilisation_pct,
            baseline_mem=bm.memory_utilisation_pct,
            canary_mem=cm.memory_utilisation_pct,
            error_budget_consumed=budget_consumed,
            sli_evaluations=sli_evals,
            canary_crashloops=cm.crashloop_count,
            canary_restarts=cm.restart_count,
            sample_count=cm.request_count,
            min_samples=policy.min_samples_required,
            collected_at=evidence.collection_timestamp,
        )

        # -------------------------------------------------------------------
        # 8. Severe Surge Checks (Instant Abort)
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

        if rel_p99 is not None and policy.severe_p99_latency_relative_increase is not None and rel_p99 >= policy.severe_p99_latency_relative_increase:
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
                    f"ABORT_AND_RECOVER: Severe p99 latency surge detected (Δp99={rel_p99*100:+.1f}% >= {policy.severe_p99_latency_relative_increase*100:.1f}%). Instant abort."
                ),
                evaluated_at=now,
            )

        # -------------------------------------------------------------------
        # 9. Threshold Breaches & Multi-Sample Noise Filtering
        # -------------------------------------------------------------------
        if breach_notes:
            updated_breaches = current_consecutive_breaches + 1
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
        # 10. Sample Sufficiency Check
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
        # 11. Clean Progression Eligibility
        # -------------------------------------------------------------------
        p99_str = f", Δp99={rel_p99*100:+.1f}%" if rel_p99 is not None else ""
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
                f"SAFE_TO_PROGRESS: All stage criteria satisfied: Δerr={delta_err_pp:+.2f}pp, Δlat={rel_latency*100:+.1f}%{p99_str}, samples={cm.request_count}."
            ),
            evaluated_at=now,
        )
