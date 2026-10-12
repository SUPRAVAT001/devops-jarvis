"""
M4 Phase 3 — Trend Intelligence & Anomaly Signals.

Provides deterministic trend detection across historical observation windows
and transparent anomaly signals for Kubernetes metrics.

CORE INVARIANTS:
- All trend and anomaly calculations are deterministic (no stochastic models, no ML).
- An anomaly is a SIGNAL, not a root cause.
- Historical windows are explicit and transparent.
- No Kubernetes mutation or execution is performed here.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from jarvis.domain.health import AnomalySignal, TrendObservation

logger = logging.getLogger("jarvis.health.trends")

# Default thresholds
_ANOMALY_DEVIATION_RATIO_THRESHOLD = 0.30  # 30% deviation from baseline triggers anomaly signal
_TREND_MIN_SAMPLES = 3                     # Minimum samples to evaluate trend direction


class TrendDetector:
    """
    Deterministic trend detection for workload and cluster metrics.

    Evaluates series of (timestamp, value) pairs over a window to determine
    if a metric is steadily increasing, steadily decreasing, or stable.
    """

    def analyze_trend(
        self,
        *,
        tenant_id: str,
        cluster_id: str,
        namespace: str,
        workload_name: str,
        metric_name: str,
        observations: list[tuple[datetime, float]],
    ) -> TrendObservation | None:
        """
        Analyze a sequence of observations ordered chronologically.

        Returns TrendObservation if sufficient samples exist, else None.
        """
        if len(observations) < _TREND_MIN_SAMPLES:
            return None

        # Sort by timestamp ascending
        sorted_obs = sorted(observations, key=lambda x: x[0])
        values = [v for _, v in sorted_obs]
        timestamps = [t for t, _ in sorted_obs]

        baseline = values[0]
        current = values[-1]
        t_start = timestamps[0]
        t_end = timestamps[-1]
        window_seconds = max(0.0, (t_end - t_start).total_seconds())

        # Simple deterministic slope: average rate of change per step
        differences = [values[i] - values[i - 1] for i in range(1, len(values))]
        avg_delta = sum(differences) / len(differences)

        # Classify direction
        # Count positive vs negative deltas
        positives = sum(1 for d in differences if d > 0)
        negatives = sum(1 for d in differences if d < 0)

        if positives > len(differences) * 0.6:
            direction = "increasing"
        elif negatives > len(differences) * 0.6:
            direction = "decreasing"
        else:
            direction = "stable"

        explanation = (
            f"Metric '{metric_name}' for {namespace}/{workload_name} is {direction} "
            f"across {len(values)} observations over {window_seconds:.0f}s. "
            f"Baseline: {baseline:.2f}, Current: {current:.2f}, Average delta/step: {avg_delta:.3f}."
        )

        return TrendObservation(
            tenant_id=tenant_id,
            cluster_id=cluster_id,
            namespace=namespace,
            workload_name=workload_name,
            metric_name=metric_name,
            direction=direction,
            rate_of_change=round(avg_delta, 4),
            baseline_value=round(baseline, 4),
            current_value=round(current, 4),
            sample_count=len(values),
            window_seconds=round(window_seconds, 2),
            explanation=explanation,
            observed_at=t_end if t_end.tzinfo else t_end.replace(tzinfo=timezone.utc),
        )


class AnomalyDetector:
    """
    Deterministic anomaly signal generator.

    Compares current observation against a baseline distribution or mean.
    If deviation exceeds the deterministic threshold, generates an AnomalySignal.

    INVARIANT: An anomaly is a SIGNAL, not a root cause.
    """

    def detect_anomaly(
        self,
        *,
        tenant_id: str,
        cluster_id: str,
        namespace: str,
        workload_name: str,
        metric_name: str,
        baseline_values: list[float],
        current_observation: float,
        time_window: str = "15m",
        deviation_threshold_ratio: float = _ANOMALY_DEVIATION_RATIO_THRESHOLD,
    ) -> AnomalySignal | None:
        """
        Compare current observation to baseline values.

        Returns AnomalySignal if deviation exceeds threshold, otherwise None.
        """
        if not baseline_values:
            return None

        baseline_mean = sum(baseline_values) / len(baseline_values)
        if baseline_mean == 0:
            # Avoid division by zero: if baseline is 0 and current > 0, it's a spike
            deviation = current_observation
            relative_deviation = 1.0 if current_observation > 0 else 0.0
        else:
            deviation = current_observation - baseline_mean
            relative_deviation = abs(deviation) / abs(baseline_mean)

        if relative_deviation < deviation_threshold_ratio:
            return None

        # Format explanation
        pct_dev = relative_deviation * 100.0
        direction = "above" if deviation > 0 else "below"
        explanation = (
            f"Anomaly detected in '{metric_name}' for {namespace}/{workload_name}: "
            f"current observation {current_observation:.2f} is {pct_dev:.1f}% {direction} "
            f"recent baseline mean {baseline_mean:.2f} over window {time_window}. "
            f"NOTE: This anomaly is a diagnostic signal, not a confirmed root cause."
        )

        evidence: dict[str, Any] = {
            "baseline_mean": round(baseline_mean, 4),
            "baseline_samples": len(baseline_values),
            "current_observation": round(current_observation, 4),
            "deviation": round(deviation, 4),
            "relative_deviation_pct": round(pct_dev, 2),
            "time_window": time_window,
        }

        return AnomalySignal(
            tenant_id=tenant_id,
            cluster_id=cluster_id,
            namespace=namespace,
            workload_name=workload_name,
            metric_name=metric_name,
            baseline=round(baseline_mean, 4),
            current_observation=round(current_observation, 4),
            deviation=round(deviation, 4),
            time_window=time_window,
            evidence=evidence,
            explanation=explanation,
            detected_at=datetime.now(timezone.utc),
        )
