"""
M4 Phase 3 — Unit Tests for Trend Intelligence & Anomaly Signals.

Tests:
- Deterministic trend detection (increasing, decreasing, stable)
- Insufficient samples returns None
- Anomaly detection comparing current observation to baseline mean
- Anomaly signal contains baseline, current observation, deviation, time window, evidence, explanation
- Invariant: An anomaly is a SIGNAL, not a root cause
"""

from datetime import datetime, timedelta, timezone
import pytest
from jarvis.health.trends import AnomalyDetector, TrendDetector


@pytest.fixture
def trend_detector():
    return TrendDetector()


@pytest.fixture
def anomaly_detector():
    return AnomalyDetector()


def test_trend_increasing_restarts(trend_detector):
    """Monotonically increasing restarts detected as 'increasing' trend."""
    now = datetime.now(timezone.utc)
    obs = [
        (now - timedelta(minutes=15), 1.0),
        (now - timedelta(minutes=10), 3.0),
        (now - timedelta(minutes=5), 6.0),
        (now, 10.0),
    ]
    trend = trend_detector.analyze_trend(
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="default",
        workload_name="api",
        metric_name="restart_rate",
        observations=obs,
    )
    assert trend is not None
    assert trend.direction == "increasing"
    assert trend.rate_of_change > 0
    assert trend.sample_count == 4
    assert "increasing" in trend.explanation


def test_trend_insufficient_samples(trend_detector):
    """Fewer than 3 samples returns None."""
    now = datetime.now(timezone.utc)
    obs = [
        (now - timedelta(minutes=5), 1.0),
        (now, 2.0),
    ]
    trend = trend_detector.analyze_trend(
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="default",
        workload_name="api",
        metric_name="restart_rate",
        observations=obs,
    )
    assert trend is None


def test_anomaly_sudden_spike_detected(anomaly_detector):
    """Sudden spike relative to baseline triggers AnomalySignal."""
    baseline = [2.0, 2.0, 2.5, 2.0, 2.0]  # mean ~2.1
    current = 10.0  # ~376% spike

    signal = anomaly_detector.detect_anomaly(
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="payment",
        metric_name="pod_restarts",
        baseline_values=baseline,
        current_observation=current,
        time_window="15m",
    )
    assert signal is not None
    assert signal.baseline == pytest.approx(2.1, 0.05)
    assert signal.current_observation == 10.0
    assert signal.deviation > 7.0
    assert "diagnostic signal, not a confirmed root cause" in signal.explanation
    assert signal.evidence["time_window"] == "15m"


def test_anomaly_normal_variation_no_signal(anomaly_detector):
    """Normal variation within 30% threshold does not trigger anomaly."""
    baseline = [10.0, 11.0, 10.5, 9.5]  # mean 10.25
    current = 11.5  # ~12% deviation

    signal = anomaly_detector.detect_anomaly(
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="payment",
        metric_name="latency_p95",
        baseline_values=baseline,
        current_observation=current,
    )
    assert signal is None
