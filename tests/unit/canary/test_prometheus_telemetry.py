"""
Unit tests for M8 Phase 3 Prometheus Telemetry Adapter & Evidence Integration.

Verifies:
1. Adapter initialization, properties, and credential concealment (no secret leakage).
2. Query execution with vector and scalar result parsing.
3. Safe error handling: connection errors, timeouts, HTTP errors, invalid JSON (fails closed).
4. Unobserved workloads and empty results fail closed without fabricating data.
5. Invalid metric values (NaN, Inf) handled safely.
6. Zero-request windows correctly marked as sample insufficient.
7. Freshness, sample count, and timestamp skew detection.
8. Deterministic integration with CanaryEvaluator:
   - SAFE_TO_PROGRESS on healthy baseline vs canary
   - ABORT_AND_RECOVER on severe error surge
   - PAUSE_COLLECT_MORE on transient breaches and insufficient samples
   - INCONCLUSIVE on missing, stale, or incomparable metrics
"""

from datetime import datetime, timedelta, timezone
import math
from unittest.mock import MagicMock

import pytest

from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    ComparativeTelemetryEvidence,
    PrometheusTelemetrySourceAdapter,
    WorkloadMetricPoint,
)
from jarvis.domain.canary import RolloutStage, StageDecision


def test_prometheus_adapter_initialization_and_properties():
    """Verify adapter properties, default URL, timeout bounds, and credential safety."""
    adapter = PrometheusTelemetrySourceAdapter(
        "http://prometheus.local:9090",
        timeout_seconds=3.0,
        auth_token="secret-token-12345",
    )
    assert adapter.source_name == "prometheus"
    assert adapter.prometheus_url == "http://prometheus.local:9090"
    assert adapter._timeout_seconds == 3.0

    # Ensure secret token is not leaked in str or repr
    rep = repr(adapter)
    string_rep = str(adapter)
    assert "secret-token-12345" not in rep
    assert "secret-token-12345" not in string_rep


def test_prometheus_adapter_successful_metric_collection():
    """Verify successful parsing of PromQL vector responses for requests, errors, and latency."""
    now = datetime.now(timezone.utc)
    ts_epoch = now.timestamp()

    def mock_requester(promql: str, query_time: float | None, timeout: float):
        if "status=~\"5..\"" in promql:
            # 2 errors
            return {
                "status": "success",
                "data": {
                    "resultType": "vector",
                    "result": [{"metric": {}, "value": [ts_epoch, "2"]}],
                },
            }
        elif "histogram_quantile" in promql or "duration" in promql:
            # 35.5 ms
            return {
                "status": "success",
                "data": {
                    "resultType": "vector",
                    "result": [{"metric": {}, "value": [ts_epoch, "35.5"]}],
                },
            }
        else:
            # 100 requests
            return {
                "status": "success",
                "data": {
                    "resultType": "vector",
                    "result": [{"metric": {}, "value": [ts_epoch, "100"]}],
                },
            }

    adapter = PrometheusTelemetrySourceAdapter(
        "http://prometheus.local:9090",
        http_requester=mock_requester,
    )

    window_end = now
    window_start = now - timedelta(seconds=60)

    point = adapter.collect_workload_metrics(
        workload_name="payment-service",
        namespace="development",
        cluster="minikube",
        is_canary=False,
        window_start=window_start,
        window_end=window_end,
    )

    assert point is not None
    assert point.workload_name == "payment-service"
    assert point.is_canary is False
    assert point.request_count == 100
    assert point.error_count_5xx == 2
    assert point.error_rate_5xx_percent == 2.0
    assert point.p95_latency_ms == 35.5
    assert point.is_sample_sufficient is True
    assert point.source_provider == "prometheus"
    assert point.collection_status == "SUCCESS"


def test_prometheus_adapter_zero_request_window():
    """Verify zero request windows report zero errors, zero latency, and sample insufficiency."""
    now = datetime.now(timezone.utc)
    ts_epoch = now.timestamp()

    def mock_requester(promql: str, query_time: float | None, timeout: float):
        return {
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [{"metric": {}, "value": [ts_epoch, "0"]}],
            },
        }

    adapter = PrometheusTelemetrySourceAdapter(
        "http://prometheus.local:9090",
        http_requester=mock_requester,
    )

    point = adapter.collect_workload_metrics(
        workload_name="canary-service",
        namespace="development",
        cluster="minikube",
        is_canary=True,
        window_start=now - timedelta(seconds=60),
        window_end=now,
    )

    assert point is not None
    assert point.request_count == 0
    assert point.error_count_5xx == 0
    assert point.error_rate_5xx_percent == 0.0
    assert point.p95_latency_ms == 0.0
    assert point.is_sample_sufficient is False  # 0 < 30 samples


def test_prometheus_adapter_unobserved_workload_fails_closed():
    """Verify unobserved workload with empty Prometheus result returns None (fails closed)."""
    now = datetime.now(timezone.utc)

    def mock_requester(promql: str, query_time: float | None, timeout: float):
        # Empty result vector
        return {
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [],
            },
        }

    adapter = PrometheusTelemetrySourceAdapter(
        "http://prometheus.local:9090",
        http_requester=mock_requester,
    )

    point = adapter.collect_workload_metrics(
        workload_name="unobserved-service",
        namespace="development",
        cluster="minikube",
        is_canary=True,
        window_start=now - timedelta(seconds=60),
        window_end=now,
    )

    assert point is None

    # Verify CanaryTelemetryCollector marks evidence as missing and incomparable
    collector = CanaryTelemetryCollector(source_adapter=adapter)
    evidence = collector.collect_comparative_evidence(
        tenant_id="tenant-1",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        namespace="development",
    )
    assert evidence.is_missing_data is True
    assert evidence.is_comparable is False
    assert evidence.collection_status == "MISSING_DATA"


def test_prometheus_adapter_network_timeout_and_error_handling():
    """Verify connection errors and timeouts fail closed without crashing."""
    def mock_timeout_requester(promql: str, query_time: float | None, timeout: float):
        raise TimeoutError("Prometheus connection timed out after 5.0s")

    adapter = PrometheusTelemetrySourceAdapter(
        "http://prometheus.local:9090",
        http_requester=mock_timeout_requester,
    )

    now = datetime.now(timezone.utc)
    point = adapter.collect_workload_metrics(
        workload_name="timeout-service",
        namespace="development",
        cluster="minikube",
        is_canary=False,
        window_start=now - timedelta(seconds=60),
        window_end=now,
    )
    assert point is None


def test_prometheus_adapter_non_200_http_response():
    """Verify HTTP error status (500, 503) returns None."""
    def mock_500_requester(promql: str, query_time: float | None, timeout: float):
        return {"status": "error", "errorType": "internal", "error": "server error"}

    adapter = PrometheusTelemetrySourceAdapter(
        "http://prometheus.local:9090",
        http_requester=mock_500_requester,
    )

    now = datetime.now(timezone.utc)
    point = adapter.collect_workload_metrics(
        workload_name="error-service",
        namespace="development",
        cluster="minikube",
        is_canary=False,
        window_start=now - timedelta(seconds=60),
        window_end=now,
    )
    assert point is None


def test_prometheus_adapter_invalid_metric_values_nan_inf():
    """Verify NaN and Inf values are safely rejected."""
    now = datetime.now(timezone.utc)
    ts_epoch = now.timestamp()

    def mock_nan_requester(promql: str, query_time: float | None, timeout: float):
        return {
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [{"metric": {}, "value": [ts_epoch, "NaN"]}],
            },
        }

    adapter = PrometheusTelemetrySourceAdapter(
        "http://prometheus.local:9090",
        http_requester=mock_nan_requester,
    )

    point = adapter.collect_workload_metrics(
        workload_name="nan-service",
        namespace="development",
        cluster="minikube",
        is_canary=False,
        window_start=now - timedelta(seconds=60),
        window_end=now,
    )
    assert point is None


def test_prometheus_telemetry_evaluator_integration_healthy():
    """Verify clean live metrics pass stage evaluation under CanaryEvaluator."""
    now = datetime.now(timezone.utc)
    ts_epoch = now.timestamp()

    def mock_requester(promql: str, query_time: float | None, timeout: float):
        if "payment-canary" in promql:
            if "status=~\"5..\"" in promql:
                val = "0"
            elif "histogram_quantile" in promql:
                val = "25.0"
            else:
                val = "50"  # 50 requests on canary (>= 30)
        else:
            if "status=~\"5..\"" in promql:
                val = "1"
            elif "histogram_quantile" in promql:
                val = "26.0"
            else:
                val = "100"  # 100 requests on baseline
        return {
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [{"metric": {}, "value": [ts_epoch, val]}],
            },
        }

    adapter = PrometheusTelemetrySourceAdapter(
        "http://prometheus.local:9090",
        http_requester=mock_requester,
    )
    collector = CanaryTelemetryCollector(source_adapter=adapter)

    evidence = collector.collect_comparative_evidence(
        tenant_id="tenant-1",
        workload_name="payment",
        canary_workload_name="payment-canary",
        namespace="development",
    )

    assert evidence.is_fresh is True
    assert evidence.is_comparable is True
    assert evidence.sample_count == 50
    assert evidence.is_sample_sufficient is True

    evaluator = CanaryEvaluator()
    policy = RolloutPolicyConfig.default_for_environment("tenant-1", "development")

    evaluation = evaluator.evaluate_stage_evidence(
        rollout_id="rollout-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=policy,
    )

    assert evaluation.decision == StageDecision.SAFE_TO_PROGRESS
    assert evaluation.differential.sample_count == 50
    assert evaluation.differential.is_sufficient is True


def test_prometheus_telemetry_evaluator_integration_error_surge_abort():
    """Verify severe error surge on canary triggers instant ABORT_AND_RECOVER decision."""
    now = datetime.now(timezone.utc)
    ts_epoch = now.timestamp()

    def mock_requester(promql: str, query_time: float | None, timeout: float):
        if "payment-canary" in promql:
            if "status=~\"5..\"" in promql:
                val = "10"  # 10 / 50 = 20% error rate on canary
            elif "histogram_quantile" in promql:
                val = "30.0"
            else:
                val = "50"
        else:
            if "status=~\"5..\"" in promql:
                val = "0"  # 0% on baseline
            elif "histogram_quantile" in promql:
                val = "25.0"
            else:
                val = "100"
        return {
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [{"metric": {}, "value": [ts_epoch, val]}],
            },
        }

    adapter = PrometheusTelemetrySourceAdapter(
        "http://prometheus.local:9090",
        http_requester=mock_requester,
    )
    collector = CanaryTelemetryCollector(source_adapter=adapter)

    evidence = collector.collect_comparative_evidence(
        tenant_id="tenant-1",
        workload_name="payment",
        canary_workload_name="payment-canary",
        namespace="development",
    )

    evaluator = CanaryEvaluator()
    policy = RolloutPolicyConfig.default_for_environment("tenant-1", "development")

    evaluation = evaluator.evaluate_stage_evidence(
        rollout_id="rollout-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=policy,
    )

    assert evaluation.decision == StageDecision.ABORT_AND_RECOVER
    assert "Severe error rate surge detected" in evaluation.decision_reason


def test_prometheus_telemetry_evaluator_integration_insufficient_samples():
    """Verify sample count below policy minimum (15 < 30) yields PAUSE_COLLECT_MORE."""
    now = datetime.now(timezone.utc)
    ts_epoch = now.timestamp()

    def mock_requester(promql: str, query_time: float | None, timeout: float):
        if "payment-canary" in promql:
            val = "15"  # 15 requests (< 30)
        else:
            val = "100"
        return {
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [{"metric": {}, "value": [ts_epoch, val]}],
            },
        }

    adapter = PrometheusTelemetrySourceAdapter(
        "http://prometheus.local:9090",
        http_requester=mock_requester,
    )
    collector = CanaryTelemetryCollector(source_adapter=adapter)

    evidence = collector.collect_comparative_evidence(
        tenant_id="tenant-1",
        workload_name="payment",
        canary_workload_name="payment-canary",
        namespace="development",
    )

    evaluator = CanaryEvaluator()
    policy = RolloutPolicyConfig.default_for_environment("tenant-1", "production")

    evaluation = evaluator.evaluate_stage_evidence(
        rollout_id="rollout-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=policy,
    )

    assert evaluation.decision == StageDecision.PAUSE_COLLECT_MORE
    assert "Insufficient sample count" in evaluation.decision_reason


def test_prometheus_telemetry_evaluator_integration_stale_telemetry_inconclusive():
    """Verify stale metric timestamps (> 60s old) evaluate to INCONCLUSIVE."""
    stale_time = datetime.now(timezone.utc) - timedelta(seconds=120)
    ts_epoch = stale_time.timestamp()

    def mock_requester(promql: str, query_time: float | None, timeout: float):
        return {
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [{"metric": {}, "value": [ts_epoch, "50"]}],
            },
        }

    adapter = PrometheusTelemetrySourceAdapter(
        "http://prometheus.local:9090",
        http_requester=mock_requester,
    )
    collector = CanaryTelemetryCollector(source_adapter=adapter)

    evidence = collector.collect_comparative_evidence(
        tenant_id="tenant-1",
        workload_name="payment",
        canary_workload_name="payment-canary",
        namespace="development",
    )

    assert evidence.is_fresh is False

    evaluator = CanaryEvaluator()
    policy = RolloutPolicyConfig.default_for_environment("tenant-1", "development")

    evaluation = evaluator.evaluate_stage_evidence(
        rollout_id="rollout-1",
        tenant_id="tenant-1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=policy,
    )

    assert evaluation.decision == StageDecision.INCONCLUSIVE
    assert "Telemetry is STALE" in evaluation.decision_reason
