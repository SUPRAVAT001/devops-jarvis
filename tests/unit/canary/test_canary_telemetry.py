"""
Tests for M7 Phase 2 Comparative Telemetry Collection & Evidence Contracts.

Verifies:
1. Collector fails closed when no telemetry source is configured (does not manufacture data).
2. Collector fails closed when baseline or canary metrics are missing.
3. Collector detects stale metrics exceeding freshness threshold.
4. Collector detects timestamp skew causing incomparability.
5. Collector produces valid, fresh, comparable evidence with auditable provenance and window boundaries.
6. InMemoryTelemetrySourceAdapter works deterministically as an offline test double.
"""

from datetime import datetime, timedelta, timezone

from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    ComparativeTelemetryEvidence,
    InMemoryTelemetrySourceAdapter,
    WorkloadMetricPoint,
)


def test_collector_fails_closed_when_no_source_adapter_configured():
    """Verify collector fails closed if no telemetry source adapter is supplied."""
    collector = CanaryTelemetryCollector(source_adapter=None)

    evidence = collector.collect_comparative_evidence(
        tenant_id="tenant-1",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="development",
    )

    assert isinstance(evidence, ComparativeTelemetryEvidence)
    assert evidence.is_missing_data is True
    assert evidence.is_comparable is False
    assert evidence.baseline_metrics is None
    assert evidence.canary_metrics is None
    assert "No telemetry source adapter configured" in (evidence.error_message or "")
    assert evidence.provenance_ref == "none"


def test_collector_fails_closed_on_missing_baseline_or_canary():
    """Verify collector detects missing workload telemetry without fabricating data."""
    source = InMemoryTelemetrySourceAdapter()
    collector = CanaryTelemetryCollector(source_adapter=source)
    now = datetime.now(timezone.utc)

    # 1. Baseline present, canary missing
    source.set_metrics(
        "order-service",
        WorkloadMetricPoint(
            workload_name="order-service",
            is_canary=False,
            request_count=1000,
            error_count_5xx=5,
            error_rate_5xx_percent=0.5,
            p95_latency_ms=45.0,
            source_timestamp=now,
            source_provider="prometheus_mock",
        ),
    )

    evidence1 = collector.collect_comparative_evidence(
        tenant_id="tenant-1",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="development",
    )
    assert evidence1.is_missing_data is True
    assert evidence1.is_comparable is False
    assert "Missing metrics for: canary 'order-service-canary'" in (evidence1.incomparability_reason or "")

    # 2. Canary present, baseline missing
    source = InMemoryTelemetrySourceAdapter()
    collector = CanaryTelemetryCollector(source_adapter=source)
    source.set_metrics(
        "order-service-canary",
        WorkloadMetricPoint(
            workload_name="order-service-canary",
            is_canary=True,
            request_count=100,
            error_count_5xx=0,
            error_rate_5xx_percent=0.0,
            p95_latency_ms=40.0,
            source_timestamp=now,
            source_provider="prometheus_mock",
        ),
    )

    evidence2 = collector.collect_comparative_evidence(
        tenant_id="tenant-1",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="development",
    )
    assert evidence2.is_missing_data is True
    assert evidence2.is_comparable is False
    assert "Missing metrics for: baseline 'order-service'" in (evidence2.incomparability_reason or "")


def test_collector_detects_stale_metrics():
    """Verify metrics older than freshness threshold evaluate to is_fresh=False."""
    source = InMemoryTelemetrySourceAdapter()
    collector = CanaryTelemetryCollector(source_adapter=source)

    # Telemetry is 2 minutes old (threshold is 60 seconds)
    stale_time = datetime.now(timezone.utc) - timedelta(seconds=120)

    source.set_metrics(
        "order-service",
        WorkloadMetricPoint(
            workload_name="order-service",
            is_canary=False,
            request_count=1000,
            error_count_5xx=5,
            error_rate_5xx_percent=0.5,
            p95_latency_ms=50.0,
            source_timestamp=stale_time,
            source_provider="prometheus_mock",
        ),
    )
    source.set_metrics(
        "order-service-canary",
        WorkloadMetricPoint(
            workload_name="order-service-canary",
            is_canary=True,
            request_count=150,
            error_count_5xx=1,
            error_rate_5xx_percent=0.66,
            p95_latency_ms=52.0,
            source_timestamp=stale_time,
            source_provider="prometheus_mock",
        ),
    )

    evidence = collector.collect_comparative_evidence(
        tenant_id="tenant-1",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="development",
        freshness_threshold_seconds=60,
    )

    assert evidence.is_fresh is False
    assert evidence.is_missing_data is False


def test_collector_detects_timestamp_skew_incomparability():
    """Verify large timestamp skew between baseline and canary invalidates comparability."""
    source = InMemoryTelemetrySourceAdapter()
    collector = CanaryTelemetryCollector(source_adapter=source)

    now = datetime.now(timezone.utc)
    old_time = now - timedelta(seconds=90)

    source.set_metrics(
        "order-service",
        WorkloadMetricPoint(
            workload_name="order-service",
            is_canary=False,
            request_count=1000,
            error_count_5xx=5,
            error_rate_5xx_percent=0.5,
            p95_latency_ms=50.0,
            source_timestamp=now,
            source_provider="prometheus_mock",
        ),
    )
    source.set_metrics(
        "order-service-canary",
        WorkloadMetricPoint(
            workload_name="order-service-canary",
            is_canary=True,
            request_count=150,
            error_count_5xx=1,
            error_rate_5xx_percent=0.66,
            p95_latency_ms=52.0,
            source_timestamp=old_time,
            source_provider="prometheus_mock",
        ),
    )

    evidence = collector.collect_comparative_evidence(
        tenant_id="tenant-1",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="development",
        freshness_threshold_seconds=60,
    )

    assert evidence.is_comparable is False
    assert "timestamp skew" in (evidence.incomparability_reason or "")


def test_collector_produces_valid_comparative_evidence():
    """Verify collector produces verified, fresh, comparable evidence when data is clean."""
    source = InMemoryTelemetrySourceAdapter()
    collector = CanaryTelemetryCollector(source_adapter=source)

    now = datetime.now(timezone.utc)

    source.set_metrics(
        "order-service",
        WorkloadMetricPoint(
            workload_name="order-service",
            is_canary=False,
            request_count=1200,
            error_count_5xx=6,
            error_rate_5xx_percent=0.5,
            p95_latency_ms=45.0,
            crashloop_count=0,
            restart_count=0,
            source_timestamp=now,
            source_provider="fixture",
        ),
    )
    source.set_metrics(
        "order-service-canary",
        WorkloadMetricPoint(
            workload_name="order-service-canary",
            is_canary=True,
            request_count=180,
            error_count_5xx=1,
            error_rate_5xx_percent=0.55,
            p95_latency_ms=46.5,
            crashloop_count=0,
            restart_count=0,
            source_timestamp=now,
            source_provider="fixture",
        ),
    )

    evidence = collector.collect_comparative_evidence(
        tenant_id="tenant-1",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="development",
        window_duration_seconds=60,
        freshness_threshold_seconds=60,
    )

    assert evidence.is_missing_data is False
    assert evidence.is_fresh is True
    assert evidence.is_comparable is True
    assert evidence.sample_count == 180
    assert evidence.baseline_metrics.workload_name == "order-service"
    assert evidence.canary_metrics.workload_name == "order-service-canary"
    assert evidence.provenance_ref == "in_memory_fixture:minikube/development"
    assert (evidence.window_end - evidence.window_start).total_seconds() == 60
