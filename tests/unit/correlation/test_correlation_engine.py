from datetime import datetime, timedelta, timezone
from uuid import uuid4
import pytest

from jarvis.correlation.engine import CorrelationEngine
from jarvis.domain.incident import CorrelationReason
from jarvis.domain.observability import (
    EventSeverity,
    OperationalEvent,
    OperationalEventType,
)


@pytest.fixture
def engine():
    return CorrelationEngine(correlation_window_seconds=900, similarity_threshold=0.35)


def make_event(
    tenant_id: str = "tenant-1",
    timestamp: datetime | None = None,
    source: str = "alertmanager",
    event_type: OperationalEventType = OperationalEventType.ALERT,
    severity: EventSeverity = EventSeverity.CRITICAL,
    service: str | None = "payment-service",
    workload: str | None = "payment-service",
    pod: str | None = None,
    namespace: str | None = "production",
    trace_id: str | None = None,
    correlation_id: str | None = None,
    message: str = "Payment service alert",
    status_attr: str = "firing",
) -> OperationalEvent:
    now = timestamp or datetime.now(timezone.utc)
    return OperationalEvent(
        event_id=str(uuid4()),
        tenant_id=tenant_id,
        timestamp=now,
        source=source,
        event_type=event_type,
        severity=severity,
        environment="production",
        cluster_id="minikube",
        namespace=namespace,
        workload=workload,
        service=service,
        pod=pod,
        message=message,
        trace_id=trace_id,
        correlation_id=correlation_id,
        labels={"alertname": message.split(":")[0], "status": status_attr},
        attributes={"status": status_attr},
        fingerprint=f"fp-{uuid4().hex[:8]}",
    )


def test_cross_tenant_events_score_zero(engine):
    now = datetime.now(timezone.utc)
    e1 = make_event(tenant_id="tenant-a", timestamp=now)
    e2 = make_event(tenant_id="tenant-b", timestamp=now)

    score, reasons, _ = engine.calculate_correlation_score(e1, e2)
    assert score == 0.0
    assert len(reasons) == 0


def test_events_outside_time_window_score_zero(engine):
    t1 = datetime(2026, 10, 1, 10, 0, 0, tzinfo=timezone.utc)
    t2 = t1 + timedelta(seconds=1200)  # 20 min > 15 min window
    e1 = make_event(timestamp=t1)
    e2 = make_event(timestamp=t2)

    score, reasons, details = engine.calculate_correlation_score(e1, e2)
    assert score == 0.0
    assert "outside correlation window" in details


def test_trace_id_provides_strong_correlation(engine):
    now = datetime.now(timezone.utc)
    e1 = make_event(timestamp=now, trace_id="trace-abc-123")
    e2 = make_event(
        timestamp=now + timedelta(seconds=10),
        source="log",
        event_type=OperationalEventType.LOG,
        severity=EventSeverity.ERROR,
        trace_id="trace-abc-123",
    )

    score, reasons, details = engine.calculate_correlation_score(e1, e2)
    assert score >= 0.70  # Trace + Service + Workload + Proximity
    assert CorrelationReason.SAME_TRACE_ID in reasons
    assert "trace-abc-123" in details


def test_kubernetes_topology_relationship(engine):
    now = datetime.now(timezone.utc)
    e1 = make_event(
        timestamp=now,
        workload="payment-service",
        pod=None,
    )
    e2 = make_event(
        timestamp=now + timedelta(seconds=30),
        source="kubernetes",
        event_type=OperationalEventType.KUBERNETES_EVENT,
        workload=None,
        pod="payment-service-7d4f-xyz",
    )

    score, reasons, details = engine.calculate_correlation_score(e1, e2)
    assert score >= engine.similarity_threshold
    assert CorrelationReason.TOPOLOGY_RELATION in reasons
    assert "Topology link" in details


def test_unrelated_workloads_do_not_correlate(engine):
    now = datetime.now(timezone.utc)
    e1 = make_event(
        timestamp=now,
        service="payment-service",
        workload="payment-service",
        namespace="production",
    )
    e2 = make_event(
        timestamp=now + timedelta(seconds=15),
        service="notification-service",
        workload="notification-service",
        namespace="development",  # Different namespace too
    )

    score, _, _ = engine.calculate_correlation_score(e1, e2)
    assert score < engine.similarity_threshold


def test_correlate_groups_related_events_into_single_incident_group(engine):
    now = datetime.now(timezone.utc)
    # Alert
    alert = make_event(
        timestamp=now,
        source="alertmanager",
        event_type=OperationalEventType.ALERT,
        severity=EventSeverity.WARNING,
        service="billing-service",
        workload="billing-service",
        message="BillingLatencyHigh: p95 > 2s",
    )
    # Supporting error log 20 seconds later
    log = make_event(
        timestamp=now + timedelta(seconds=20),
        source="log",
        event_type=OperationalEventType.LOG,
        severity=EventSeverity.CRITICAL,  # Escalates severity!
        service="billing-service",
        workload="billing-service",
        message="Database connection pool timeout in billing-service",
    )
    # Supporting K8s event 45 seconds later
    k8s = make_event(
        timestamp=now + timedelta(seconds=45),
        source="kubernetes",
        event_type=OperationalEventType.KUBERNETES_EVENT,
        severity=EventSeverity.ERROR,
        service="billing-service",
        workload="billing-service",
        pod="billing-service-684f-xyz",
        message="Pod billing-service restarting",
    )

    groups = engine.correlate([alert, log, k8s])
    assert len(groups) == 1
    group = groups[0]

    assert len(group.events) == 3
    assert group.highest_severity == EventSeverity.CRITICAL  # Escalated
    assert len(group.relationships) >= 2
    assert "workload/billing-service" in group.affected_resources
    assert "pod/billing-service-684f-xyz" in group.affected_resources


def test_correlate_handles_out_of_order_events(engine):
    t0 = datetime(2026, 10, 1, 12, 0, 0, tzinfo=timezone.utc)
    e1 = make_event(timestamp=t0 + timedelta(seconds=100), message="Event at +100s")
    e2 = make_event(timestamp=t0, message="Trigger alert at 0s")
    e3 = make_event(timestamp=t0 + timedelta(seconds=50), message="Event at +50s")

    # Ingest in out-of-order sequence [e1, e2, e3]
    groups = engine.correlate([e1, e2, e3])
    assert len(groups) == 1
    assert groups[0].started_at == t0
    assert groups[0].last_observed_at == t0 + timedelta(seconds=100)


def test_correlate_detects_resolved_condition(engine):
    now = datetime.now(timezone.utc)
    alert_firing = make_event(
        timestamp=now,
        message="CPUThrottlingHigh",
        status_attr="firing",
        severity=EventSeverity.WARNING,
    )
    alert_resolved = make_event(
        timestamp=now + timedelta(minutes=5),
        message="CPUThrottlingHigh",
        status_attr="resolved",
        severity=EventSeverity.INFO,
    )

    groups = engine.correlate([alert_firing, alert_resolved])
    assert len(groups) == 1
    assert groups[0].is_resolved is True
