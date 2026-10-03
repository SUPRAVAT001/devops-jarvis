from datetime import datetime, timezone
import pytest
from pydantic import ValidationError

from jarvis.domain.observability import (
    EventSeverity,
    OperationalEvent,
    OperationalEventType,
)


def test_valid_operational_event_creation():
    now = datetime.now(timezone.utc)
    event = OperationalEvent(
        tenant_id="tenant-alpha",
        timestamp=now,
        source="kubernetes",
        event_type=OperationalEventType.KUBERNETES_EVENT,
        severity=EventSeverity.WARNING,
        environment="production",
        cluster_id="minikube",
        namespace="development",
        workload="payment-service",
        service="payment-service",
        pod="payment-service-589f-xyz",
        message="Back-off restarting failed container",
        labels={"app": "payment", "tier": "backend"},
        attributes={"exit_code": 137},
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        span_id="00f067aa0ba902b7",
        correlation_id="task-123",
        source_event_id="k8s-uid-999",
        fingerprint="fp-abc-123",
    )

    assert event.tenant_id == "tenant-alpha"
    assert event.timestamp == now
    assert event.event_type == OperationalEventType.KUBERNETES_EVENT
    assert event.severity == EventSeverity.WARNING
    assert event.namespace == "development"
    assert event.workload == "payment-service"
    assert event.attributes["exit_code"] == 137


def test_naive_timestamp_automatically_converted_to_utc():
    naive_now = datetime(2026, 10, 1, 12, 0, 0)
    event = OperationalEvent(
        tenant_id="tenant-1",
        timestamp=naive_now,
        source="log",
        event_type=OperationalEventType.LOG,
        severity=EventSeverity.INFO,
        message="Application started",
    )

    assert event.timestamp.tzinfo is not None
    assert event.timestamp.tzinfo == timezone.utc


def test_invalid_event_missing_required_fields():
    with pytest.raises(ValidationError):
        # Missing message and timestamp
        OperationalEvent(
            tenant_id="tenant-1",
            source="log",
            event_type=OperationalEventType.LOG,
            severity=EventSeverity.INFO,
        )


def test_extra_fields_forbidden():
    with pytest.raises(ValidationError):
        OperationalEvent(
            tenant_id="tenant-1",
            timestamp=datetime.now(timezone.utc),
            source="log",
            event_type=OperationalEventType.LOG,
            severity=EventSeverity.INFO,
            message="Test message",
            unauthorized_field="malicious_payload",
        )


def test_invalid_enum_values():
    with pytest.raises(ValidationError):
        OperationalEvent(
            tenant_id="tenant-1",
            timestamp=datetime.now(timezone.utc),
            source="log",
            event_type="UNSUPPORTED_TYPE",  # invalid
            severity=EventSeverity.INFO,
            message="Test",
        )

    with pytest.raises(ValidationError):
        OperationalEvent(
            tenant_id="tenant-1",
            timestamp=datetime.now(timezone.utc),
            source="log",
            event_type=OperationalEventType.LOG,
            severity="SUPER_CRITICAL",  # invalid
            message="Test",
        )
