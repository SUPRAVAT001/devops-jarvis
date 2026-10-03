from datetime import datetime, timezone
import pytest

from jarvis.domain.observability import (
    EventSeverity,
    OperationalEvent,
    OperationalEventType,
)
from jarvis.observability.adapters.alertmanager import AlertmanagerAdapter
from jarvis.observability.adapters.kubernetes import KubernetesEventAdapter
from jarvis.observability.adapters.log import LogEventAdapter
from jarvis.observability.adapters.metric import MetricAnomalyAdapter
from jarvis.observability.normalizer import (
    EventNormalizer,
    compute_event_fingerprint,
    sanitize_dict,
    sanitize_text,
)


def test_sanitize_text_redacts_tokens_and_keys():
    bearer_sample = "Request failed with Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abc.def and status 401"
    sanitized = sanitize_text(bearer_sample)
    assert "Bearer [REDACTED]" in sanitized
    assert "eyJhbGciOiJIUzI1NiJ9" not in sanitized

    key_sample = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA...\n-----END RSA PRIVATE KEY-----"
    sanitized_key = sanitize_text(key_sample)
    assert sanitized_key == "[REDACTED_PRIVATE_KEY]"

    pw_sample = "Connecting with password='supersecretpass123' to db"
    sanitized_pw = sanitize_text(pw_sample)
    assert "password=[REDACTED]" in sanitized_pw
    assert "supersecretpass123" not in sanitized_pw


def test_sanitize_dict_masks_sensitive_keys():
    payload = {
        "user": "operator-1",
        "api_key": "live-api-key-998877",
        "nested": {
            "token": "secret-token-xyz",
            "safe_param": "normal-value",
        },
        "items": [
            {"password": "secretpassword"},
            "curl -H 'Authorization: Bearer secrettoken123'",
        ],
    }

    sanitized = sanitize_dict(payload)
    assert sanitized["user"] == "operator-1"
    assert sanitized["api_key"] == "[REDACTED]"
    assert sanitized["nested"]["token"] == "[REDACTED]"
    assert sanitized["nested"]["safe_param"] == "normal-value"
    assert sanitized["items"][0]["password"] == "[REDACTED]"
    assert "Bearer [REDACTED]" in sanitized["items"][1]


def test_event_normalizer_enforces_authoritative_tenant():
    now = datetime.now(timezone.utc)
    event = OperationalEvent(
        tenant_id="untrusted-tenant-passed-by-client",
        timestamp=now,
        source="log",
        event_type=OperationalEventType.LOG,
        severity=EventSeverity.INFO,
        message="User authenticated with Bearer secrettoken123",
        labels={"authorization": "Bearer leaked"},
        attributes={"db_password": "supersecretpassword"},
    )

    normalized = EventNormalizer.normalize_event(
        event,
        authoritative_tenant_id="authoritative-tenant-1",
    )

    assert normalized.tenant_id == "authoritative-tenant-1"
    assert "Bearer [REDACTED]" in normalized.message
    assert "secrettoken123" not in normalized.message
    assert "authorization" not in normalized.labels
    assert normalized.attributes["db_password"] == "[REDACTED]"
    assert len(normalized.fingerprint) == 64  # SHA-256


def test_kubernetes_event_adapter_normal():
    adapter = KubernetesEventAdapter()
    raw = {
        "metadata": {
            "name": "nginx-pod.17a2b3c4",
            "namespace": "development",
            "uid": "k8s-uid-001",
            "creationTimestamp": "2026-10-01T12:00:00Z",
        },
        "reason": "Scheduled",
        "message": "Successfully assigned development/nginx-pod to minikube",
        "type": "Normal",
        "involvedObject": {
            "kind": "Pod",
            "name": "nginx-pod-7d465c6f-abc12",
            "namespace": "development",
        },
        "source": {"component": "default-scheduler"},
    }

    event = adapter.normalize(raw, tenant_id="tenant-k8s")
    assert event.source == "kubernetes"
    assert event.event_type == OperationalEventType.KUBERNETES_EVENT
    assert event.severity == EventSeverity.INFO
    assert event.namespace == "development"
    assert event.pod == "nginx-pod-7d465c6f-abc12"
    assert event.workload == "nginx-pod"
    assert event.source_event_id == "k8s-uid-001"


def test_kubernetes_event_adapter_warning_crash():
    adapter = KubernetesEventAdapter()
    raw = {
        "metadata": {"name": "app.123", "namespace": "staging"},
        "reason": "CrashLoopBackOff",
        "message": "Back-off 5m0s restarting failed container=payment-service pod=payment-service-abc",
        "type": "Warning",
        "involvedObject": {
            "kind": "Pod",
            "name": "payment-service-xyz",
            "namespace": "staging",
        },
    }

    event = adapter.normalize(raw, tenant_id="tenant-k8s")
    assert event.severity in (EventSeverity.ERROR, EventSeverity.CRITICAL)
    assert event.event_type == OperationalEventType.KUBERNETES_EVENT


def test_alertmanager_adapter_firing_and_resolved():
    adapter = AlertmanagerAdapter()
    raw_firing = {
        "status": "firing",
        "labels": {
            "alertname": "KubePodCrashLooping",
            "severity": "critical",
            "service": "api-gateway",
            "namespace": "production",
            "pod": "api-gateway-123",
        },
        "annotations": {
            "summary": "Pod api-gateway is crashing",
            "description": "Pod has restarted 10 times in 10 minutes",
        },
        "startsAt": "2026-10-01T10:00:00Z",
        "fingerprint": "alert-fp-111",
    }

    event = adapter.normalize(raw_firing, tenant_id="tenant-alerts")
    assert event.event_type == OperationalEventType.ALERT
    assert event.severity == EventSeverity.CRITICAL
    assert event.service == "api-gateway"
    assert event.namespace == "production"
    assert event.source_event_id == "alert-fp-111"
    assert "is crashing" in event.message

    raw_resolved = dict(raw_firing, status="resolved")
    resolved_event = adapter.normalize(raw_resolved, tenant_id="tenant-alerts")
    assert resolved_event.severity == EventSeverity.INFO


def test_log_event_adapter():
    adapter = LogEventAdapter()
    raw = {
        "level": "error",
        "message": "Failed to connect to database postgres:5432 with password=xyz",
        "timestamp": "2026-10-01T11:00:00Z",
        "service": "auth-service",
        "namespace": "production",
        "trace_id": "trace-888",
    }

    event = adapter.normalize(raw, tenant_id="tenant-logs")
    assert event.event_type == OperationalEventType.LOG
    assert event.severity == EventSeverity.ERROR
    assert event.service == "auth-service"
    assert event.trace_id == "trace-888"
    assert "password=[REDACTED]" in event.message


def test_metric_anomaly_adapter():
    adapter = MetricAnomalyAdapter()
    raw = {
        "metric_name": "http_requests_latency_p95",
        "value": 1.85,
        "threshold": 0.50,
        "condition": ">",
        "severity": "critical",
        "service": "checkout-service",
        "namespace": "production",
    }

    event = adapter.normalize(raw, tenant_id="tenant-metrics")
    assert event.event_type == OperationalEventType.METRIC
    assert event.severity == EventSeverity.CRITICAL
    assert event.service == "checkout-service"
    assert "1.85 > 0.5" in event.message
