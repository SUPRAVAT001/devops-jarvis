from datetime import datetime, timezone
from uuid import uuid4
import pytest

from jarvis.domain.observability import EventSeverity, OperationalEventType
from jarvis.observability.service import ObservabilityService


@pytest.fixture
def service():
    return ObservabilityService()


def test_end_to_end_telemetry_ingress_and_query_flow(service: ObservabilityService):
    tenant_id = f"tenant-int-{uuid4().hex[:8]}"

    # Ingest 1: Alertmanager Alert
    alert_raw = {
        "status": "firing",
        "labels": {
            "alertname": "KubeContainerOOMKilled",
            "severity": "critical",
            "service": "recommendation-service",
            "namespace": "production",
            "pod": "recommendation-pod-xyz",
        },
        "annotations": {
            "summary": "Container killed by OOM (limit 512Mi)",
        },
        "startsAt": datetime.now(timezone.utc).isoformat(),
        "fingerprint": f"alert-oom-{uuid4().hex[:6]}",
    }
    alert_event, created1 = service.ingest_raw("alertmanager", alert_raw, tenant_id=tenant_id)
    assert created1 is True
    assert alert_event.event_type == OperationalEventType.ALERT
    assert alert_event.severity == EventSeverity.CRITICAL

    # Ingest 2: Application Log with sensitive token
    log_raw = {
        "message": "Out of memory error while caching payload for user 123 with Bearer token_secret_123",
        "level": "error",
        "service": "recommendation-service",
        "namespace": "production",
        "pod": "recommendation-pod-xyz",
        "trace_id": "0af7651916cd43dd8448eb211c80319c",
    }
    log_event, created2 = service.ingest_raw("log", log_raw, tenant_id=tenant_id)
    assert created2 is True
    assert log_event.event_type == OperationalEventType.LOG
    assert "Bearer [REDACTED]" in log_event.message
    assert "token_secret_123" not in log_event.message

    # Ingest 3: Kubernetes Event
    k8s_raw = {
        "metadata": {
            "name": "recommendation-pod.oom",
            "namespace": "production",
            "uid": f"k8s-{uuid4().hex[:8]}",
        },
        "reason": "OOMKilled",
        "message": "Pod was OOMKilled by cgroup",
        "type": "Warning",
        "involvedObject": {
            "kind": "Pod",
            "name": "recommendation-service-7d4f-xyz",
            "namespace": "production",
        },
        "labels": {
            "service": "recommendation-service",
        },
    }
    k8s_event, created3 = service.ingest_raw("kubernetes", k8s_raw, tenant_id=tenant_id)
    assert created3 is True
    assert k8s_event.event_type == OperationalEventType.KUBERNETES_EVENT

    # Ingest duplicate of the alert
    _, created_dup = service.ingest_raw("alertmanager", alert_raw, tenant_id=tenant_id)
    assert created_dup is False

    # Query all events for recommendation-service
    events, total = service.query_events(tenant_id, service="recommendation-service")
    assert total == 3
    assert len(events) == 3

    # Verify event types are all present
    types_found = {e.event_type for e in events}
    assert types_found == {
        OperationalEventType.ALERT,
        OperationalEventType.LOG,
        OperationalEventType.KUBERNETES_EVENT,
    }


def test_safety_invariant_no_execution_controller_or_mutations_triggered(service: ObservabilityService):
    """
    SAFETY INVARIANT CHECK:
    Observability ingress must NEVER trigger tasks, planners, or Kubernetes mutations.
    """
    tenant_id = f"tenant-safe-{uuid4().hex[:8]}"

    # Ingest simulated high-severity critical alert
    alert_raw = {
        "status": "firing",
        "labels": {
            "alertname": "CriticalFailure",
            "severity": "critical",
            "service": "payment-service",
            "namespace": "production",
        },
        "annotations": {
            "summary": "Critical payment failure",
        },
    }

    event, created = service.ingest_raw("alertmanager", alert_raw, tenant_id=tenant_id)
    assert created is True
    assert event.severity == EventSeverity.CRITICAL

    # Verify that the event is stored as an operational event only
    stored = service.get_event(event.event_id, tenant_id=tenant_id)
    assert stored is not None

    # Check that NO task was registered in the database for this tenant
    from sqlalchemy import select
    from jarvis.db.models import TaskModel
    from jarvis.db.session import SessionLocal

    with SessionLocal() as db_session:
        tasks = db_session.execute(
            select(TaskModel).where(TaskModel.tenant_id == tenant_id)
        ).scalars().all()
        assert len(tasks) == 0, "Observability ingress must not create tasks!"
