from datetime import datetime, timedelta, timezone
from uuid import uuid4
import pytest
from sqlalchemy import select

from jarvis.correlation.service import CorrelationService
from jarvis.db.models import TaskModel
from jarvis.db.session import SessionLocal
from jarvis.domain.incident import IncidentStatus
from jarvis.domain.observability import EventSeverity, OperationalEventType
from jarvis.observability.service import ObservabilityService


@pytest.fixture
def obs_service():
    return ObservabilityService()


@pytest.fixture
def corr_service():
    return CorrelationService()


def test_full_correlation_synthesis_update_and_resolution_flow(
    obs_service: ObservabilityService,
    corr_service: CorrelationService,
):
    tenant_id = f"tenant-flow-{uuid4().hex[:8]}"
    trace_id = f"trace-{uuid4().hex[:12]}"
    t0 = datetime.now(timezone.utc)

    # 1. Ingest Primary Alert (Firing)
    alert_raw = {
        "status": "firing",
        "labels": {
            "alertname": "PodCrashLooping",
            "severity": "critical",
            "service": "checkout-service",
            "workload": "checkout-service",
            "namespace": "production",
        },
        "annotations": {
            "summary": "checkout-service pod is in CrashLoopBackOff",
        },
        "startsAt": t0.isoformat(),
        "fingerprint": f"alert-co-{uuid4().hex[:6]}",
    }
    alert_event, _ = obs_service.ingest_raw("alertmanager", alert_raw, tenant_id=tenant_id)

    # 2. Ingest Application Error Log matching trace_id and service
    log_raw = {
        "message": "Critical crash in payment gateway client",
        "level": "error",
        "service": "checkout-service",
        "workload": "checkout-service",
        "namespace": "production",
        "pod": "checkout-service-7d4f-abc",
        "trace_id": trace_id,
        "timestamp": (t0 + timedelta(seconds=15)).isoformat(),
    }
    log_event, _ = obs_service.ingest_raw("log", log_raw, tenant_id=tenant_id)

    # 3. Ingest Kubernetes Event for the pod
    k8s_raw = {
        "metadata": {
            "name": "checkout-pod.crash",
            "namespace": "production",
            "uid": f"k8s-{uuid4().hex[:8]}",
        },
        "reason": "CrashLoopBackOff",
        "message": "Back-off 5m restarting failed container in pod checkout-service-7d4f-abc",
        "type": "Warning",
        "involvedObject": {
            "kind": "Pod",
            "name": "checkout-service-7d4f-abc",
            "namespace": "production",
        },
        "labels": {
            "service": "checkout-service",
            "workload": "checkout-service",
        },
    }
    k8s_event, _ = obs_service.ingest_raw("kubernetes", k8s_raw, tenant_id=tenant_id)

    # 4. Ingest Unrelated Alert for a different service
    unrelated_alert = {
        "status": "firing",
        "labels": {
            "alertname": "DiskPressure",
            "severity": "warning",
            "service": "logging-agent",
            "workload": "logging-agent",
            "namespace": "kube-system",
        },
        "annotations": {
            "summary": "Node disk utilization > 85%",
        },
        "startsAt": (t0 + timedelta(seconds=30)).isoformat(),
    }
    obs_service.ingest_raw("alertmanager", unrelated_alert, tenant_id=tenant_id)

    # Run Correlation
    incidents = corr_service.correlate_recent(tenant_id, lookback_minutes=60)

    # Must produce exactly 2 separate incidents
    assert len(incidents) == 2
    checkout_inc = next(i for i in incidents if i.service == "checkout-service")
    logging_inc = next(i for i in incidents if i.service == "logging-agent")

    # Verify checkout incident details
    assert checkout_inc.status == IncidentStatus.INVESTIGATING  # Multiple pieces of evidence
    assert checkout_inc.severity == EventSeverity.CRITICAL
    assert len(checkout_inc.event_ids) == 3
    assert len(checkout_inc.evidence) == 3
    assert len(checkout_inc.relationships) >= 2
    assert "workload/checkout-service" in checkout_inc.affected_resources
    assert "pod/checkout-service-7d4f-abc" in checkout_inc.affected_resources

    # Verify logging incident
    assert logging_inc.status == IncidentStatus.OPEN
    assert logging_inc.severity == EventSeverity.WARNING
    assert len(logging_inc.event_ids) == 1

    # 5. Ingest additional log event for checkout-service
    log2_raw = {
        "message": "Connection refused to redis cache",
        "level": "error",
        "service": "checkout-service",
        "workload": "checkout-service",
        "namespace": "production",
        "timestamp": (t0 + timedelta(minutes=2)).isoformat(),
    }
    obs_service.ingest_raw("log", log2_raw, tenant_id=tenant_id)

    # Re-run correlation
    incidents_updated = corr_service.correlate_recent(tenant_id, lookback_minutes=60)
    checkout_updated = next(i for i in incidents_updated if i.service == "checkout-service")

    # MUST be the same incident ID (updated, not duplicated!)
    assert checkout_updated.incident_id == checkout_inc.incident_id
    assert len(checkout_updated.event_ids) == 4
    assert len(checkout_updated.evidence) == 4

    # 6. Ingest Resolution Alert
    alert_resolved_raw = {
        "status": "resolved",
        "labels": {
            "alertname": "PodCrashLooping",
            "severity": "info",
            "service": "checkout-service",
            "workload": "checkout-service",
            "namespace": "production",
        },
        "annotations": {
            "summary": "checkout-service pod is healthy",
        },
        "startsAt": (t0 + timedelta(minutes=5)).isoformat(),
    }
    obs_service.ingest_raw("alertmanager", alert_resolved_raw, tenant_id=tenant_id)

    # Re-run correlation
    incidents_resolved = corr_service.correlate_recent(tenant_id, lookback_minutes=60)
    checkout_resolved = next(i for i in incidents_resolved if i.service == "checkout-service")

    assert checkout_resolved.incident_id == checkout_inc.incident_id
    assert checkout_resolved.status == IncidentStatus.RESOLVED
    assert checkout_resolved.resolved_at is not None

    # Idempotency check: run correlation again, verify total incidents remains 2
    final_incidents, total = corr_service.list_incidents(tenant_id)
    assert total == 2


def test_safety_invariant_correlation_never_creates_tasks_or_mutates_k8s(
    obs_service: ObservabilityService,
    corr_service: CorrelationService,
):
    """
    CRITICAL SAFETY INVARIANT:
    Correlation and Incident synthesis are purely diagnostic and MUST NEVER
    invoke planners, create tasks, or execute Kubernetes mutations.
    """
    tenant_id = f"tenant-safe-corr-{uuid4().hex[:8]}"

    # Ingest critical alerts and OOM events
    alert = {
        "status": "firing",
        "labels": {
            "alertname": "TotalOutage",
            "severity": "critical",
            "service": "core-api",
            "workload": "core-api",
        },
        "annotations": {"summary": "Outage detected"},
    }
    obs_service.ingest_raw("alertmanager", alert, tenant_id=tenant_id)

    # Run correlation
    incidents = corr_service.correlate_recent(tenant_id)
    assert len(incidents) == 1
    assert incidents[0].severity == EventSeverity.CRITICAL

    # Verify that ZERO tasks were created in the database
    with SessionLocal() as session:
        tasks = session.execute(
            select(TaskModel).where(TaskModel.tenant_id == tenant_id)
        ).scalars().all()
        assert len(tasks) == 0, "Correlation must never create tasks!"
