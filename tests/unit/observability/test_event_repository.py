from datetime import datetime, timedelta, timezone
from uuid import uuid4
import pytest

from jarvis.domain.observability import (
    EventSeverity,
    OperationalEvent,
    OperationalEventType,
)
from jarvis.observability.normalizer import compute_event_fingerprint
from jarvis.observability.repository import PostgresOperationalEventRepository


@pytest.fixture
def repo():
    return PostgresOperationalEventRepository()


def test_save_and_get_operational_event(repo):
    tenant = f"tenant-{uuid4().hex[:8]}"
    now = datetime.now(timezone.utc)
    fp = compute_event_fingerprint(
        tenant_id=tenant,
        source="kubernetes",
        event_type="kubernetes_event",
        message="Pod nginx scheduled successfully",
    )

    event = OperationalEvent(
        tenant_id=tenant,
        timestamp=now,
        source="kubernetes",
        event_type=OperationalEventType.KUBERNETES_EVENT,
        severity=EventSeverity.INFO,
        namespace="development",
        workload="nginx",
        message="Pod nginx scheduled successfully",
        fingerprint=fp,
    )

    saved, created = repo.save(event)
    assert created is True
    assert saved.event_id == event.event_id
    assert saved.tenant_id == tenant

    fetched = repo.get_by_id(saved.event_id, tenant_id=tenant)
    assert fetched is not None
    assert fetched.event_id == saved.event_id
    assert fetched.message == "Pod nginx scheduled successfully"


def test_duplicate_event_handling(repo):
    tenant = f"tenant-{uuid4().hex[:8]}"
    now = datetime.now(timezone.utc)
    fp = compute_event_fingerprint(
        tenant_id=tenant,
        source="alertmanager",
        event_type="alert",
        message="HighMemoryUsage alert firing",
    )

    event1 = OperationalEvent(
        tenant_id=tenant,
        timestamp=now,
        source="alertmanager",
        event_type=OperationalEventType.ALERT,
        severity=EventSeverity.WARNING,
        message="HighMemoryUsage alert firing",
        fingerprint=fp,
    )

    saved1, created1 = repo.save(event1)
    assert created1 is True

    # Same event with different event_id but identical tenant and fingerprint
    event2 = OperationalEvent(
        tenant_id=tenant,
        timestamp=now + timedelta(seconds=1),
        source="alertmanager",
        event_type=OperationalEventType.ALERT,
        severity=EventSeverity.WARNING,
        message="HighMemoryUsage alert firing",
        fingerprint=fp,
    )

    saved2, created2 = repo.save(event2)
    assert created2 is False
    # Must return the original persisted event ID, avoiding uncontrolled state duplication
    assert saved2.event_id == saved1.event_id

    # Verify database has exactly 1 record for this fingerprint
    events, total = repo.query(tenant)
    assert total == 1
    assert len(events) == 1


def test_cross_tenant_isolation(repo):
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"
    now = datetime.now(timezone.utc)

    event_a = OperationalEvent(
        tenant_id=tenant_a,
        timestamp=now,
        source="log",
        event_type=OperationalEventType.LOG,
        severity=EventSeverity.INFO,
        message="Confidential operational log for tenant A",
        fingerprint=compute_event_fingerprint(
            tenant_id=tenant_a, source="log", event_type="log", message="Confidential log A"
        ),
    )

    event_b = OperationalEvent(
        tenant_id=tenant_b,
        timestamp=now,
        source="log",
        event_type=OperationalEventType.LOG,
        severity=EventSeverity.INFO,
        message="Confidential operational log for tenant B",
        fingerprint=compute_event_fingerprint(
            tenant_id=tenant_b, source="log", event_type="log", message="Confidential log B"
        ),
    )

    saved_a, _ = repo.save(event_a)
    saved_b, _ = repo.save(event_b)

    # Tenant A cannot fetch Tenant B's event by ID
    assert repo.get_by_id(saved_b.event_id, tenant_id=tenant_a) is None
    # Tenant B cannot fetch Tenant A's event by ID
    assert repo.get_by_id(saved_a.event_id, tenant_id=tenant_b) is None

    # Querying tenant A returns only Tenant A's events
    events_a, total_a = repo.query(tenant_a)
    assert total_a == 1
    assert events_a[0].tenant_id == tenant_a
    assert "tenant A" in events_a[0].message

    # Querying tenant B returns only Tenant B's events
    events_b, total_b = repo.query(tenant_b)
    assert total_b == 1
    assert events_b[0].tenant_id == tenant_b
    assert "tenant B" in events_b[0].message


def test_query_deterministic_filtering_and_pagination(repo):
    tenant = f"tenant-filter-{uuid4().hex[:8]}"
    base_time = datetime(2026, 10, 1, 10, 0, 0, tzinfo=timezone.utc)

    # Ingest 5 events with varying types and services
    for i in range(5):
        evt_type = OperationalEventType.ALERT if i % 2 == 0 else OperationalEventType.LOG
        sev = EventSeverity.CRITICAL if i == 0 else EventSeverity.INFO
        svc = "payment-service" if i < 3 else "auth-service"
        event = OperationalEvent(
            tenant_id=tenant,
            timestamp=base_time + timedelta(minutes=i * 10),
            source="test",
            event_type=evt_type,
            severity=sev,
            service=svc,
            correlation_id="corr-99" if i == 2 else None,
            message=f"Event {i} for {svc}",
            fingerprint=f"fp-filter-{tenant}-{i}",
        )
        repo.save(event)

    # Filter by service
    results, total = repo.query(tenant, service="payment-service")
    assert total == 3
    assert len(results) == 3
    for r in results:
        assert r.service == "payment-service"

    # Filter by event_type
    results, total = repo.query(tenant, event_type="alert")
    assert total == 3

    # Filter by severity
    results, total = repo.query(tenant, severity="critical")
    assert total == 1
    assert results[0].severity == EventSeverity.CRITICAL

    # Filter by correlation_id
    results, total = repo.query(tenant, correlation_id="corr-99")
    assert total == 1
    assert results[0].correlation_id == "corr-99"

    # Filter by time range
    results, total = repo.query(
        tenant,
        time_from=base_time + timedelta(minutes=15),
        time_to=base_time + timedelta(minutes=35),
    )
    assert total == 2  # i=2 (20 min) and i=3 (30 min)

    # Test pagination
    paged, total = repo.query(tenant, limit=2, offset=1)
    assert total == 5
    assert len(paged) == 2
