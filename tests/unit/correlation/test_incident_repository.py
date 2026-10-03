from datetime import datetime, timedelta, timezone
from uuid import uuid4
import pytest

from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.incident import (
    CorrelationReason,
    EvidenceRelationship,
    Incident,
    IncidentEvidence,
    IncidentStatus,
)
from jarvis.domain.observability import EventSeverity, OperationalEventType


@pytest.fixture
def repo():
    return PostgresIncidentRepository()


def make_test_incident(tenant_id: str, dedup_key: str | None = None) -> Incident:
    now = datetime.now(timezone.utc)
    ev_id = str(uuid4())
    ev = IncidentEvidence(
        event_id=ev_id,
        event_type=OperationalEventType.ALERT,
        severity=EventSeverity.CRITICAL,
        source="alertmanager",
        timestamp=now,
        message="KubePodCrashLooping: order-service",
        service="order-service",
        workload="order-service",
        pod="order-service-xyz",
        role="trigger",
    )

    return Incident(
        incident_id=str(uuid4()),
        tenant_id=tenant_id,
        status=IncidentStatus.OPEN,
        severity=EventSeverity.CRITICAL,
        title="[CRITICAL] KubePodCrashLooping in order-service",
        summary="Pod crashloop in order-service",
        started_at=now,
        last_observed_at=now,
        environment="production",
        cluster_id="minikube",
        service="order-service",
        workload="order-service",
        affected_resources=["pod/order-service-xyz"],
        event_ids=[ev_id],
        evidence=[ev],
        relationships=[],
        dedup_key=dedup_key or f"dedup-{uuid4().hex[:8]}",
    )


def test_save_and_get_incident_with_evidence_and_relationships(repo):
    tenant = f"tenant-{uuid4().hex[:8]}"
    incident = make_test_incident(tenant)

    # Add a supporting evidence item and relationship
    ev2 = IncidentEvidence(
        event_id="evt-sub-2",
        event_type=OperationalEventType.LOG,
        severity=EventSeverity.ERROR,
        source="log",
        timestamp=incident.started_at,
        message="Crash in order processor",
        service="order-service",
        role="supporting_log",
    )
    incident.evidence.append(ev2)
    incident.event_ids.append("evt-sub-2")

    rel = EvidenceRelationship(
        source_event_id=incident.evidence[0].event_id,
        target_event_id="evt-sub-2",
        reasons=[CorrelationReason.SAME_SERVICE],
        confidence_score=0.75,
        details="Same service within window",
    )
    incident.relationships.append(rel)

    saved = repo.save(incident)
    assert saved.incident_id == incident.incident_id

    fetched = repo.get_by_id(incident.incident_id, tenant_id=tenant)
    assert fetched is not None
    assert fetched.incident_id == incident.incident_id
    assert fetched.title == incident.title
    assert len(fetched.evidence) == 2
    assert len(fetched.relationships) == 1
    assert fetched.relationships[0].confidence_score == 0.75


def test_find_active_by_dedup_key(repo):
    tenant = f"tenant-{uuid4().hex[:8]}"
    dedup = f"dedup-{uuid4().hex[:8]}"
    incident = make_test_incident(tenant, dedup_key=dedup)
    repo.save(incident)

    found = repo.find_active_by_dedup_key(dedup, tenant_id=tenant)
    assert found is not None
    assert found.incident_id == incident.incident_id

    # If marked resolved, it should not be found as active
    resolved_incident = found.model_copy(
        update={"status": IncidentStatus.RESOLVED, "resolved_at": datetime.now(timezone.utc)}
    )
    repo.update(resolved_incident)

    found_after_resolve = repo.find_active_by_dedup_key(dedup, tenant_id=tenant)
    assert found_after_resolve is None


def test_update_appends_evidence_without_duplicates(repo):
    tenant = f"tenant-{uuid4().hex[:8]}"
    incident = make_test_incident(tenant)
    repo.save(incident)

    # New evidence
    new_ev = IncidentEvidence(
        event_id=str(uuid4()),
        event_type=OperationalEventType.KUBERNETES_EVENT,
        severity=EventSeverity.ERROR,
        source="kubernetes",
        timestamp=incident.last_observed_at + timedelta(minutes=2),
        message="Back-off restarting container",
        service="order-service",
    )

    updated = incident.model_copy(
        update={
            "status": IncidentStatus.INVESTIGATING,
            "last_observed_at": new_ev.timestamp,
            "event_ids": incident.event_ids + [new_ev.event_id],
            "evidence": incident.evidence + [new_ev],
        }
    )
    repo.update(updated)

    fetched = repo.get_by_id(incident.incident_id, tenant_id=tenant)
    assert fetched is not None
    assert fetched.status == IncidentStatus.INVESTIGATING
    assert len(fetched.evidence) == 2


def test_cross_tenant_incident_isolation(repo):
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"

    inc_a = make_test_incident(tenant_a)
    inc_b = make_test_incident(tenant_b)

    repo.save(inc_a)
    repo.save(inc_b)

    # Tenant A cannot see Tenant B's incident
    assert repo.get_by_id(inc_b.incident_id, tenant_id=tenant_a) is None
    # Tenant B cannot see Tenant A's incident
    assert repo.get_by_id(inc_a.incident_id, tenant_id=tenant_b) is None

    # Querying tenant A returns only Tenant A's incidents
    results_a, total_a = repo.query(tenant_a)
    assert total_a == 1
    assert results_a[0].tenant_id == tenant_a

    # Querying tenant B returns only Tenant B's incidents
    results_b, total_b = repo.query(tenant_b)
    assert total_b == 1
    assert results_b[0].tenant_id == tenant_b


def test_query_incident_filters_and_pagination(repo):
    tenant = f"tenant-{uuid4().hex[:8]}"
    base_time = datetime(2026, 10, 1, 8, 0, 0, tzinfo=timezone.utc)

    for i in range(4):
        now = base_time + timedelta(minutes=i * 15)
        inc = Incident(
            incident_id=str(uuid4()),
            tenant_id=tenant,
            status=IncidentStatus.OPEN if i < 2 else IncidentStatus.RESOLVED,
            severity=EventSeverity.CRITICAL if i == 0 else EventSeverity.WARNING,
            title=f"Incident {i}",
            summary="Test incident",
            started_at=now,
            last_observed_at=now,
            service="auth-service" if i % 2 == 0 else "cart-service",
            dedup_key=f"dedup-{tenant}-{i}",
        )
        repo.save(inc)

    # Filter by status=open
    results, total = repo.query(tenant, status="open")
    assert total == 2
    for r in results:
        assert r.status == IncidentStatus.OPEN

    # Filter by service=auth-service
    results, total = repo.query(tenant, service="auth-service")
    assert total == 2
    for r in results:
        assert r.service == "auth-service"

    # Filter by severity=critical
    results, total = repo.query(tenant, severity="critical")
    assert total == 1
    assert results[0].severity == EventSeverity.CRITICAL

    # Pagination
    paged, total = repo.query(tenant, limit=2, offset=1)
    assert total == 4
    assert len(paged) == 2
