from datetime import datetime, timezone
from uuid import uuid4
import pytest
from pydantic import ValidationError

from jarvis.domain.incident import (
    CorrelationReason,
    EvidenceRelationship,
    Incident,
    IncidentEvidence,
    IncidentStatus,
)
from jarvis.domain.observability import EventSeverity, OperationalEventType


def test_valid_incident_and_evidence_creation():
    now = datetime.now(timezone.utc)
    ev1 = IncidentEvidence(
        event_id="evt-1",
        event_type=OperationalEventType.ALERT,
        severity=EventSeverity.CRITICAL,
        source="alertmanager",
        timestamp=now,
        message="KubePodCrashLooping: payment-service",
        service="payment-service",
        workload="payment-service",
        pod="payment-service-abc-123",
        namespace="production",
        role="trigger",
    )

    ev2 = IncidentEvidence(
        event_id="evt-2",
        event_type=OperationalEventType.LOG,
        severity=EventSeverity.ERROR,
        source="log",
        timestamp=now,
        message="Out of memory in payment processor",
        service="payment-service",
        workload="payment-service",
        pod="payment-service-abc-123",
        namespace="production",
        role="supporting_log",
    )

    rel = EvidenceRelationship(
        source_event_id="evt-1",
        target_event_id="evt-2",
        reasons=[CorrelationReason.SAME_POD, CorrelationReason.SAME_SERVICE],
        confidence_score=0.85,
        details="Same pod and service within time window",
    )

    incident = Incident(
        incident_id=str(uuid4()),
        tenant_id="tenant-alpha",
        status=IncidentStatus.INVESTIGATING,
        severity=EventSeverity.CRITICAL,
        title="[CRITICAL] KubePodCrashLooping in payment-service",
        summary="Pod crashloop in payment-service correlated with OOM container logs.",
        started_at=now,
        last_observed_at=now,
        environment="production",
        cluster_id="minikube",
        namespace="production",
        service="payment-service",
        workload="payment-service",
        affected_resources=["pod/payment-service-abc-123"],
        event_ids=["evt-1", "evt-2"],
        evidence=[ev1, ev2],
        relationships=[rel],
        dedup_key="dedup-payment-crashloop",
    )

    assert incident.tenant_id == "tenant-alpha"
    assert incident.status == IncidentStatus.INVESTIGATING
    assert incident.severity == EventSeverity.CRITICAL
    assert len(incident.evidence) == 2
    assert len(incident.relationships) == 1
    assert incident.relationships[0].confidence_score == 0.85


def test_invalid_incident_confidence_score_out_of_bounds():
    with pytest.raises(ValidationError):
        EvidenceRelationship(
            source_event_id="e1",
            target_event_id="e2",
            reasons=[CorrelationReason.SAME_SERVICE],
            confidence_score=1.5,  # Invalid: > 1.0
        )


def test_incident_status_enum_values():
    assert IncidentStatus.OPEN == "open"
    assert IncidentStatus.INVESTIGATING == "investigating"
    assert IncidentStatus.RESOLVED == "resolved"


def test_incident_tenant_id_required():
    now = datetime.now(timezone.utc)
    with pytest.raises(ValidationError):
        Incident(
            tenant_id="",  # Invalid: empty string
            status=IncidentStatus.OPEN,
            severity=EventSeverity.ERROR,
            title="Title",
            summary="Summary",
            started_at=now,
            last_observed_at=now,
            dedup_key="key",
        )
