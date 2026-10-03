"""
Unit tests for RCA evidence selection and dependency context building.
"""

from datetime import datetime, timezone

from jarvis.domain.incident import Incident, IncidentEvidence, IncidentStatus
from jarvis.domain.observability import EventSeverity, OperationalEventType
from jarvis.rca.context import DependencyContextBuilder, EvidenceSelector


def _make_incident_with_evidence(count: int = 10) -> Incident:
    now = datetime.now(timezone.utc)
    evidence = [
        IncidentEvidence(
            event_id=f"evt-{i}",
            event_type=OperationalEventType.LOG,
            severity=EventSeverity.ERROR if i % 2 == 0 else EventSeverity.INFO,
            source="loki",
            timestamp=now,
            message=f"Log message number {i} " + ("x" * 600 if i == 0 else ""),
            service="payment-service",
            workload="payment-service",
            pod=f"payment-service-pod-{i % 3}",
            role="trigger" if i == 0 else "supporting",
        )
        for i in range(count)
    ]
    return Incident(
        incident_id="inc-test-1",
        tenant_id="tenant-1",
        status=IncidentStatus.OPEN,
        severity=EventSeverity.ERROR,
        title="Payment Service Failure",
        summary="Service experiencing issues",
        started_at=now,
        last_observed_at=now,
        service="payment-service",
        workload="payment-service",
        namespace="default",
        evidence=evidence,
        dedup_key="dedup-1",
    )


def test_evidence_selector_truncates_and_bounds():
    incident = _make_incident_with_evidence(count=15)
    selector = EvidenceSelector(max_events=5, max_message_chars=100)

    selected_evidence, refs = selector.select(incident)

    assert len(selected_evidence) == 5
    assert len(refs) == 5
    # Trigger event should be preserved
    assert any(e.role == "trigger" for e in selected_evidence)
    # Long message should be truncated
    trigger_item = next(e for e in selected_evidence if e.role == "trigger")
    assert len(trigger_item.message) <= 120  # truncated with suffix
    assert "[truncated]" in trigger_item.message


def test_dependency_context_builder():
    incident = _make_incident_with_evidence(count=5)
    builder = DependencyContextBuilder()

    dep_ctx = builder.build(incident, incident.evidence)

    assert len(dep_ctx.nodes) >= 3  # service, deployment, pods
    kinds = {n.kind for n in dep_ctx.nodes}
    assert "service" in kinds
    assert "deployment" in kinds
    assert "pod" in kinds

    # Edges should include manages and runs_on
    rels = {e.relationship for e in dep_ctx.edges}
    assert "manages" in rels
    assert "runs_on" in rels
