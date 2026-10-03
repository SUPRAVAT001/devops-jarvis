"""
Deterministic Correlation Engine for DevOps Jarvis Milestone 2 (M2).

Consumes normalized OperationalEvents and performs multi-dimensional correlation
(temporal, identity, topology, and trace) to produce explainable CorrelatedEventGroups
without executing infrastructure mutations or relying on probabilistic LLMs.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
from typing import Sequence
from uuid import uuid4

from jarvis.domain.incident import (
    CorrelationReason,
    EvidenceRelationship,
    IncidentEvidence,
)
from jarvis.domain.observability import (
    EventSeverity,
    OperationalEvent,
    OperationalEventType,
)

SEVERITY_WEIGHT = {
    EventSeverity.DEBUG: 1,
    EventSeverity.INFO: 2,
    EventSeverity.WARNING: 3,
    EventSeverity.ERROR: 4,
    EventSeverity.CRITICAL: 5,
}

WEIGHT_TO_SEVERITY = {v: k for k, v in SEVERITY_WEIGHT.items()}


@dataclass
class CorrelatedEventGroup:
    """A cluster of operational events deterministically bound by correlation rules."""

    dedup_key: str
    tenant_id: str
    environment: str
    cluster_id: str
    primary_event: OperationalEvent
    events: list[OperationalEvent] = field(default_factory=list)
    relationships: list[EvidenceRelationship] = field(default_factory=list)
    highest_severity: EventSeverity = EventSeverity.INFO
    service: str | None = None
    workload: str | None = None
    namespace: str | None = None
    affected_resources: list[str] = field(default_factory=list)
    is_resolved: bool = False
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    last_observed_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class CorrelationEngine:
    """
    Deterministic rule-based correlation engine.

    Correlates OperationalEvent instances across temporal windows, identity,
    topology, and distributed trace context.
    """

    def __init__(
        self,
        correlation_window_seconds: int = 900,
        similarity_threshold: float = 0.35,
    ) -> None:
        self.correlation_window_seconds = correlation_window_seconds
        self.similarity_threshold = similarity_threshold

    def calculate_correlation_score(
        self,
        event1: OperationalEvent,
        event2: OperationalEvent,
    ) -> tuple[float, list[CorrelationReason], str]:
        """
        Compute deterministic correlation confidence and reasons between two events.

        Returns (score, reasons, details_explanation).
        """
        # Hard isolation: cross-tenant events never correlate
        if event1.tenant_id != event2.tenant_id:
            return 0.0, [], "Cross-tenant events cannot correlate."

        # Hard constraint: temporal window
        delta_seconds = abs((event1.timestamp - event2.timestamp).total_seconds())
        if delta_seconds > self.correlation_window_seconds:
            return 0.0, [], f"Events outside correlation window ({delta_seconds:.0f}s > {self.correlation_window_seconds}s)."

        score = 0.0
        reasons: list[CorrelationReason] = []
        details: list[str] = []

        # 1. Distributed Trace Match (strongest signal)
        if event1.trace_id and event2.trace_id and event1.trace_id == event2.trace_id:
            score += 0.40
            reasons.append(CorrelationReason.SAME_TRACE_ID)
            details.append(f"Matching trace_id '{event1.trace_id}'")

        # 2. Correlation ID Match
        if event1.correlation_id and event2.correlation_id and event1.correlation_id == event2.correlation_id:
            score += 0.30
            reasons.append(CorrelationReason.SAME_CORRELATION_ID)
            details.append(f"Matching correlation_id '{event1.correlation_id}'")

        # 3. Exact Pod Match
        if event1.pod and event2.pod and event1.pod == event2.pod:
            score += 0.30
            reasons.append(CorrelationReason.SAME_POD)
            details.append(f"Matching pod '{event1.pod}'")

        # 4. Workload Match
        if event1.workload and event2.workload and event1.workload == event2.workload:
            score += 0.25
            reasons.append(CorrelationReason.SAME_WORKLOAD)
            details.append(f"Matching workload '{event1.workload}'")

        # 5. Service Match
        if event1.service and event2.service and event1.service == event2.service:
            score += 0.20
            reasons.append(CorrelationReason.SAME_SERVICE)
            details.append(f"Matching service '{event1.service}'")

        # 6. Kubernetes Topology Relationship (Pod belongs to Workload)
        if (
            CorrelationReason.SAME_POD not in reasons
            and (
                (event1.pod and event2.workload and event1.pod.startswith(f"{event2.workload}-"))
                or (event2.pod and event1.workload and event2.pod.startswith(f"{event1.workload}-"))
            )
        ):
            score += 0.20
            reasons.append(CorrelationReason.TOPOLOGY_RELATION)
            details.append("Topology link: pod derives from deployment workload")

        # 7. Namespace Match
        if event1.namespace and event2.namespace and event1.namespace == event2.namespace:
            score += 0.05
            reasons.append(CorrelationReason.SAME_NAMESPACE)

        # 8. Temporal Proximity Factor (boost up to 0.10 for very close events)
        temporal_factor = max(0.0, 0.10 * (1.0 - (delta_seconds / self.correlation_window_seconds)))
        score += temporal_factor
        reasons.append(CorrelationReason.TEMPORAL_PROXIMITY)

        final_score = min(1.0, round(score, 4))
        return final_score, reasons, "; ".join(details)

    def is_trigger_event(self, event: OperationalEvent) -> bool:
        """Identify if an event represents a trigger that can originate an incident."""
        if event.event_type == OperationalEventType.ALERT:
            # Firing alerts are triggers
            return event.attributes.get("status") != "resolved"
        if event.severity in (EventSeverity.CRITICAL, EventSeverity.ERROR):
            return True
        if event.event_type == OperationalEventType.KUBERNETES_EVENT:
            reason = str(event.labels.get("reason", "")).lower()
            return "backoff" in reason or "fail" in reason or "killing" in reason or "oom" in reason
        return False

    def is_resolution_event(self, event: OperationalEvent) -> bool:
        """Identify if an event represents a resolution or recovery."""
        if event.event_type == OperationalEventType.ALERT:
            return event.attributes.get("status") == "resolved"
        msg = event.message.lower()
        return "resolved" in msg or "healthy" in msg or "recovered" in msg

    def compute_incident_dedup_key(
        self,
        tenant_id: str,
        environment: str,
        service: str | None,
        workload: str | None,
        namespace: str | None,
        trigger_signature: str,
    ) -> str:
        """Generate a deterministic identity signature for an incident."""
        scope = service or workload or namespace or "global"
        seed = f"{tenant_id}:{environment}:{scope}:{trigger_signature.strip()}"
        return hashlib.sha256(seed.encode("utf-8")).hexdigest()

    def correlate(
        self,
        events: Sequence[OperationalEvent],
    ) -> list[CorrelatedEventGroup]:
        """
        Group events into deterministic CorrelatedEventGroups.

        All events must belong to the same tenant.
        """
        if not events:
            return []

        tenant_ids = {e.tenant_id for e in events}
        if len(tenant_ids) > 1:
            raise ValueError(f"CorrelationEngine expects events for a single tenant, got {tenant_ids}")

        tenant_id = events[0].tenant_id

        # Sort events chronologically
        sorted_events = sorted(events, key=lambda e: e.timestamp)

        # 1. Identify primary trigger events
        triggers = [e for e in sorted_events if self.is_trigger_event(e)]
        non_triggers = [e for e in sorted_events if not self.is_trigger_event(e)]

        # If no explicit triggers, evaluate highest severity events as triggers
        if not triggers:
            max_sev = max(SEVERITY_WEIGHT[e.severity] for e in sorted_events)
            if max_sev >= SEVERITY_WEIGHT[EventSeverity.WARNING]:
                triggers = [e for e in sorted_events if SEVERITY_WEIGHT[e.severity] == max_sev]
                non_triggers = [e for e in sorted_events if e not in triggers]
            else:
                return []

        groups: list[CorrelatedEventGroup] = []

        for trigger in triggers:
            # Determine trigger signature for deduplication
            trigger_sig = (
                trigger.labels.get("alertname")
                or trigger.labels.get("reason")
                or trigger.message.split(":")[0]
            )

            target_service = trigger.service
            target_workload = trigger.workload
            target_namespace = trigger.namespace

            dedup_key = self.compute_incident_dedup_key(
                tenant_id=tenant_id,
                environment=trigger.environment,
                service=target_service,
                workload=target_workload,
                namespace=target_namespace,
                trigger_signature=trigger_sig,
            )

            # Check if this trigger merges into an already formed group
            matched_group: CorrelatedEventGroup | None = None
            for g in groups:
                if g.dedup_key == dedup_key:
                    matched_group = g
                    break
                # Or check similarity with primary event
                score, reasons, details = self.calculate_correlation_score(g.primary_event, trigger)
                if score >= self.similarity_threshold:
                    matched_group = g
                    rel = EvidenceRelationship(
                        source_event_id=g.primary_event.event_id,
                        target_event_id=trigger.event_id,
                        reasons=reasons,
                        confidence_score=score,
                        details=details,
                        created_at=datetime.now(timezone.utc),
                    )
                    g.relationships.append(rel)
                    break

            if matched_group is not None:
                matched_group.events.append(trigger)
                if SEVERITY_WEIGHT[trigger.severity] > SEVERITY_WEIGHT[matched_group.highest_severity]:
                    matched_group.highest_severity = trigger.severity
                matched_group.last_observed_at = max(matched_group.last_observed_at, trigger.timestamp)
                continue

            # Create a new group
            group = CorrelatedEventGroup(
                dedup_key=dedup_key,
                tenant_id=tenant_id,
                environment=trigger.environment,
                cluster_id=trigger.cluster_id,
                primary_event=trigger,
                events=[trigger],
                relationships=[],
                highest_severity=trigger.severity,
                service=target_service,
                workload=target_workload,
                namespace=target_namespace,
                started_at=trigger.timestamp,
                last_observed_at=trigger.timestamp,
            )
            groups.append(group)

        # 2. Correlate supporting events into groups
        for event in non_triggers:
            for g in groups:
                score, reasons, details = self.calculate_correlation_score(g.primary_event, event)
                if score >= self.similarity_threshold:
                    g.events.append(event)
                    rel = EvidenceRelationship(
                        source_event_id=g.primary_event.event_id,
                        target_event_id=event.event_id,
                        reasons=reasons,
                        confidence_score=score,
                        details=details,
                        created_at=datetime.now(timezone.utc),
                    )
                    g.relationships.append(rel)
                    if SEVERITY_WEIGHT[event.severity] > SEVERITY_WEIGHT[g.highest_severity]:
                        g.highest_severity = event.severity
                    g.last_observed_at = max(g.last_observed_at, event.timestamp)
                    break

        # 3. Post-process groups: affected resources & resolution status
        for g in groups:
            resources: set[str] = set()
            for e in g.events:
                if e.workload:
                    resources.add(f"workload/{e.workload}")
                if e.pod:
                    resources.add(f"pod/{e.pod}")
                if e.service:
                    resources.add(f"service/{e.service}")
            g.affected_resources = sorted(resources)

            # Check if resolved
            has_resolution = any(self.is_resolution_event(e) for e in g.events)
            latest_event = max(g.events, key=lambda e: e.timestamp)
            if has_resolution and self.is_resolution_event(latest_event):
                g.is_resolved = True

        return groups
