"""
Correlation Service and Incident Synthesis Boundary for DevOps Jarvis Milestone 2 (M2).

Coordinates event retrieval, deterministic correlation clustering, incident deduplication,
and state transitions without executing infrastructure changes.
"""

from datetime import datetime, timedelta, timezone
import logging
from typing import Sequence
from uuid import uuid4

from jarvis.correlation.engine import CorrelationEngine, CorrelatedEventGroup
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.incident import (
    Incident,
    IncidentEvidence,
    IncidentStatus,
)
from jarvis.domain.observability import (
    EventSeverity,
    OperationalEvent,
    OperationalEventType,
)
from jarvis.observability.repository import PostgresOperationalEventRepository

logger = logging.getLogger("jarvis.correlation.service")


class CorrelationService:
    """Service boundary for operational event correlation and incident lifecycle."""

    def __init__(
        self,
        event_repository: PostgresOperationalEventRepository | None = None,
        incident_repository: PostgresIncidentRepository | None = None,
        correlation_engine: CorrelationEngine | None = None,
    ) -> None:
        self.event_repo = event_repository or PostgresOperationalEventRepository()
        self.incident_repo = incident_repository or PostgresIncidentRepository()
        self.engine = correlation_engine or CorrelationEngine()

    def _synthesize_title(self, group: CorrelatedEventGroup) -> str:
        """Deterministic title generation from primary trigger and scope."""
        scope = group.service or group.workload or group.namespace or "infrastructure"
        trigger = group.primary_event
        sig = trigger.labels.get("alertname") or trigger.labels.get("reason") or trigger.message.split(":")[0]
        return f"[{group.highest_severity.value.upper()}] {sig} in {scope}"

    def _synthesize_summary(self, group: CorrelatedEventGroup) -> str:
        """Deterministic structured summary of the incident condition."""
        scope = group.service or group.workload or group.namespace or "infrastructure"
        ev_types = [e.event_type.value for e in group.events]
        type_summary = ", ".join(f"{t}: {ev_types.count(t)}" for t in sorted(set(ev_types)))

        return (
            f"Incident detected in {scope} ({group.environment}). "
            f"Triggered by {group.primary_event.source} event: '{group.primary_event.message}'. "
            f"Correlated evidence count: {len(group.events)} ({type_summary})."
        )

    def _to_evidence(self, event: OperationalEvent, is_trigger: bool) -> IncidentEvidence:
        """Map an OperationalEvent to structured IncidentEvidence."""
        role = "trigger" if is_trigger else f"supporting_{event.event_type.value}"
        return IncidentEvidence(
            event_id=event.event_id,
            event_type=event.event_type,
            severity=event.severity,
            source=event.source,
            timestamp=event.timestamp,
            message=event.message,
            service=event.service,
            workload=event.workload,
            pod=event.pod,
            namespace=event.namespace,
            trace_id=event.trace_id,
            correlation_id=event.correlation_id,
            role=role,
        )

    def correlate_events(
        self,
        tenant_id: str,
        events: Sequence[OperationalEvent],
    ) -> list[Incident]:
        """
        Process a list of operational events, synthesize or update incidents deterministically.

        Ensures deduplication by dedup_key and atomic persistence.
        """
        if not events:
            return []

        # Filter strictly by tenant_id
        scoped_events = [e for e in events if e.tenant_id == tenant_id]
        if not scoped_events:
            return []

        groups = self.engine.correlate(scoped_events)
        result_incidents: list[Incident] = []

        now = datetime.now(timezone.utc)

        for group in groups:
            existing = self.incident_repo.find_active_by_dedup_key(
                group.dedup_key,
                tenant_id=tenant_id,
            )

            if existing is not None:
                # Update existing active incident
                existing_ev_ids = set(existing.event_ids)
                new_events = [e for e in group.events if e.event_id not in existing_ev_ids]

                if not new_events and not group.is_resolved:
                    result_incidents.append(existing)
                    continue

                # Merge event IDs
                all_event_ids = sorted(existing_ev_ids.union(e.event_id for e in group.events))

                # Merge evidence
                evidence_list = list(existing.evidence)
                for e in new_events:
                    evidence_list.append(self._to_evidence(e, is_trigger=(e.event_id == group.primary_event.event_id)))

                # Merge relationships
                rel_list = list(existing.relationships)
                existing_rel_ids = {r.relationship_id for r in rel_list}
                for r in group.relationships:
                    if r.relationship_id not in existing_rel_ids:
                        rel_list.append(r)

                # Merge resources
                all_resources = sorted(set(existing.affected_resources).union(group.affected_resources))

                # Merge trace / correlation IDs
                all_traces = sorted(set(existing.trace_ids).union(e.trace_id for e in group.events if e.trace_id))
                all_corrs = sorted(set(existing.correlation_ids).union(e.correlation_id for e in group.events if e.correlation_id))

                # Severity escalation if new evidence has higher severity
                from jarvis.correlation.engine import SEVERITY_WEIGHT, WEIGHT_TO_SEVERITY
                max_sev_weight = max(
                    SEVERITY_WEIGHT[existing.severity],
                    SEVERITY_WEIGHT[group.highest_severity],
                )
                updated_severity = WEIGHT_TO_SEVERITY[max_sev_weight]

                # Lifecycle state transition
                if group.is_resolved:
                    updated_status = IncidentStatus.RESOLVED
                    resolved_at = now
                elif len(evidence_list) > 1:
                    updated_status = IncidentStatus.INVESTIGATING
                    resolved_at = existing.resolved_at
                else:
                    updated_status = existing.status
                    resolved_at = existing.resolved_at

                updated_incident = existing.model_copy(
                    update={
                        "status": updated_status,
                        "severity": updated_severity,
                        "last_observed_at": max(existing.last_observed_at, group.last_observed_at),
                        "resolved_at": resolved_at,
                        "affected_resources": all_resources,
                        "event_ids": all_event_ids,
                        "trace_ids": all_traces,
                        "correlation_ids": all_corrs,
                        "evidence": evidence_list,
                        "relationships": rel_list,
                    }
                )
                saved = self.incident_repo.update(updated_incident)
                result_incidents.append(saved)

            else:
                # Synthesize new Incident
                evidence_list = [
                    self._to_evidence(e, is_trigger=(e.event_id == group.primary_event.event_id))
                    for e in group.events
                ]

                all_traces = sorted({e.trace_id for e in group.events if e.trace_id})
                all_corrs = sorted({e.correlation_id for e in group.events if e.correlation_id})

                if group.is_resolved:
                    status = IncidentStatus.RESOLVED
                    resolved_at = now
                elif len(group.events) > 1:
                    status = IncidentStatus.INVESTIGATING
                    resolved_at = None
                else:
                    status = IncidentStatus.OPEN
                    resolved_at = None

                title = self._synthesize_title(group)
                summary = self._synthesize_summary(group)

                new_incident = Incident(
                    incident_id=str(uuid4()),
                    tenant_id=tenant_id,
                    status=status,
                    severity=group.highest_severity,
                    title=title,
                    summary=summary,
                    started_at=group.started_at,
                    last_observed_at=group.last_observed_at,
                    resolved_at=resolved_at,
                    environment=group.environment,
                    cluster_id=group.cluster_id,
                    namespace=group.namespace,
                    service=group.service,
                    workload=group.workload,
                    affected_resources=group.affected_resources,
                    event_ids=[e.event_id for e in group.events],
                    correlation_ids=all_corrs,
                    trace_ids=all_traces,
                    evidence=evidence_list,
                    relationships=group.relationships,
                    dedup_key=group.dedup_key,
                    root_cause_status="pending",
                    metadata={
                        "primary_event_id": group.primary_event.event_id,
                        "event_count": len(group.events),
                    },
                )
                saved = self.incident_repo.save(new_incident)
                result_incidents.append(saved)

        return result_incidents

    def correlate_recent(
        self,
        tenant_id: str,
        *,
        lookback_minutes: int = 60,
    ) -> list[Incident]:
        """Fetch recent operational events for tenant and run correlation."""
        now = datetime.now(timezone.utc)
        time_from = now - timedelta(minutes=lookback_minutes)
        events, _ = self.event_repo.query(
            tenant_id=tenant_id,
            time_from=time_from,
            limit=500,
        )
        return self.correlate_events(tenant_id=tenant_id, events=events)

    def get_incident(self, incident_id: str, *, tenant_id: str) -> Incident | None:
        """Fetch a single incident by ID scoped strictly to caller tenant."""
        return self.incident_repo.get_by_id(incident_id, tenant_id=tenant_id)

    def list_incidents(
        self,
        tenant_id: str,
        *,
        status: str | None = None,
        severity: str | None = None,
        service: str | None = None,
        workload: str | None = None,
        namespace: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Incident], int]:
        """List incidents scoped strictly to tenant with filtering and pagination."""
        return self.incident_repo.query(
            tenant_id=tenant_id,
            status=status,
            severity=severity,
            service=service,
            workload=workload,
            namespace=namespace,
            limit=limit,
            offset=offset,
        )
