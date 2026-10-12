"""
PostgreSQL Persistence Repository for M2 Incidents and Correlated Evidence.

Provides atomic, tenant-scoped storage, querying, and updating of Incidents,
Evidence records, and Evidence Relationships.
"""

from datetime import datetime, timezone

from sqlalchemy import func, select

from jarvis.db.models import (
    IncidentEvidenceModel,
    IncidentModel,
    IncidentRelationshipModel,
)
from jarvis.db.session import SessionLocal
from jarvis.domain.incident import (
    CorrelationReason,
    EvidenceRelationship,
    Incident,
    IncidentEvidence,
    IncidentStatus,
)
from jarvis.domain.observability import EventSeverity, OperationalEventType


class PostgresIncidentRepository:
    """PostgreSQL storage and query engine for incidents and evidence graphs."""

    MAX_LIMIT = 500

    def _to_domain(
        self,
        model: IncidentModel,
        evidence_models: list[IncidentEvidenceModel] | None = None,
        rel_models: list[IncidentRelationshipModel] | None = None,
    ) -> Incident:
        """Map SQLAlchemy models to Incident domain model."""
        started_at = model.started_at
        if started_at.tzinfo is None:
            started_at = started_at.replace(tzinfo=timezone.utc)

        last_observed_at = model.last_observed_at
        if last_observed_at.tzinfo is None:
            last_observed_at = last_observed_at.replace(tzinfo=timezone.utc)

        resolved_at = model.resolved_at
        if resolved_at and resolved_at.tzinfo is None:
            resolved_at = resolved_at.replace(tzinfo=timezone.utc)

        evidence_list: list[IncidentEvidence] = []
        if evidence_models:
            for em in evidence_models:
                ed = em.evidence_data or {}
                ts = datetime.fromisoformat(ed.get("timestamp", started_at.isoformat()))
                if ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                evidence_list.append(
                    IncidentEvidence(
                        event_id=em.event_id,
                        event_type=OperationalEventType(ed.get("event_type", "log")),
                        severity=EventSeverity(ed.get("severity", "info")),
                        source=ed.get("source", "unknown"),
                        timestamp=ts,
                        message=ed.get("message", ""),
                        service=ed.get("service"),
                        workload=ed.get("workload"),
                        pod=ed.get("pod"),
                        namespace=ed.get("namespace"),
                        trace_id=ed.get("trace_id"),
                        correlation_id=ed.get("correlation_id"),
                        role=em.role,
                    )
                )

        rel_list: list[EvidenceRelationship] = []
        if rel_models:
            for rm in rel_models:
                cat = rm.created_at
                if cat.tzinfo is None:
                    cat = cat.replace(tzinfo=timezone.utc)
                rel_list.append(
                    EvidenceRelationship(
                        relationship_id=rm.relationship_id,
                        source_event_id=rm.source_event_id,
                        target_event_id=rm.target_event_id,
                        reasons=[CorrelationReason(r) for r in (rm.reasons or [])],
                        confidence_score=rm.confidence_score,
                        details=rm.details or "",
                        created_at=cat,
                    )
                )

        return Incident(
            incident_id=model.incident_id,
            tenant_id=model.tenant_id,
            status=IncidentStatus(model.status),
            severity=EventSeverity(model.severity),
            title=model.title,
            summary=model.summary,
            started_at=started_at,
            last_observed_at=last_observed_at,
            resolved_at=resolved_at,
            environment=model.environment,
            cluster_id=model.cluster_id,
            namespace=model.namespace,
            service=model.service,
            workload=model.workload,
            affected_resources=model.affected_resources or [],
            event_ids=model.event_ids or [],
            correlation_ids=model.correlation_ids or [],
            trace_ids=model.trace_ids or [],
            evidence=evidence_list,
            relationships=rel_list,
            dedup_key=model.dedup_key,
            root_cause_status=model.root_cause_status,
            metadata=model.metadata_json or {},
        )

    def save(self, incident: Incident) -> Incident:
        """Atomically persist a new incident with its evidence and relationships."""
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            model = IncidentModel(
                incident_id=incident.incident_id,
                tenant_id=incident.tenant_id,
                status=incident.status.value,
                severity=incident.severity.value,
                title=incident.title,
                summary=incident.summary,
                environment=incident.environment,
                cluster_id=incident.cluster_id,
                namespace=incident.namespace,
                service=incident.service,
                workload=incident.workload,
                dedup_key=incident.dedup_key,
                root_cause_status=incident.root_cause_status,
                started_at=incident.started_at,
                last_observed_at=incident.last_observed_at,
                resolved_at=incident.resolved_at,
                affected_resources=incident.affected_resources,
                event_ids=incident.event_ids,
                correlation_ids=incident.correlation_ids,
                trace_ids=incident.trace_ids,
                metadata_json=incident.metadata,
                created_at=now,
                updated_at=now,
            )
            session.add(model)
            session.flush()

            for ev in incident.evidence:
                em = IncidentEvidenceModel(
                    incident_id=incident.incident_id,
                    tenant_id=incident.tenant_id,
                    event_id=ev.event_id,
                    role=ev.role,
                    evidence_data={
                        "event_type": ev.event_type.value,
                        "severity": ev.severity.value,
                        "source": ev.source,
                        "timestamp": ev.timestamp.isoformat(),
                        "message": ev.message,
                        "service": ev.service,
                        "workload": ev.workload,
                        "pod": ev.pod,
                        "namespace": ev.namespace,
                        "trace_id": ev.trace_id,
                        "correlation_id": ev.correlation_id,
                    },
                    created_at=now,
                )
                session.add(em)

            for rel in incident.relationships:
                rm = IncidentRelationshipModel(
                    relationship_id=rel.relationship_id,
                    incident_id=incident.incident_id,
                    tenant_id=incident.tenant_id,
                    source_event_id=rel.source_event_id,
                    target_event_id=rel.target_event_id,
                    reasons=[r.value for r in rel.reasons],
                    confidence_score=rel.confidence_score,
                    details=rel.details,
                    created_at=rel.created_at,
                )
                session.add(rm)

            session.commit()
            return incident

    def update(self, incident: Incident) -> Incident:
        """Atomically update an existing incident and append new evidence."""
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            model = session.execute(
                select(IncidentModel).where(
                    IncidentModel.incident_id == incident.incident_id,
                    IncidentModel.tenant_id == incident.tenant_id,
                )
            ).scalar_one_or_none()

            if not model:
                raise ValueError(f"Incident {incident.incident_id} not found for update.")

            model.status = incident.status.value
            model.severity = incident.severity.value
            model.title = incident.title
            model.summary = incident.summary
            model.last_observed_at = incident.last_observed_at
            model.resolved_at = incident.resolved_at
            model.affected_resources = incident.affected_resources
            model.event_ids = incident.event_ids
            model.correlation_ids = incident.correlation_ids
            model.trace_ids = incident.trace_ids
            model.metadata_json = incident.metadata
            model.updated_at = now

            # Fetch existing evidence IDs to avoid duplicate insertions
            existing_ev_ids = set(
                session.execute(
                    select(IncidentEvidenceModel.event_id).where(
                        IncidentEvidenceModel.incident_id == incident.incident_id
                    )
                ).scalars().all()
            )

            for ev in incident.evidence:
                if ev.event_id not in existing_ev_ids:
                    em = IncidentEvidenceModel(
                        incident_id=incident.incident_id,
                        tenant_id=incident.tenant_id,
                        event_id=ev.event_id,
                        role=ev.role,
                        evidence_data={
                            "event_type": ev.event_type.value,
                            "severity": ev.severity.value,
                            "source": ev.source,
                            "timestamp": ev.timestamp.isoformat(),
                            "message": ev.message,
                            "service": ev.service,
                            "workload": ev.workload,
                            "pod": ev.pod,
                            "namespace": ev.namespace,
                            "trace_id": ev.trace_id,
                            "correlation_id": ev.correlation_id,
                        },
                        created_at=now,
                    )
                    session.add(em)
                    existing_ev_ids.add(ev.event_id)

            # Fetch existing relationship IDs
            existing_rel_ids = set(
                session.execute(
                    select(IncidentRelationshipModel.relationship_id).where(
                        IncidentRelationshipModel.incident_id == incident.incident_id
                    )
                ).scalars().all()
            )

            for rel in incident.relationships:
                if rel.relationship_id not in existing_rel_ids:
                    rm = IncidentRelationshipModel(
                        relationship_id=rel.relationship_id,
                        incident_id=incident.incident_id,
                        tenant_id=incident.tenant_id,
                        source_event_id=rel.source_event_id,
                        target_event_id=rel.target_event_id,
                        reasons=[r.value for r in rel.reasons],
                        confidence_score=rel.confidence_score,
                        details=rel.details,
                        created_at=rel.created_at,
                    )
                    session.add(rm)
                    existing_rel_ids.add(rel.relationship_id)

            session.commit()
            return incident

    def get_incident(self, tenant_id: str, incident_id: str) -> Incident | None:
        """Alias for get_by_id supporting (tenant_id, incident_id) ordering."""
        return self.get_by_id(incident_id=incident_id, tenant_id=tenant_id)

    def get_by_id(self, incident_id: str, *, tenant_id: str) -> Incident | None:
        """Fetch incident by ID with complete evidence and relationship graph."""
        with SessionLocal() as session:
            model = session.execute(
                select(IncidentModel).where(
                    IncidentModel.incident_id == incident_id,
                    IncidentModel.tenant_id == tenant_id,
                )
            ).scalar_one_or_none()

            if not model:
                return None

            evidence_models = session.execute(
                select(IncidentEvidenceModel).where(
                    IncidentEvidenceModel.incident_id == incident_id,
                    IncidentEvidenceModel.tenant_id == tenant_id,
                ).order_by(IncidentEvidenceModel.created_at.asc())
            ).scalars().all()

            rel_models = session.execute(
                select(IncidentRelationshipModel).where(
                    IncidentRelationshipModel.incident_id == incident_id,
                    IncidentRelationshipModel.tenant_id == tenant_id,
                ).order_by(IncidentRelationshipModel.created_at.asc())
            ).scalars().all()

            return self._to_domain(model, evidence_models, rel_models)

    def find_active_by_dedup_key(self, dedup_key: str, *, tenant_id: str) -> Incident | None:
        """Find an ongoing active (non-resolved) incident matching the dedup key."""
        with SessionLocal() as session:
            model = session.execute(
                select(IncidentModel).where(
                    IncidentModel.tenant_id == tenant_id,
                    IncidentModel.dedup_key == dedup_key,
                    IncidentModel.status != IncidentStatus.RESOLVED.value,
                ).order_by(IncidentModel.last_observed_at.desc())
            ).scalars().first()

            if not model:
                return None

            return self.get_by_id(model.incident_id, tenant_id=tenant_id)

    def query(
        self,
        tenant_id: str,
        *,
        status: str | None = None,
        severity: str | None = None,
        service: str | None = None,
        workload: str | None = None,
        namespace: str | None = None,
        time_from: datetime | None = None,
        time_to: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Incident], int]:
        """Query incidents with strict tenant isolation and deterministic filtering."""
        safe_limit = min(max(1, limit), self.MAX_LIMIT)
        safe_offset = max(0, offset)

        with SessionLocal() as session:
            stmt = select(IncidentModel).where(IncidentModel.tenant_id == tenant_id)

            if status is not None:
                stmt = stmt.where(IncidentModel.status == status)
            if severity is not None:
                stmt = stmt.where(IncidentModel.severity == severity)
            if service is not None:
                stmt = stmt.where(IncidentModel.service == service)
            if workload is not None:
                stmt = stmt.where(IncidentModel.workload == workload)
            if namespace is not None:
                stmt = stmt.where(IncidentModel.namespace == namespace)
            if time_from is not None:
                stmt = stmt.where(IncidentModel.started_at >= time_from)
            if time_to is not None:
                stmt = stmt.where(IncidentModel.started_at <= time_to)

            count_stmt = select(func.count()).select_from(stmt.subquery())
            total = session.execute(count_stmt).scalar() or 0

            paged_stmt = stmt.order_by(IncidentModel.last_observed_at.desc()).limit(safe_limit).offset(safe_offset)
            models = session.execute(paged_stmt).scalars().all()

            # For list queries, load base incidents (detailed evidence loaded on get_by_id)
            incidents = [self._to_domain(m) for m in models]
            return incidents, total

    def update_remediation_metadata(
        self,
        tenant_id: str,
        incident_id: str,
        remediation_status: str,
        remediation_data: dict,
    ) -> None:
        """Update remediation tracking metadata and status on an incident."""
        with SessionLocal() as session:
            model = session.execute(
                select(IncidentModel).where(
                    IncidentModel.incident_id == incident_id,
                    IncidentModel.tenant_id == tenant_id,
                )
            ).scalar_one_or_none()
            if model:
                meta = dict(model.metadata_json or {})
                meta["remediation_status"] = remediation_status
                meta["remediation"] = remediation_data
                model.metadata_json = meta
                model.updated_at = datetime.now(timezone.utc)
                session.commit()
