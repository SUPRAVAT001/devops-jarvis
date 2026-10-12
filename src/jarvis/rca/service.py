import logging
from typing import Any

from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.rca import RCAAnalysis
from jarvis.rca.context import MultiSourceEvidenceSelector, StructuredRCAContext
from jarvis.rca.engine import RCAEngine
from jarvis.rca.repository import PostgresRCARepository

logger = logging.getLogger("jarvis.rca.service")


class IncidentNotFoundError(ValueError):
    """Raised when an incident is not found or does not belong to the tenant."""


class RCAService:
    """
    Coordinates tenant-scoped RCA workflows:
    - Assembles structured multi-source evidence contexts
    - Analyzes incidents using RCAEngine
    - Persists versioned analyses
    - Retrieves latest findings and historical analyses
    """

    def __init__(
        self,
        incident_repo: PostgresIncidentRepository,
        rca_repo: PostgresRCARepository,
        rca_engine: RCAEngine,
        engineering_context_service: Any = None,
        health_repo: Any = None,
    ) -> None:
        self.incident_repo = incident_repo
        self.rca_repo = rca_repo
        self.rca_engine = rca_engine
        self._engineering_context_service = engineering_context_service
        self._health_repo = health_repo

    def _get_engineering_context_service(self) -> Any:
        if self._engineering_context_service is None:
            try:
                from jarvis.graph.service import EngineeringContextService
                self._engineering_context_service = EngineeringContextService()
            except Exception:
                try:
                    from jarvis.api.dependencies import get_engineering_context_service
                    self._engineering_context_service = get_engineering_context_service()
                except Exception:
                    pass
        return self._engineering_context_service

    def _get_health_repo(self) -> Any:
        if self._health_repo is None:
            try:
                from jarvis.health.repository import HealthIntelligenceRepository
                self._health_repo = HealthIntelligenceRepository()
            except Exception:
                pass
        return self._health_repo

    def build_rca_context(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> StructuredRCAContext:
        """
        Deterministically assemble the StructuredRCAContext for an incident without triggering LLM execution.
        """
        incident = self.incident_repo.get_by_id(tenant_id=tenant_id, incident_id=incident_id)
        if incident is None:
            raise IncidentNotFoundError(
                f"Incident '{incident_id}' not found for tenant '{tenant_id}'."
            )

        # 1. Non-authoritative historical advisory
        advisory_dict = None
        try:
            from jarvis.memory.learning import get_post_incident_learning_service
            learning_svc = get_post_incident_learning_service()
            advisory = learning_svc.get_historical_advisory_context(
                tenant_id=tenant_id,
                incident=incident,
            )
            if advisory and advisory.matches:
                advisory_dict = advisory.model_dump()
        except Exception:
            pass

        # 2. Engineering Context from M5.1 graph
        eng_ctx = None
        eng_svc = self._get_engineering_context_service()
        if eng_svc:
            try:
                eng_ctx = eng_svc.assemble_incident_context(tenant_id, incident_id)
            except Exception as exc:
                logger.warning("Failed assembling incident engineering context: %s", exc)

        # 3. Recent Changes
        changes = []
        if eng_svc and hasattr(eng_svc, "graph_repo"):
            try:
                changes = eng_svc.graph_repo.list_changes(
                    tenant_id=tenant_id,
                    workload_name=incident.workload,
                    limit=20,
                )
            except Exception:
                pass

        # 4. Health and Drift findings
        health_findings = []
        drift_findings = []
        pressures = []
        headroom = None
        health_repo = self._get_health_repo()
        if health_repo:
            try:
                rows = health_repo.get_health_findings(
                    tenant_id=tenant_id,
                    limit=50,
                )
                from jarvis.domain.health import HealthFinding
                for r in rows:
                    if not incident.workload or r.get("workload_name") == incident.workload:
                        health_findings.append(HealthFinding.model_validate(r))
            except Exception as exc:
                logger.warning("Failed querying health findings: %s", exc)

            try:
                rows = health_repo.get_drift_findings(
                    tenant_id=tenant_id,
                    limit=50,
                )
                from jarvis.domain.health import DriftFinding
                for r in rows:
                    if not incident.workload or r.get("workload_name") == incident.workload:
                        drift_findings.append(DriftFinding.model_validate(r))
            except Exception as exc:
                logger.warning("Failed querying drift findings: %s", exc)

            try:
                rows = health_repo.get_capacity_headroom(tenant_id=tenant_id, cluster_id=incident.cluster_id, limit=1)
                if rows:
                    from jarvis.domain.health import CapacityHeadroom
                    headroom = CapacityHeadroom.model_validate(rows[0])
            except Exception:
                pass

        selector = MultiSourceEvidenceSelector()
        return selector.build_structured_context(
            incident=incident,
            engineering_context=eng_ctx,
            historical_advisory=advisory_dict,
            changes=changes,
            health_findings=health_findings,
            drift_findings=drift_findings,
            resource_pressures=pressures,
            capacity_headroom=headroom,
        )

    def get_rca_context(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> StructuredRCAContext:
        """Alias for build_rca_context enforcing tenant isolation."""
        return self.build_rca_context(tenant_id=tenant_id, incident_id=incident_id)

    async def analyze_incident(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> RCAAnalysis:
        """
        Run root-cause analysis on an incident, persisting a new versioned analysis record.
        """
        # 1. Enforce tenant boundary on incident retrieval
        incident = self.incident_repo.get_by_id(tenant_id=tenant_id, incident_id=incident_id)
        if incident is None:
            raise IncidentNotFoundError(
                f"Incident '{incident_id}' not found for tenant '{tenant_id}'."
            )

        # 2. Determine version
        next_version = self.rca_repo.get_next_version(tenant_id=tenant_id, incident_id=incident_id)

        # 3. Retrieve non-authoritative historical memory advisory from organizational memory
        advisory_dict = None
        try:
            from jarvis.memory.learning import get_post_incident_learning_service
            learning_svc = get_post_incident_learning_service()
            advisory = learning_svc.get_historical_advisory_context(
                tenant_id=tenant_id,
                incident=incident,
            )
            if advisory and advisory.matches:
                advisory_dict = advisory.model_dump()
        except Exception:
            pass

        # 4. Retrieve M5.1 EngineeringContext, changes, health & drift findings
        eng_ctx = None
        changes = []
        health_findings = []
        drift_findings = []
        pressures = []
        headroom = None

        eng_svc = self._get_engineering_context_service()
        if eng_svc:
            try:
                eng_ctx = eng_svc.assemble_incident_context(tenant_id, incident_id)
            except Exception as exc:
                logger.warning("Failed assembling incident engineering context: %s", exc)

            if hasattr(eng_svc, "graph_repo"):
                try:
                    changes = eng_svc.graph_repo.list_changes(
                        tenant_id=tenant_id,
                        workload_name=incident.workload,
                        limit=20,
                    )
                except Exception:
                    pass

        health_repo = self._get_health_repo()
        if health_repo:
            try:
                rows = health_repo.get_health_findings(
                    tenant_id=tenant_id,
                    limit=50,
                )
                from jarvis.domain.health import HealthFinding
                for r in rows:
                    if not incident.workload or r.get("workload_name") == incident.workload:
                        health_findings.append(HealthFinding.model_validate(r))
            except Exception as exc:
                logger.warning("Failed querying health findings: %s", exc)

            try:
                rows = health_repo.get_drift_findings(
                    tenant_id=tenant_id,
                    limit=50,
                )
                from jarvis.domain.health import DriftFinding
                for r in rows:
                    if not incident.workload or r.get("workload_name") == incident.workload:
                        drift_findings.append(DriftFinding.model_validate(r))
            except Exception as exc:
                logger.warning("Failed querying drift findings: %s", exc)

            try:
                rows = health_repo.get_capacity_headroom(tenant_id=tenant_id, cluster_id=incident.cluster_id, limit=1)
                if rows:
                    from jarvis.domain.health import CapacityHeadroom
                    headroom = CapacityHeadroom.model_validate(rows[0])
            except Exception:
                pass

        # 5. Snapshot evidence set for long-term memory
        try:
            from jarvis.memory.evidence_snapshot import get_evidence_snapshot_service
            get_evidence_snapshot_service().create_snapshot_from_incident(incident)
        except Exception:
            pass

        # Record RCA_STARTED on timeline
        try:
            from jarvis.memory.timeline import get_timeline_service
            from jarvis.domain.memory import IncidentTimelineEventType
            get_timeline_service().record_event(
                tenant_id=tenant_id,
                incident_id=incident_id,
                event_type=IncidentTimelineEventType.RCA_STARTED,
                source="rca_service",
                payload={"version": next_version},
            )
        except Exception:
            pass

        # 6. Execute diagnostic reasoning with structured context
        analysis = await self.rca_engine.analyze(
            incident=incident,
            version=next_version,
            historical_advisory=advisory_dict,
            engineering_context=eng_ctx,
            changes=changes,
            health_findings=health_findings,
            drift_findings=drift_findings,
            resource_pressures=pressures,
            capacity_headroom=headroom,
        )

        # 7. Persist analysis
        self.rca_repo.save(analysis)

        # 8. Record RCA completion & root cause on timeline
        try:
            from jarvis.memory.timeline import get_timeline_service
            from jarvis.domain.memory import IncidentTimelineEventType
            timeline = get_timeline_service()
            timeline.record_event(
                tenant_id=tenant_id,
                incident_id=incident_id,
                event_type=IncidentTimelineEventType.RCA_COMPLETED,
                source="rca_service",
                rca_analysis_id=analysis.analysis_id,
                payload={
                    "analysis_id": analysis.analysis_id,
                    "version": analysis.version,
                    "confidence": analysis.confidence,
                    "has_remediation": analysis.remediation_proposal is not None,
                },
            )
            if analysis.root_cause_proposal:
                timeline.record_event(
                    tenant_id=tenant_id,
                    incident_id=incident_id,
                    event_type=IncidentTimelineEventType.ROOT_CAUSE_IDENTIFIED,
                    source="rca_service",
                    rca_analysis_id=analysis.analysis_id,
                    payload={
                        "root_cause": analysis.root_cause_proposal.explanation,
                        "confidence": analysis.root_cause_proposal.confidence,
                    },
                )
        except Exception:
            pass

        # 9. Record initial remediation outcome if proposal generated
        if analysis.remediation_proposal:
            try:
                from jarvis.memory.outcomes import get_remediation_outcome_service
                get_remediation_outcome_service().record_proposal(
                    proposal=analysis.remediation_proposal,
                    rca_analysis_id=analysis.analysis_id,
                )
            except Exception:
                pass

        return analysis

    def get_latest_analysis(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> RCAAnalysis | None:
        """
        Retrieve the latest RCA analysis for an incident within tenant scope.
        """
        incident = self.incident_repo.get_by_id(tenant_id=tenant_id, incident_id=incident_id)
        if incident is None:
            raise IncidentNotFoundError(
                f"Incident '{incident_id}' not found for tenant '{tenant_id}'."
            )

        return self.rca_repo.get_latest_for_incident(
            tenant_id=tenant_id,
            incident_id=incident_id,
        )

    def list_analyses(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> list[RCAAnalysis]:
        """
        Retrieve all versioned RCA analyses for an incident.
        """
        incident = self.incident_repo.get_by_id(tenant_id=tenant_id, incident_id=incident_id)
        if incident is None:
            raise IncidentNotFoundError(
                f"Incident '{incident_id}' not found for tenant '{tenant_id}'."
            )

        return self.rca_repo.list_for_incident(
            tenant_id=tenant_id,
            incident_id=incident_id,
        )

    def get_analysis_by_id(
        self,
        tenant_id: str,
        analysis_id: str,
    ) -> RCAAnalysis | None:
        """
        Retrieve a specific RCA analysis record by ID within tenant scope.
        """
        return self.rca_repo.get_by_id(
            tenant_id=tenant_id,
            analysis_id=analysis_id,
        )
