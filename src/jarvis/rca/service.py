"""
Service Boundary for DevOps Jarvis Milestone 2 (M2) Root-Cause Analysis.

Coordinates incident retrieval, evidence contextualization, engine execution,
and persistent versioning with strict tenant isolation.
"""

from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.rca import RCAAnalysis
from jarvis.rca.engine import RCAEngine
from jarvis.rca.repository import PostgresRCARepository


class IncidentNotFoundError(ValueError):
    """Raised when an incident is not found or does not belong to the tenant."""


class RCAService:
    """
    Coordinates tenant-scoped RCA workflows:
    - Analyzes incidents using RCAEngine
    - Persists versioned analyses
    - Retrieves latest findings and historical analyses
    """

    def __init__(
        self,
        incident_repo: PostgresIncidentRepository,
        rca_repo: PostgresRCARepository,
        rca_engine: RCAEngine,
    ) -> None:
        self.incident_repo = incident_repo
        self.rca_repo = rca_repo
        self.rca_engine = rca_engine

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

        # 3. Execute diagnostic reasoning
        analysis = await self.rca_engine.analyze(
            incident=incident,
            version=next_version,
        )

        # 4. Persist analysis
        self.rca_repo.save(analysis)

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
