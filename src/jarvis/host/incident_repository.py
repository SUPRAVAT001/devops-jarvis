"""
Repository protocol and PostgreSQL implementation for host incident analyses.

M10.6 — Host Incident Correlation and Root-Cause Intelligence.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from enum import Enum
import logging
from typing import Any, Callable, Protocol, Sequence, runtime_checkable

from sqlalchemy import and_, desc, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from jarvis.db.models import HostIncidentAnalysisModel
from jarvis.db.session import SessionLocal
from jarvis.domain.host import HostUnavailableError
from jarvis.domain.host_health import HostDependencyImpact, HostHistoricalIncidentRef
from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentAnalysisStatus,
    HostIncidentEvidenceRef,
    HostIncidentHypothesis,
    HostIncidentInvestigationStep,
    HostIncidentTimelineEvent,
)
from jarvis.domain.rca import FaultCategory

logger = logging.getLogger("jarvis.host.incident_repository")


def _to_json_safe(val: Any) -> Any:
    """Recursively convert pydantic models, datetimes, and enums to json-safe types."""
    if val is None:
        return None
    if isinstance(val, (datetime, date)):
        return val.isoformat()
    if isinstance(val, Enum):
        return val.value
    if hasattr(val, "model_dump"):
        return _to_json_safe(val.model_dump(mode="json"))
    if isinstance(val, dict):
        return {k: _to_json_safe(v) for k, v in val.items()}
    if isinstance(val, (list, tuple, set)):
        return [_to_json_safe(x) for x in val]
    return val


class HostIncidentStorageUnavailableError(HostUnavailableError):
    """Raised when the persistent host incident analysis storage backend is unavailable."""


@runtime_checkable
class HostIncidentAnalysisRepository(Protocol):
    """Protocol for persisting and querying host incident analyses."""

    async def save_analysis(self, analysis: HostIncidentAnalysis) -> HostIncidentAnalysis:
        """Save a new or updated host incident analysis."""
        ...

    async def get_analysis(self, tenant_id: str, analysis_id: str) -> HostIncidentAnalysis | None:
        """Retrieve an analysis by ID strictly scoped to tenant."""
        ...

    async def get_latest_analysis_for_host(
        self, tenant_id: str, host_id: str
    ) -> HostIncidentAnalysis | None:
        """Retrieve the latest analysis for a host strictly scoped to tenant."""
        ...

    async def list_analyses(
        self,
        tenant_id: str,
        *,
        host_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
    ) -> Sequence[HostIncidentAnalysis]:
        """List analyses in reverse chronological order strictly scoped to tenant."""
        ...


class PostgresHostIncidentAnalysisRepository:
    """PostgreSQL-backed persistent host incident analysis repository."""

    def __init__(self, session_factory: Callable[[], Session] | None = None) -> None:
        self._session_factory = session_factory or SessionLocal
        self._backend_available: bool = True

    def set_backend_available(self, available: bool) -> None:
        self._backend_available = available

    def _ensure_backend_available(self) -> None:
        if not self._backend_available:
            raise HostIncidentStorageUnavailableError("Host incident persistence backend is unavailable.")

    def _model_to_domain(self, model: HostIncidentAnalysisModel) -> HostIncidentAnalysis:
        timeline = [
            HostIncidentTimelineEvent.model_validate(e) if isinstance(e, dict) else e
            for e in (model.timeline or [])
        ]
        hypotheses = [
            HostIncidentHypothesis.model_validate(h) if isinstance(h, dict) else h
            for h in (model.hypotheses or [])
        ]
        selected_hyp = (
            HostIncidentHypothesis.model_validate(model.selected_hypothesis)
            if isinstance(model.selected_hypothesis, dict)
            else None
        )
        impact = (
            HostDependencyImpact.model_validate(model.dependency_impact)
            if isinstance(model.dependency_impact, dict)
            else model.dependency_impact
        )
        obs_refs = [
            HostIncidentEvidenceRef.model_validate(r) if isinstance(r, dict) else r
            for r in (model.observation_refs or [])
        ]
        incidents = [
            HostHistoricalIncidentRef.model_validate(i) if isinstance(i, dict) else i
            for i in (model.historical_incidents or [])
        ]
        recs = [
            HostIncidentInvestigationStep.model_validate(r) if isinstance(r, dict) else r
            for r in (model.recommended_actions or [])
        ]

        try:
            status_enum = HostIncidentAnalysisStatus(model.status)
        except ValueError:
            status_enum = HostIncidentAnalysisStatus.OPEN

        try:
            category_enum = FaultCategory(model.primary_category)
        except ValueError:
            category_enum = FaultCategory.UNKNOWN

        return HostIncidentAnalysis(
            analysis_id=model.analysis_id,
            tenant_id=model.tenant_id,
            host_id=model.host_id,
            incident_id=model.incident_id,
            hostname=model.hostname,
            environment=model.environment,
            status=status_enum,
            primary_category=category_enum,
            confidence=model.confidence,
            severity=model.severity,
            summary=model.summary,
            confidence_rationale=model.confidence_rationale,
            timeline=timeline,
            hypotheses=hypotheses,
            selected_hypothesis=selected_hyp,
            affected_resources=model.affected_resources or [],
            dependency_paths=model.dependency_paths or [],
            dependency_impact=impact,
            observation_refs=obs_refs,
            health_assessment_ids=model.health_assessment_ids or [],
            historical_incidents=incidents,
            recommended_actions=recs,
            is_simulated=model.is_simulated,
            analyzed_at=model.analyzed_at,
            created_at=model.created_at,
            updated_at=model.updated_at,
        )

    async def save_analysis(self, analysis: HostIncidentAnalysis) -> HostIncidentAnalysis:
        self._ensure_backend_available()
        session = self._session_factory()
        now = datetime.now(timezone.utc)
        try:
            model = session.get(HostIncidentAnalysisModel, analysis.analysis_id)
            if model is None:
                model = HostIncidentAnalysisModel(
                    analysis_id=analysis.analysis_id,
                    tenant_id=analysis.tenant_id,
                    host_id=analysis.host_id,
                    incident_id=analysis.incident_id,
                    hostname=analysis.hostname,
                    environment=analysis.environment,
                    status=str(analysis.status.value if hasattr(analysis.status, "value") else analysis.status),
                    primary_category=str(analysis.primary_category.value if hasattr(analysis.primary_category, "value") else analysis.primary_category),
                    confidence=analysis.confidence,
                    severity=analysis.severity,
                    summary=analysis.summary,
                    confidence_rationale=analysis.confidence_rationale,
                    timeline=[_to_json_safe(t) for t in analysis.timeline],
                    hypotheses=[_to_json_safe(h) for h in analysis.hypotheses],
                    selected_hypothesis=_to_json_safe(analysis.selected_hypothesis),
                    affected_resources=_to_json_safe(analysis.affected_resources) or [],
                    dependency_paths=_to_json_safe(analysis.dependency_paths) or [],
                    dependency_impact=_to_json_safe(analysis.dependency_impact),
                    observation_refs=[_to_json_safe(r) for r in analysis.observation_refs],
                    health_assessment_ids=_to_json_safe(analysis.health_assessment_ids) or [],
                    historical_incidents=[_to_json_safe(i) for i in analysis.historical_incidents],
                    recommended_actions=[_to_json_safe(r) for r in analysis.recommended_actions],
                    is_simulated=analysis.is_simulated,
                    analyzed_at=analysis.analyzed_at,
                    created_at=analysis.created_at or now,
                    updated_at=analysis.updated_at or now,
                )
                session.add(model)
            else:
                model.incident_id = analysis.incident_id
                model.status = str(analysis.status.value if hasattr(analysis.status, "value") else analysis.status)
                model.primary_category = str(analysis.primary_category.value if hasattr(analysis.primary_category, "value") else analysis.primary_category)
                model.confidence = analysis.confidence
                model.severity = analysis.severity
                model.summary = analysis.summary
                model.confidence_rationale = analysis.confidence_rationale
                model.timeline = [_to_json_safe(t) for t in analysis.timeline]
                model.hypotheses = [_to_json_safe(h) for h in analysis.hypotheses]
                model.selected_hypothesis = _to_json_safe(analysis.selected_hypothesis)
                model.affected_resources = _to_json_safe(analysis.affected_resources) or []
                model.dependency_paths = _to_json_safe(analysis.dependency_paths) or []
                model.dependency_impact = _to_json_safe(analysis.dependency_impact)
                model.observation_refs = [_to_json_safe(r) for r in analysis.observation_refs]
                model.health_assessment_ids = _to_json_safe(analysis.health_assessment_ids) or []
                model.historical_incidents = [_to_json_safe(i) for i in analysis.historical_incidents]
                model.recommended_actions = [_to_json_safe(r) for r in analysis.recommended_actions]
                model.is_simulated = analysis.is_simulated
                model.analyzed_at = analysis.analyzed_at
                model.updated_at = now

            session.commit()
            return self._model_to_domain(model)
        except OperationalError as exc:
            session.rollback()
            raise HostIncidentStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def get_analysis(self, tenant_id: str, analysis_id: str) -> HostIncidentAnalysis | None:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            stmt = select(HostIncidentAnalysisModel).where(
                and_(
                    HostIncidentAnalysisModel.tenant_id == tenant_id,
                    HostIncidentAnalysisModel.analysis_id == analysis_id,
                )
            )
            model = session.scalar(stmt)
            if model is None:
                return None
            return self._model_to_domain(model)
        except OperationalError as exc:
            raise HostIncidentStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def get_latest_analysis_for_host(
        self, tenant_id: str, host_id: str
    ) -> HostIncidentAnalysis | None:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            stmt = (
                select(HostIncidentAnalysisModel)
                .where(
                    and_(
                        HostIncidentAnalysisModel.tenant_id == tenant_id,
                        HostIncidentAnalysisModel.host_id == host_id,
                    )
                )
                .order_by(desc(HostIncidentAnalysisModel.analyzed_at))
                .limit(1)
            )
            model = session.scalar(stmt)
            if model is None:
                return None
            return self._model_to_domain(model)
        except OperationalError as exc:
            raise HostIncidentStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def list_analyses(
        self,
        tenant_id: str,
        *,
        host_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
    ) -> Sequence[HostIncidentAnalysis]:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            stmt = select(HostIncidentAnalysisModel).where(HostIncidentAnalysisModel.tenant_id == tenant_id)
            if host_id:
                stmt = stmt.where(HostIncidentAnalysisModel.host_id == host_id)
            if status:
                stmt = stmt.where(HostIncidentAnalysisModel.status == status)
            stmt = stmt.order_by(desc(HostIncidentAnalysisModel.analyzed_at)).limit(limit)
            models = session.scalars(stmt).all()
            return [self._model_to_domain(m) for m in models]
        except OperationalError as exc:
            raise HostIncidentStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()


class InMemoryHostIncidentAnalysisRepository:
    """In-memory analysis repository for deterministic unit testing."""

    def __init__(self) -> None:
        self._analyses: dict[tuple[str, str], HostIncidentAnalysis] = {}  # (tenant_id, analysis_id)
        self._backend_available: bool = True

    def set_backend_available(self, available: bool) -> None:
        self._backend_available = available

    async def save_analysis(self, analysis: HostIncidentAnalysis) -> HostIncidentAnalysis:
        if not self._backend_available:
            raise HostIncidentStorageUnavailableError("Host incident storage backend is unavailable.")
        self._analyses[(analysis.tenant_id, analysis.analysis_id)] = analysis
        return analysis

    async def get_analysis(self, tenant_id: str, analysis_id: str) -> HostIncidentAnalysis | None:
        if not self._backend_available:
            raise HostIncidentStorageUnavailableError("Host incident storage backend is unavailable.")
        return self._analyses.get((tenant_id, analysis_id))

    async def get_latest_analysis_for_host(
        self, tenant_id: str, host_id: str
    ) -> HostIncidentAnalysis | None:
        if not self._backend_available:
            raise HostIncidentStorageUnavailableError("Host incident storage backend is unavailable.")
        matching = [
            a for (t_id, _), a in self._analyses.items()
            if t_id == tenant_id and a.host_id == host_id
        ]
        if not matching:
            return None
        matching.sort(key=lambda x: x.analyzed_at, reverse=True)
        return matching[0]

    async def list_analyses(
        self,
        tenant_id: str,
        *,
        host_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
    ) -> Sequence[HostIncidentAnalysis]:
        if not self._backend_available:
            raise HostIncidentStorageUnavailableError("Host incident storage backend is unavailable.")
        matching = [
            a for (t_id, _), a in self._analyses.items()
            if t_id == tenant_id
        ]
        if host_id:
            matching = [a for a in matching if a.host_id == host_id]
        if status:
            matching = [a for a in matching if a.status == status or (hasattr(a.status, "value") and a.status.value == status)]
        matching.sort(key=lambda x: x.analyzed_at, reverse=True)
        return matching[:limit]
