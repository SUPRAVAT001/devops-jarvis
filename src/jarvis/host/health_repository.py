"""
Repository protocol and PostgreSQL implementation for host health assessments.

M10.5 — Host Health Intelligence and Dependency-Aware Assessment.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from enum import Enum
import logging
from typing import Any, Callable, Protocol, Sequence, runtime_checkable

from sqlalchemy import and_, desc, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from jarvis.db.models import HostHealthAssessmentModel
from jarvis.db.session import SessionLocal
from jarvis.domain.host import HostUnavailableError
from jarvis.domain.host_health import (
    HostDependencyImpact,
    HostHealthAssessment,
    HostHealthClassification,
    HostHealthRecommendation,
    HostHealthSignal,
    HostHistoricalIncidentRef,
    SignalStatus,
)

logger = logging.getLogger("jarvis.host.health_repository")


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


class HostHealthStorageUnavailableError(HostUnavailableError):
    """Raised when the persistent host health storage backend is unavailable."""


@runtime_checkable
class HostHealthAssessmentRepository(Protocol):
    """Protocol for persisting and querying host health assessments."""

    async def save_assessment(self, assessment: HostHealthAssessment) -> HostHealthAssessment:
        """Save a new host health assessment."""
        ...

    async def get_assessment(self, tenant_id: str, assessment_id: str) -> HostHealthAssessment | None:
        """Retrieve an assessment by ID strictly scoped to tenant."""
        ...

    async def get_latest_assessment_for_host(
        self, tenant_id: str, host_id: str
    ) -> HostHealthAssessment | None:
        """Retrieve the latest assessment for a given host strictly scoped to tenant."""
        ...

    async def list_assessments(
        self,
        tenant_id: str,
        *,
        host_id: str | None = None,
        classification: str | None = None,
        limit: int = 50,
    ) -> Sequence[HostHealthAssessment]:
        """List assessments in reverse chronological order strictly scoped to tenant."""
        ...


class PostgresHostHealthAssessmentRepository:
    """PostgreSQL-backed persistent host health assessment repository."""

    def __init__(self, session_factory: Callable[[], Session] | None = None) -> None:
        self._session_factory = session_factory or SessionLocal
        self._backend_available: bool = True

    def set_backend_available(self, available: bool) -> None:
        self._backend_available = available

    def _ensure_backend_available(self) -> None:
        if not self._backend_available:
            raise HostHealthStorageUnavailableError("Host health persistence backend is unavailable.")

    def _model_to_domain(self, model: HostHealthAssessmentModel) -> HostHealthAssessment:
        signals = [
            HostHealthSignal.model_validate(s) if isinstance(s, dict) else s
            for s in (model.health_signals or [])
        ]
        impact = (
            HostDependencyImpact.model_validate(model.dependency_impact)
            if isinstance(model.dependency_impact, dict)
            else model.dependency_impact
        )
        incidents = [
            HostHistoricalIncidentRef.model_validate(i) if isinstance(i, dict) else i
            for i in (model.historical_incidents or [])
        ]
        recs = [
            HostHealthRecommendation.model_validate(r) if isinstance(r, dict) else r
            for r in (model.recommendations or [])
        ]

        return HostHealthAssessment(
            assessment_id=model.assessment_id,
            tenant_id=model.tenant_id,
            host_id=model.host_id,
            hostname=model.hostname,
            environment=model.environment,
            assessed_at=model.assessed_at,
            classification=HostHealthClassification(model.classification),
            inventory_version=model.inventory_version,
            is_simulated=model.is_simulated,
            freshness_status=model.freshness_status,
            observation_provenance=model.observation_provenance or {},
            health_signals=signals,
            evidence=model.evidence or [],
            confidence=model.confidence,
            limitations=model.limitations or [],
            dependency_impact=impact,
            historical_incidents=incidents,
            recommendations=recs,
            raw_metrics=model.raw_metrics or {},
        )

    async def save_assessment(self, assessment: HostHealthAssessment) -> HostHealthAssessment:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            model = session.get(HostHealthAssessmentModel, assessment.assessment_id)
            if model is None:
                model = HostHealthAssessmentModel(
                    assessment_id=assessment.assessment_id,
                    tenant_id=assessment.tenant_id,
                    host_id=assessment.host_id,
                    hostname=assessment.hostname,
                    environment=assessment.environment,
                    classification=str(assessment.classification.value if hasattr(assessment.classification, "value") else assessment.classification),
                    inventory_version=assessment.inventory_version,
                    is_simulated=assessment.is_simulated,
                    freshness_status=assessment.freshness_status,
                    confidence=assessment.confidence,
                    health_signals=[_to_json_safe(s) for s in assessment.health_signals],
                    evidence=_to_json_safe(assessment.evidence) or [],
                    limitations=_to_json_safe(assessment.limitations) or [],
                    observation_provenance=_to_json_safe(assessment.observation_provenance) or {},
                    dependency_impact=_to_json_safe(assessment.dependency_impact),
                    historical_incidents=[_to_json_safe(i) for i in assessment.historical_incidents],
                    recommendations=[_to_json_safe(r) for r in assessment.recommendations],
                    raw_metrics=_to_json_safe(assessment.raw_metrics) or {},
                    assessed_at=assessment.assessed_at,
                    created_at=datetime.now(timezone.utc),
                )
                session.add(model)
            else:
                model.classification = str(assessment.classification.value if hasattr(assessment.classification, "value") else assessment.classification)
                model.inventory_version = assessment.inventory_version
                model.is_simulated = assessment.is_simulated
                model.freshness_status = assessment.freshness_status
                model.confidence = assessment.confidence
                model.health_signals = [_to_json_safe(s) for s in assessment.health_signals]
                model.evidence = _to_json_safe(assessment.evidence) or []
                model.limitations = _to_json_safe(assessment.limitations) or []
                model.observation_provenance = _to_json_safe(assessment.observation_provenance) or {}
                model.dependency_impact = _to_json_safe(assessment.dependency_impact)
                model.historical_incidents = [_to_json_safe(i) for i in assessment.historical_incidents]
                model.recommendations = [_to_json_safe(r) for r in assessment.recommendations]
                model.raw_metrics = _to_json_safe(assessment.raw_metrics) or {}
                model.assessed_at = assessment.assessed_at

            session.commit()
            return self._model_to_domain(model)
        except OperationalError as exc:
            session.rollback()
            raise HostHealthStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def get_assessment(self, tenant_id: str, assessment_id: str) -> HostHealthAssessment | None:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            stmt = select(HostHealthAssessmentModel).where(
                and_(
                    HostHealthAssessmentModel.tenant_id == tenant_id,
                    HostHealthAssessmentModel.assessment_id == assessment_id,
                )
            )
            model = session.scalar(stmt)
            if model is None:
                return None
            return self._model_to_domain(model)
        except OperationalError as exc:
            raise HostHealthStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def get_latest_assessment_for_host(
        self, tenant_id: str, host_id: str
    ) -> HostHealthAssessment | None:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            stmt = (
                select(HostHealthAssessmentModel)
                .where(
                    and_(
                        HostHealthAssessmentModel.tenant_id == tenant_id,
                        HostHealthAssessmentModel.host_id == host_id,
                    )
                )
                .order_by(desc(HostHealthAssessmentModel.assessed_at))
                .limit(1)
            )
            model = session.scalar(stmt)
            if model is None:
                return None
            return self._model_to_domain(model)
        except OperationalError as exc:
            raise HostHealthStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()

    async def list_assessments(
        self,
        tenant_id: str,
        *,
        host_id: str | None = None,
        classification: str | None = None,
        limit: int = 50,
    ) -> Sequence[HostHealthAssessment]:
        self._ensure_backend_available()
        session = self._session_factory()
        try:
            stmt = select(HostHealthAssessmentModel).where(HostHealthAssessmentModel.tenant_id == tenant_id)
            if host_id:
                stmt = stmt.where(HostHealthAssessmentModel.host_id == host_id)
            if classification:
                stmt = stmt.where(HostHealthAssessmentModel.classification == classification)
            stmt = stmt.order_by(desc(HostHealthAssessmentModel.assessed_at)).limit(limit)
            models = session.scalars(stmt).all()
            return [self._model_to_domain(m) for m in models]
        except OperationalError as exc:
            raise HostHealthStorageUnavailableError(f"Database operational error: {exc}") from exc
        finally:
            session.close()


class InMemoryHostHealthAssessmentRepository:
    """In-memory assessment repository for deterministic unit testing."""

    def __init__(self) -> None:
        self._assessments: dict[tuple[str, str], HostHealthAssessment] = {}  # (tenant_id, assessment_id)
        self._backend_available: bool = True

    def set_backend_available(self, available: bool) -> None:
        self._backend_available = available

    async def save_assessment(self, assessment: HostHealthAssessment) -> HostHealthAssessment:
        if not self._backend_available:
            raise HostHealthStorageUnavailableError("Host health storage backend is unavailable.")
        self._assessments[(assessment.tenant_id, assessment.assessment_id)] = assessment
        return assessment

    async def get_assessment(self, tenant_id: str, assessment_id: str) -> HostHealthAssessment | None:
        if not self._backend_available:
            raise HostHealthStorageUnavailableError("Host health storage backend is unavailable.")
        return self._assessments.get((tenant_id, assessment_id))

    async def get_latest_assessment_for_host(
        self, tenant_id: str, host_id: str
    ) -> HostHealthAssessment | None:
        if not self._backend_available:
            raise HostHealthStorageUnavailableError("Host health storage backend is unavailable.")
        matching = [
            a for (t_id, _), a in self._assessments.items()
            if t_id == tenant_id and a.host_id == host_id
        ]
        if not matching:
            return None
        matching.sort(key=lambda x: x.assessed_at, reverse=True)
        return matching[0]

    async def list_assessments(
        self,
        tenant_id: str,
        *,
        host_id: str | None = None,
        classification: str | None = None,
        limit: int = 50,
    ) -> Sequence[HostHealthAssessment]:
        if not self._backend_available:
            raise HostHealthStorageUnavailableError("Host health storage backend is unavailable.")
        matching = [
            a for (t_id, _), a in self._assessments.items()
            if t_id == tenant_id
        ]
        if host_id:
            matching = [a for a in matching if a.host_id == host_id]
        if classification:
            matching = [a for a in matching if a.classification == classification]
        matching.sort(key=lambda x: x.assessed_at, reverse=True)
        return matching[:limit]
