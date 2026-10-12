"""
M5 Phase 5 — Pre-Change Engineering Intelligence Repository.

Provides atomic, strictly tenant-scoped storage and retrieval for:
- PreChangeAssessment aggregate roots

SECURITY & ARCHITECTURAL INVARIANTS:
1. STRICT MULTI-TENANCY: Every query mandates tenant_id in where clause. Cross-tenant access is impossible.
2. NO CREDENTIALS: All payloads scrubbed before persistence.
3. ADVISORY ONLY: Persistence of forecasts and evidence; does not trigger changes or approvals.
4. DETERMINISTIC SERIALIZATION: Pydantic v2 JSON-safe serialization.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any

from sqlalchemy import and_, delete, desc, select

from jarvis.db.models import PreChangeAssessmentModel
from jarvis.db.session import SessionLocal
from jarvis.domain.pre_change import PreChangeAssessment

logger = logging.getLogger("jarvis.pre_change.repository")

FORBIDDEN_KEY_FRAGMENTS = (
    "password",
    "secret",
    "token",
    "private_key",
    "kubeconfig",
    "credential",
    "api_key",
    "authorization",
    "bearer",
)


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _scrub_payload(val: Any) -> Any:
    """Recursively scrub sensitive keys and credential materials from data before persistence."""
    if isinstance(val, dict):
        clean = {}
        for k, v in val.items():
            if any(frag in str(k).lower() for frag in FORBIDDEN_KEY_FRAGMENTS):
                clean[k] = "[REDACTED]"
            else:
                clean[k] = _scrub_payload(v)
        return clean
    elif isinstance(val, list):
        return [_scrub_payload(item) for item in val]
    return val


class PostgresPreChangeRepository:
    """PostgreSQL repository for PreChangeAssessment entities."""

    def __init__(self, session_factory=SessionLocal):
        self._session_factory = session_factory

    def save_assessment(self, assessment: PreChangeAssessment) -> PreChangeAssessment:
        """
        Persist a PreChangeAssessment.
        Upserts if assessment_id already exists for the tenant.
        """
        clean_payload = _scrub_payload(assessment.model_dump(mode="json"))

        created_at_utc = _ensure_utc(assessment.created_at) or datetime.now(timezone.utc)
        completed_at_utc = _ensure_utc(assessment.completed_at)

        status_str = (
            assessment.status.value
            if hasattr(assessment.status, "value")
            else str(assessment.status)
        )
        overall_concern_str = (
            assessment.risk_forecast.overall_concern.value
            if hasattr(assessment.risk_forecast.overall_concern, "value")
            else str(assessment.risk_forecast.overall_concern)
        )
        provenance_tier_str = (
            assessment.artifact_provenance.provenance_tier.value
            if hasattr(assessment.artifact_provenance.provenance_tier, "value")
            else str(assessment.artifact_provenance.provenance_tier)
        )
        blast_radius_str = (
            assessment.predicted_impact.blast_radius_classification.value
            if hasattr(assessment.predicted_impact.blast_radius_classification, "value")
            else str(assessment.predicted_impact.blast_radius_classification)
        )

        with self._session_factory() as session:
            stmt = select(PreChangeAssessmentModel).where(
                and_(
                    PreChangeAssessmentModel.tenant_id == assessment.tenant_id,
                    PreChangeAssessmentModel.assessment_id == assessment.assessment_id,
                )
            )
            existing = session.execute(stmt).scalar_one_or_none()

            if existing:
                existing.task_id = assessment.task_id
                existing.action_id = assessment.action_id
                existing.workload_name = assessment.workload_name
                existing.target_environment = assessment.target_environment
                existing.status = status_str
                existing.overall_concern = overall_concern_str
                existing.provenance_tier = provenance_tier_str
                existing.blast_radius = blast_radius_str
                existing.confidence = assessment.risk_forecast.confidence
                existing.payload = clean_payload
                existing.completed_at = completed_at_utc
                session.commit()
                return self._model_to_assessment(existing)
            else:
                model = PreChangeAssessmentModel(
                    assessment_id=assessment.assessment_id,
                    tenant_id=assessment.tenant_id,
                    task_id=assessment.task_id,
                    action_id=assessment.action_id,
                    workload_name=assessment.workload_name,
                    target_environment=assessment.target_environment,
                    status=status_str,
                    overall_concern=overall_concern_str,
                    provenance_tier=provenance_tier_str,
                    blast_radius=blast_radius_str,
                    confidence=assessment.risk_forecast.confidence,
                    payload=clean_payload,
                    created_at=created_at_utc,
                    completed_at=completed_at_utc,
                )
                session.add(model)
                session.commit()
                return self._model_to_assessment(model)

    def get_assessment(
        self, tenant_id: str, assessment_id: str
    ) -> PreChangeAssessment | None:
        """Retrieve a single PreChangeAssessment strictly scoped to tenant_id."""
        with self._session_factory() as session:
            stmt = select(PreChangeAssessmentModel).where(
                and_(
                    PreChangeAssessmentModel.tenant_id == tenant_id,
                    PreChangeAssessmentModel.assessment_id == assessment_id,
                )
            )
            model = session.execute(stmt).scalar_one_or_none()
            if not model:
                return None
            return self._model_to_assessment(model)

    def list_assessments_by_workload(
        self, tenant_id: str, workload_name: str, limit: int = 50
    ) -> list[PreChangeAssessment]:
        """List pre-change assessments for a specific workload strictly within tenant_id."""
        with self._session_factory() as session:
            stmt = (
                select(PreChangeAssessmentModel)
                .where(
                    and_(
                        PreChangeAssessmentModel.tenant_id == tenant_id,
                        PreChangeAssessmentModel.workload_name == workload_name,
                    )
                )
                .order_by(desc(PreChangeAssessmentModel.created_at))
                .limit(limit)
            )
            models = session.execute(stmt).scalars().all()
            return [self._model_to_assessment(m) for m in models]

    def list_assessments_by_task(
        self, tenant_id: str, task_id: str, limit: int = 50
    ) -> list[PreChangeAssessment]:
        """List pre-change assessments associated with a task strictly within tenant_id."""
        with self._session_factory() as session:
            stmt = (
                select(PreChangeAssessmentModel)
                .where(
                    and_(
                        PreChangeAssessmentModel.tenant_id == tenant_id,
                        PreChangeAssessmentModel.task_id == task_id,
                    )
                )
                .order_by(desc(PreChangeAssessmentModel.created_at))
                .limit(limit)
            )
            models = session.execute(stmt).scalars().all()
            return [self._model_to_assessment(m) for m in models]

    def list_assessments_by_action(
        self, tenant_id: str, action_id: str, limit: int = 50
    ) -> list[PreChangeAssessment]:
        """List pre-change assessments associated with an action strictly within tenant_id."""
        with self._session_factory() as session:
            stmt = (
                select(PreChangeAssessmentModel)
                .where(
                    and_(
                        PreChangeAssessmentModel.tenant_id == tenant_id,
                        PreChangeAssessmentModel.action_id == action_id,
                    )
                )
                .order_by(desc(PreChangeAssessmentModel.created_at))
                .limit(limit)
            )
            models = session.execute(stmt).scalars().all()
            return [self._model_to_assessment(m) for m in models]

    def list_assessments(
        self,
        tenant_id: str,
        *,
        workload_name: str | None = None,
        task_id: str | None = None,
        action_id: str | None = None,
        target_environment: str | None = None,
        status: str | None = None,
        limit: int = 50,
    ) -> list[PreChangeAssessment]:
        """List pre-change assessments strictly within tenant_id with optional filters."""
        bounded_limit = max(1, min(int(limit), 100))
        with self._session_factory() as session:
            filters = [PreChangeAssessmentModel.tenant_id == tenant_id]
            if workload_name:
                filters.append(PreChangeAssessmentModel.workload_name == workload_name)
            if task_id:
                filters.append(PreChangeAssessmentModel.task_id == task_id)
            if action_id:
                filters.append(PreChangeAssessmentModel.action_id == action_id)
            if target_environment:
                filters.append(PreChangeAssessmentModel.target_environment == target_environment)
            if status:
                filters.append(PreChangeAssessmentModel.status == status)

            stmt = (
                select(PreChangeAssessmentModel)
                .where(and_(*filters))
                .order_by(desc(PreChangeAssessmentModel.created_at))
                .limit(bounded_limit)
            )
            models = session.execute(stmt).scalars().all()
            return [self._model_to_assessment(m) for m in models]

    def delete_assessment(self, tenant_id: str, assessment_id: str) -> bool:
        """Delete an assessment strictly within tenant_id."""
        with self._session_factory() as session:
            stmt = delete(PreChangeAssessmentModel).where(
                and_(
                    PreChangeAssessmentModel.tenant_id == tenant_id,
                    PreChangeAssessmentModel.assessment_id == assessment_id,
                )
            )
            result = session.execute(stmt)
            session.commit()
            return result.rowcount > 0

    def _model_to_assessment(
        self, model: PreChangeAssessmentModel
    ) -> PreChangeAssessment:
        """Convert a persistent model to a domain PreChangeAssessment."""
        return PreChangeAssessment.model_validate(model.payload)
