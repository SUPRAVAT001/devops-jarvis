"""
M6 Phase 1 — Continuous Learning & Prediction Accuracy Repository.

Provides atomic, strictly tenant-scoped storage and retrieval for:
- PostChangeVerification records
- CalibrationRecord / PredictionAccuracyRecord aggregate roots

SECURITY & ARCHITECTURAL INVARIANTS:
1. STRICT MULTI-TENANCY: Every query mandates tenant_id in where clause. Cross-tenant access is impossible.
2. NO CREDENTIALS: All payloads scrubbed before persistence.
3. ADVISORY ONLY: Persistence of verification snapshots and accuracy calibration; does not trigger changes or approvals.
4. DETERMINISTIC SERIALIZATION: Pydantic v2 JSON-safe serialization.
5. NO EVALUATION IN REPOSITORY: Repository is strictly persistence; no metric collection or accuracy calculation.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any

from sqlalchemy import and_, delete, desc, func, or_, select

from jarvis.db.models import PostChangeVerificationModel, PredictionAccuracyRecordModel
from jarvis.db.session import SessionLocal
from jarvis.domain.learning import (
    CalibrationRecord,
    ObservationWindowHorizon,
    PostChangeVerification,
    PredictionAccuracyTier,
)

logger = logging.getLogger("jarvis.learning.repository")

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


class PostgresPostChangeRepository:
    """PostgreSQL repository for M6 PostChangeVerification and CalibrationRecord entities."""

    def __init__(self, session_factory=SessionLocal):
        self._session_factory = session_factory

    # -----------------------------------------------------------------------
    # PostChangeVerification Persistence
    # -----------------------------------------------------------------------

    def save_verification(
        self, verification: PostChangeVerification
    ) -> PostChangeVerification:
        """
        Persist a PostChangeVerification.
        Upserts if (tenant_id, verification_id) already exists.
        """
        clean_payload = _scrub_payload(verification.model_dump(mode="json"))
        evaluated_at_utc = _ensure_utc(verification.evaluated_at) or datetime.now(timezone.utc)

        horizon_str = (
            verification.horizon.value
            if hasattr(verification.horizon, "value")
            else str(verification.horizon)
        )
        blast_radius_str = (
            verification.observed_blast_radius.value
            if hasattr(verification.observed_blast_radius, "value")
            else str(verification.observed_blast_radius)
        )

        with self._session_factory() as session:
            stmt = select(PostChangeVerificationModel).where(
                and_(
                    PostChangeVerificationModel.tenant_id == verification.tenant_id,
                    or_(
                        PostChangeVerificationModel.verification_id == verification.verification_id,
                        and_(
                            PostChangeVerificationModel.assessment_id == verification.assessment_id,
                            PostChangeVerificationModel.horizon == horizon_str,
                        ),
                    ),
                )
            )
            existing = session.execute(stmt).scalar_one_or_none()

            if existing:
                existing.assessment_id = verification.assessment_id
                existing.action_id = verification.action_id
                existing.task_id = verification.task_id
                existing.workload_name = verification.workload_name
                existing.target_environment = verification.target_environment
                existing.horizon = horizon_str
                existing.deployment_succeeded = verification.deployment_execution_succeeded
                existing.rollback_occurred = verification.rollback_occurred
                existing.observed_blast_radius = blast_radius_str
                existing.is_telemetry_complete = verification.is_telemetry_complete
                existing.verification_json = clean_payload
                existing.evaluated_at = evaluated_at_utc
                session.commit()
                return self._model_to_verification(existing)
            else:
                model = PostChangeVerificationModel(
                    verification_id=verification.verification_id,
                    tenant_id=verification.tenant_id,
                    assessment_id=verification.assessment_id,
                    action_id=verification.action_id,
                    task_id=verification.task_id,
                    workload_name=verification.workload_name,
                    target_environment=verification.target_environment,
                    horizon=horizon_str,
                    deployment_succeeded=verification.deployment_execution_succeeded,
                    rollback_occurred=verification.rollback_occurred,
                    observed_blast_radius=blast_radius_str,
                    is_telemetry_complete=verification.is_telemetry_complete,
                    verification_json=clean_payload,
                    evaluated_at=evaluated_at_utc,
                )
                session.add(model)
                session.commit()
                return self._model_to_verification(model)

    def get_verification(
        self, tenant_id: str, verification_id: str
    ) -> PostChangeVerification | None:
        """Retrieve a single PostChangeVerification strictly scoped to tenant_id."""
        with self._session_factory() as session:
            stmt = select(PostChangeVerificationModel).where(
                and_(
                    PostChangeVerificationModel.tenant_id == tenant_id,
                    PostChangeVerificationModel.verification_id == verification_id,
                )
            )
            model = session.execute(stmt).scalar_one_or_none()
            if not model:
                return None
            return self._model_to_verification(model)

    def get_verification_by_horizon(
        self,
        tenant_id: str,
        assessment_id: str,
        horizon: str | ObservationWindowHorizon,
    ) -> PostChangeVerification | None:
        """
        Retrieve a PostChangeVerification for an assessment at a specific horizon,
        strictly scoped to tenant_id.
        """
        horizon_str = horizon.value if hasattr(horizon, "value") else str(horizon)
        with self._session_factory() as session:
            stmt = select(PostChangeVerificationModel).where(
                and_(
                    PostChangeVerificationModel.tenant_id == tenant_id,
                    PostChangeVerificationModel.assessment_id == assessment_id,
                    PostChangeVerificationModel.horizon == horizon_str,
                )
            )
            model = session.execute(stmt).scalar_one_or_none()
            if not model:
                return None
            return self._model_to_verification(model)

    def list_verifications_by_assessment(
        self, tenant_id: str, assessment_id: str
    ) -> list[PostChangeVerification]:
        """List all verification records for an assessment strictly within tenant_id."""
        with self._session_factory() as session:
            stmt = (
                select(PostChangeVerificationModel)
                .where(
                    and_(
                        PostChangeVerificationModel.tenant_id == tenant_id,
                        PostChangeVerificationModel.assessment_id == assessment_id,
                    )
                )
                .order_by(PostChangeVerificationModel.evaluated_at.asc())
            )
            models = session.execute(stmt).scalars().all()
            return [self._model_to_verification(m) for m in models]

    def list_verifications(
        self,
        tenant_id: str,
        *,
        workload_name: str | None = None,
        assessment_id: str | None = None,
        horizon: str | ObservationWindowHorizon | None = None,
        limit: int = 50,
    ) -> list[PostChangeVerification]:
        """List verification records strictly within tenant_id with optional filters."""
        bounded_limit = max(1, min(int(limit), 100))
        with self._session_factory() as session:
            filters = [PostChangeVerificationModel.tenant_id == tenant_id]
            if workload_name:
                filters.append(PostChangeVerificationModel.workload_name == workload_name)
            if assessment_id:
                filters.append(PostChangeVerificationModel.assessment_id == assessment_id)
            if horizon:
                horizon_str = horizon.value if hasattr(horizon, "value") else str(horizon)
                filters.append(PostChangeVerificationModel.horizon == horizon_str)

            stmt = (
                select(PostChangeVerificationModel)
                .where(and_(*filters))
                .order_by(desc(PostChangeVerificationModel.evaluated_at))
                .limit(bounded_limit)
            )
            models = session.execute(stmt).scalars().all()
            return [self._model_to_verification(m) for m in models]

    def delete_verification(self, tenant_id: str, verification_id: str) -> bool:
        """Delete a verification record strictly within tenant_id."""
        with self._session_factory() as session:
            stmt = delete(PostChangeVerificationModel).where(
                and_(
                    PostChangeVerificationModel.tenant_id == tenant_id,
                    PostChangeVerificationModel.verification_id == verification_id,
                )
            )
            result = session.execute(stmt)
            session.commit()
            return result.rowcount > 0

    # -----------------------------------------------------------------------
    # CalibrationRecord / PredictionAccuracyRecord Persistence
    # -----------------------------------------------------------------------

    def save_accuracy_record(
        self, record: CalibrationRecord
    ) -> CalibrationRecord:
        """
        Persist a CalibrationRecord / PredictionAccuracyRecord.
        Upserts by assessment_id strictly within tenant_id to enforce 1:1 uniqueness.
        """
        clean_payload = _scrub_payload(record.model_dump(mode="json"))
        created_at_utc = _ensure_utc(record.created_at) or datetime.now(timezone.utc)

        tier_str = (
            record.accuracy_score.accuracy_tier.value
            if hasattr(record.accuracy_score.accuracy_tier, "value")
            else str(record.accuracy_score.accuracy_tier)
        )

        with self._session_factory() as session:
            stmt = select(PredictionAccuracyRecordModel).where(
                and_(
                    PredictionAccuracyRecordModel.tenant_id == record.tenant_id,
                    PredictionAccuracyRecordModel.assessment_id == record.assessment_id,
                )
            )
            existing = session.execute(stmt).scalar_one_or_none()

            if existing:
                existing.workload_name = record.workload_name
                existing.environment = record.environment
                existing.overall_accuracy = record.accuracy_score.overall_accuracy_score
                existing.calibration_drift = record.accuracy_score.calibration_drift
                existing.accuracy_tier = tier_str
                existing.accuracy_json = clean_payload
                session.commit()
                return self._model_to_accuracy_record(existing)
            else:
                model = PredictionAccuracyRecordModel(
                    calibration_id=record.calibration_id,
                    tenant_id=record.tenant_id,
                    assessment_id=record.assessment_id,
                    workload_name=record.workload_name,
                    environment=record.environment,
                    overall_accuracy=record.accuracy_score.overall_accuracy_score,
                    calibration_drift=record.accuracy_score.calibration_drift,
                    accuracy_tier=tier_str,
                    accuracy_json=clean_payload,
                    created_at=created_at_utc,
                )
                session.add(model)
                session.commit()
                return self._model_to_accuracy_record(model)

    def get_accuracy_record(
        self, tenant_id: str, assessment_id: str
    ) -> CalibrationRecord | None:
        """Retrieve a CalibrationRecord by assessment_id strictly within tenant_id."""
        with self._session_factory() as session:
            stmt = select(PredictionAccuracyRecordModel).where(
                and_(
                    PredictionAccuracyRecordModel.tenant_id == tenant_id,
                    PredictionAccuracyRecordModel.assessment_id == assessment_id,
                )
            )
            model = session.execute(stmt).scalar_one_or_none()
            if not model:
                return None
            return self._model_to_accuracy_record(model)

    def get_accuracy_record_by_id(
        self, tenant_id: str, calibration_id: str
    ) -> CalibrationRecord | None:
        """Retrieve a CalibrationRecord by calibration_id strictly within tenant_id."""
        with self._session_factory() as session:
            stmt = select(PredictionAccuracyRecordModel).where(
                and_(
                    PredictionAccuracyRecordModel.tenant_id == tenant_id,
                    PredictionAccuracyRecordModel.calibration_id == calibration_id,
                )
            )
            model = session.execute(stmt).scalar_one_or_none()
            if not model:
                return None
            return self._model_to_accuracy_record(model)

    def count_accuracy_records(
        self,
        tenant_id: str,
        *,
        workload_name: str | None = None,
        environment: str | None = None,
        accuracy_tier: str | PredictionAccuracyTier | None = None,
    ) -> int:
        """Count calibration records strictly within tenant_id with optional filters."""
        with self._session_factory() as session:
            filters = [PredictionAccuracyRecordModel.tenant_id == tenant_id]
            if workload_name:
                filters.append(PredictionAccuracyRecordModel.workload_name == workload_name)
            if environment:
                filters.append(PredictionAccuracyRecordModel.environment == environment)
            if accuracy_tier:
                tier_str = (
                    accuracy_tier.value
                    if hasattr(accuracy_tier, "value")
                    else str(accuracy_tier)
                )
                filters.append(PredictionAccuracyRecordModel.accuracy_tier == tier_str)

            stmt = select(func.count(PredictionAccuracyRecordModel.calibration_id)).where(and_(*filters))
            return session.execute(stmt).scalar() or 0

    def list_accuracy_records(
        self,
        tenant_id: str,
        *,
        workload_name: str | None = None,
        environment: str | None = None,
        accuracy_tier: str | PredictionAccuracyTier | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CalibrationRecord]:
        """List calibration records strictly within tenant_id with optional filters and bounded pagination."""
        bounded_limit = max(1, min(int(limit), 100))
        bounded_offset = max(0, int(offset))
        with self._session_factory() as session:
            filters = [PredictionAccuracyRecordModel.tenant_id == tenant_id]
            if workload_name:
                filters.append(PredictionAccuracyRecordModel.workload_name == workload_name)
            if environment:
                filters.append(PredictionAccuracyRecordModel.environment == environment)
            if accuracy_tier:
                tier_str = (
                    accuracy_tier.value
                    if hasattr(accuracy_tier, "value")
                    else str(accuracy_tier)
                )
                filters.append(PredictionAccuracyRecordModel.accuracy_tier == tier_str)

            stmt = (
                select(PredictionAccuracyRecordModel)
                .where(and_(*filters))
                .order_by(desc(PredictionAccuracyRecordModel.created_at))
                .offset(bounded_offset)
                .limit(bounded_limit)
            )
            models = session.execute(stmt).scalars().all()
            return [self._model_to_accuracy_record(m) for m in models]

    def delete_accuracy_record(self, tenant_id: str, assessment_id: str) -> bool:
        """Delete an accuracy record by assessment_id strictly within tenant_id."""
        with self._session_factory() as session:
            stmt = delete(PredictionAccuracyRecordModel).where(
                and_(
                    PredictionAccuracyRecordModel.tenant_id == tenant_id,
                    PredictionAccuracyRecordModel.assessment_id == assessment_id,
                )
            )
            result = session.execute(stmt)
            session.commit()
            return result.rowcount > 0

    # -----------------------------------------------------------------------
    # Model Transformation Helpers
    # -----------------------------------------------------------------------

    def _model_to_verification(
        self, model: PostChangeVerificationModel
    ) -> PostChangeVerification:
        """Convert a persistent model to a domain PostChangeVerification."""
        return PostChangeVerification.model_validate(model.verification_json)

    def _model_to_accuracy_record(
        self, model: PredictionAccuracyRecordModel
    ) -> CalibrationRecord:
        """Convert a persistent model to a domain CalibrationRecord."""
        return CalibrationRecord.model_validate(model.accuracy_json)
