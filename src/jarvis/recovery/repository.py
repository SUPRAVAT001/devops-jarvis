"""
PostgreSQL Persistence Repository for M2 Phase 5 Recovery Observations.

Provides atomic, tenant-scoped storage, querying, locking, and updating of
RecoveryObservation records.
"""

from datetime import datetime, timezone
from typing import Any
from sqlalchemy import case, select

from jarvis.db.models import RecoveryObservationModel
from jarvis.db.session import SessionLocal
from jarvis.domain.recovery import RecoveryObservation, RecoveryStatus


class PostgresRecoveryRepository:
    """PostgreSQL storage and query engine for post-remediation recovery observation state."""

    def _to_domain(self, model: RecoveryObservationModel) -> RecoveryObservation:
        started_at = model.started_at
        if started_at.tzinfo is None:
            started_at = started_at.replace(tzinfo=timezone.utc)

        deadline = model.deadline
        if deadline.tzinfo is None:
            deadline = deadline.replace(tzinfo=timezone.utc)

        cooldown_deadline = model.cooldown_deadline
        if cooldown_deadline and cooldown_deadline.tzinfo is None:
            cooldown_deadline = cooldown_deadline.replace(tzinfo=timezone.utc)

        last_eval = model.last_evaluated_at
        if last_eval and last_eval.tzinfo is None:
            last_eval = last_eval.replace(tzinfo=timezone.utc)

        created_at = model.created_at
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=timezone.utc)

        updated_at = model.updated_at
        if updated_at.tzinfo is None:
            updated_at = updated_at.replace(tzinfo=timezone.utc)

        return RecoveryObservation(
            observation_id=model.observation_id,
            incident_id=model.incident_id,
            tenant_id=model.tenant_id,
            proposal_id=model.proposal_id,
            task_id=model.task_id,
            status=RecoveryStatus(model.status),
            attempt_number=model.attempt_number,
            max_attempts=model.max_attempts,
            observation_window_seconds=model.observation_window_seconds,
            cooldown_seconds=model.cooldown_seconds,
            started_at=started_at,
            deadline=deadline,
            cooldown_deadline=cooldown_deadline,
            recurrence_fingerprint=model.recurrence_fingerprint,
            expected_recovery_signals=list(model.expected_recovery_signals or []),
            baseline_evidence=list(model.baseline_evidence or []),
            post_remediation_evidence=list(model.post_remediation_evidence or []),
            last_evaluated_at=last_eval,
            evaluation_summary=model.evaluation_summary,
            escalation_reason=model.escalation_reason,
            metadata=dict(model.metadata_json or {}),
            created_at=created_at,
            updated_at=updated_at,
        )

    def save(self, observation: RecoveryObservation) -> RecoveryObservation:
        """Persist or update a RecoveryObservation atomically."""
        with SessionLocal() as session:
            existing = session.query(RecoveryObservationModel).filter(
                RecoveryObservationModel.observation_id == observation.observation_id,
                RecoveryObservationModel.tenant_id == observation.tenant_id,
            ).first()

            if existing:
                existing.status = str(observation.status)
                existing.attempt_number = observation.attempt_number
                existing.max_attempts = observation.max_attempts
                existing.observation_window_seconds = observation.observation_window_seconds
                existing.cooldown_seconds = observation.cooldown_seconds
                existing.started_at = observation.started_at
                existing.deadline = observation.deadline
                existing.cooldown_deadline = observation.cooldown_deadline
                existing.expected_recovery_signals = observation.expected_recovery_signals
                existing.baseline_evidence = observation.baseline_evidence
                existing.post_remediation_evidence = observation.post_remediation_evidence
                existing.last_evaluated_at = observation.last_evaluated_at
                existing.evaluation_summary = observation.evaluation_summary
                existing.escalation_reason = observation.escalation_reason
                existing.metadata_json = observation.metadata
                existing.updated_at = datetime.now(timezone.utc)
            else:
                model = RecoveryObservationModel(
                    observation_id=observation.observation_id,
                    incident_id=observation.incident_id,
                    tenant_id=observation.tenant_id,
                    proposal_id=observation.proposal_id,
                    task_id=observation.task_id,
                    status=str(observation.status),
                    attempt_number=observation.attempt_number,
                    max_attempts=observation.max_attempts,
                    observation_window_seconds=observation.observation_window_seconds,
                    cooldown_seconds=observation.cooldown_seconds,
                    started_at=observation.started_at,
                    deadline=observation.deadline,
                    cooldown_deadline=observation.cooldown_deadline,
                    recurrence_fingerprint=observation.recurrence_fingerprint,
                    expected_recovery_signals=observation.expected_recovery_signals,
                    baseline_evidence=observation.baseline_evidence,
                    post_remediation_evidence=observation.post_remediation_evidence,
                    last_evaluated_at=observation.last_evaluated_at,
                    evaluation_summary=observation.evaluation_summary,
                    escalation_reason=observation.escalation_reason,
                    metadata_json=observation.metadata,
                    created_at=observation.created_at,
                    updated_at=observation.updated_at,
                )
                session.add(model)

            session.commit()
            return observation

    def get_by_id(
        self,
        observation_id: str,
        *,
        tenant_id: str,
        for_update: bool = False,
    ) -> RecoveryObservation | None:
        """Fetch a RecoveryObservation by ID with optional row-level lock."""
        with SessionLocal() as session:
            stmt = select(RecoveryObservationModel).where(
                RecoveryObservationModel.observation_id == observation_id,
                RecoveryObservationModel.tenant_id == tenant_id,
            )
            if for_update:
                stmt = stmt.with_for_update()

            model = session.execute(stmt).scalars().first()
            if not model:
                return None
            return self._to_domain(model)

    def get_by_incident_id(
        self,
        incident_id: str,
        *,
        tenant_id: str,
        for_update: bool = False,
    ) -> RecoveryObservation | None:
        """Fetch the latest RecoveryObservation for an incident."""
        with SessionLocal() as session:
            stmt = select(RecoveryObservationModel).where(
                RecoveryObservationModel.incident_id == incident_id,
                RecoveryObservationModel.tenant_id == tenant_id,
            ).order_by(RecoveryObservationModel.created_at.desc())

            if for_update:
                stmt = stmt.with_for_update()

            model = session.execute(stmt).scalars().first()
            if not model:
                return None
            return self._to_domain(model)

    def find_active_by_fingerprint(
        self,
        fingerprint: str,
        *,
        tenant_id: str,
    ) -> RecoveryObservation | None:
        """Find an active observation cycle matching a recurrence fingerprint."""
        active_statuses = [RecoveryStatus.OBSERVING.value, RecoveryStatus.RECOVERING.value]
        with SessionLocal() as session:
            stmt = select(RecoveryObservationModel).where(
                RecoveryObservationModel.tenant_id == tenant_id,
                RecoveryObservationModel.recurrence_fingerprint == fingerprint,
                RecoveryObservationModel.status.in_(active_statuses),
            ).order_by(RecoveryObservationModel.created_at.desc())

            model = session.execute(stmt).scalars().first()
            if not model:
                return None
            return self._to_domain(model)

    def list_active(
        self,
        *,
        tenant_id: str | None = None,
        limit: int | None = None,
        current_time: datetime | None = None,
    ) -> list[RecoveryObservation]:
        """List all currently active observation cycles across incidents, fairly ordered."""
        active_statuses = [
            RecoveryStatus.OBSERVING.value,
            RecoveryStatus.RECOVERING.value,
            RecoveryStatus.INSUFFICIENT_EVIDENCE.value,
        ]
        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        with SessionLocal() as session:
            stmt = select(RecoveryObservationModel).where(
                RecoveryObservationModel.status.in_(active_statuses)
            ).order_by(
                case((RecoveryObservationModel.deadline <= now, 0), else_=1),
                RecoveryObservationModel.last_evaluated_at.asc().nulls_first(),
                RecoveryObservationModel.deadline.asc(),
            )
            if tenant_id:
                stmt = stmt.where(RecoveryObservationModel.tenant_id == tenant_id)
            if limit is not None:
                stmt = stmt.limit(limit)

            models = session.execute(stmt).scalars().all()
            return [self._to_domain(m) for m in models]

    def list_due(
        self,
        *,
        tenant_id: str | None = None,
        current_time: datetime | None = None,
        limit: int | None = None,
    ) -> list[RecoveryObservation]:
        """List active observation cycles whose deadline has elapsed, fairly ordered."""
        active_statuses = [
            RecoveryStatus.OBSERVING.value,
            RecoveryStatus.RECOVERING.value,
            RecoveryStatus.INSUFFICIENT_EVIDENCE.value,
        ]
        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        with SessionLocal() as session:
            stmt = select(RecoveryObservationModel).where(
                RecoveryObservationModel.status.in_(active_statuses),
                RecoveryObservationModel.deadline <= now,
            ).order_by(
                RecoveryObservationModel.last_evaluated_at.asc().nulls_first(),
                RecoveryObservationModel.deadline.asc(),
            )
            if tenant_id:
                stmt = stmt.where(RecoveryObservationModel.tenant_id == tenant_id)
            if limit is not None:
                stmt = stmt.limit(limit)

            models = session.execute(stmt).scalars().all()
            return [self._to_domain(m) for m in models]

    def record_evaluation_attempt(
        self,
        observation_id: str,
        *,
        tenant_id: str,
        evaluated_at: datetime | None = None,
        summary: str | None = None,
        next_eval_not_before: datetime | None = None,
        evaluator_failure_count: int | None = None,
    ) -> RecoveryObservation | None:
        """Atomically record an evaluation attempt timestamp without changing status.

        Args:
            observation_id: The observation to update.
            tenant_id: Tenant scope for row-level isolation.
            evaluated_at: Timestamp of the evaluation (defaults to now).
            summary: Optional human-readable summary to persist.
            next_eval_not_before: When provided, sets ``last_evaluated_at`` to
                this future timestamp instead of ``evaluated_at``. This causes
                the fair scheduler (order by ``last_evaluated_at ASC``) to
                naturally defer the observation until the backoff window elapses.
                Must be >= ``evaluated_at`` (or now) to be meaningful.
            evaluator_failure_count: When provided, stores the updated failure
                count into ``metadata["evaluator_failure_count"]`` without
                overwriting other metadata keys.
        """
        with SessionLocal() as session:
            model = session.query(RecoveryObservationModel).filter(
                RecoveryObservationModel.observation_id == observation_id,
                RecoveryObservationModel.tenant_id == tenant_id,
            ).with_for_update().first()

            if not model:
                return None

            now = evaluated_at or datetime.now(timezone.utc)
            if now.tzinfo is None:
                now = now.replace(tzinfo=timezone.utc)

            # Use backoff target time if provided; otherwise record actual time
            scheduler_ts = next_eval_not_before if next_eval_not_before is not None else now
            if scheduler_ts.tzinfo is None:
                scheduler_ts = scheduler_ts.replace(tzinfo=timezone.utc)

            model.last_evaluated_at = scheduler_ts
            model.updated_at = now
            if summary is not None:
                model.evaluation_summary = summary

            # Persist updated failure count in existing metadata JSONB column
            if evaluator_failure_count is not None:
                meta = dict(model.metadata_json or {})
                meta["evaluator_failure_count"] = evaluator_failure_count
                model.metadata_json = meta

            session.commit()
            return self._to_domain(model)

    def update_evaluation(
        self,
        observation_id: str,
        *,
        tenant_id: str,
        status: RecoveryStatus,
        summary: str,
        signals_verified: list[str] | None = None,
        signals_failed: list[str] | None = None,
        escalation_reason: str | None = None,
    ) -> RecoveryObservation | None:
        """Atomically record a recovery evaluation result."""
        with SessionLocal() as session:
            model = session.query(RecoveryObservationModel).filter(
                RecoveryObservationModel.observation_id == observation_id,
                RecoveryObservationModel.tenant_id == tenant_id,
            ).with_for_update().first()

            if not model:
                return None

            now = datetime.now(timezone.utc)
            model.status = str(status)
            model.evaluation_summary = summary
            model.last_evaluated_at = now
            model.updated_at = now
            if escalation_reason:
                model.escalation_reason = escalation_reason

            meta = dict(model.metadata_json or {})
            if signals_verified is not None:
                meta["signals_verified"] = signals_verified
            if signals_failed is not None:
                meta["signals_failed"] = signals_failed
            model.metadata_json = meta

            session.commit()
            return self._to_domain(model)

    def record_post_remediation_evidence(
        self,
        observation_id: str,
        *,
        tenant_id: str,
        evidence: dict[str, Any],
    ) -> RecoveryObservation | None:
        """Append an observed telemetry event to the post-remediation evidence log."""
        with SessionLocal() as session:
            model = session.query(RecoveryObservationModel).filter(
                RecoveryObservationModel.observation_id == observation_id,
                RecoveryObservationModel.tenant_id == tenant_id,
            ).with_for_update().first()

            if not model:
                return None

            current_list = list(model.post_remediation_evidence or [])
            current_list.append(evidence)
            model.post_remediation_evidence = current_list
            model.updated_at = datetime.now(timezone.utc)

            session.commit()
            return self._to_domain(model)

    def advance_attempt(
        self,
        observation_id: str,
        *,
        tenant_id: str,
        attempt_number: int,
        task_id: str,
        proposal_id: str,
        started_at: datetime,
        deadline: datetime,
        cooldown_deadline: datetime | None,
        status: RecoveryStatus = RecoveryStatus.OBSERVING,
    ) -> RecoveryObservation | None:
        """Advance the observation to the next remediation attempt cycle."""
        with SessionLocal() as session:
            model = session.query(RecoveryObservationModel).filter(
                RecoveryObservationModel.observation_id == observation_id,
                RecoveryObservationModel.tenant_id == tenant_id,
            ).with_for_update().first()

            if not model:
                return None

            now = datetime.now(timezone.utc)
            model.attempt_number = attempt_number
            model.task_id = task_id
            model.proposal_id = proposal_id
            model.status = str(status)
            model.started_at = started_at
            model.deadline = deadline
            model.cooldown_deadline = cooldown_deadline
            model.updated_at = now

            session.commit()
            return self._to_domain(model)
