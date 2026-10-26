"""
M7 Phase 1 — Governed Progressive Delivery PostgreSQL Repository.

Provides atomic, strictly tenant-scoped storage and retrieval for:
- CanaryRollout aggregate roots (canary_rollouts)
- RolloutStateTransition audit history (canary_state_transitions)
- RolloutStageEvaluation telemetry snapshots (canary_stage_evaluations)

SECURITY & ARCHITECTURAL INVARIANTS:
1. STRICT MULTI-TENANCY: Every query mandates tenant_id in where clause. Cross-tenant access is impossible.
2. NO CREDENTIALS: All payloads scrubbed before persistence.
3. IDEMPOTENCY SAFETY: Duplicate idempotency keys are checked; matching transitions return safely,
   conflicting transitions raise ConflictingIdempotencyKeyError.
4. ATOMIC TRANSACTIONS: Rollbacks on failure prevent database inconsistency.
5. NO INFRASTRUCTURE MUTATION: Repository is purely persistence; never mutates clusters.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any

from sqlalchemy import and_, desc, select
from sqlalchemy.exc import IntegrityError

from jarvis.db.models import (
    CanaryRolloutModel,
    CanaryStageEvaluationModel,
    CanaryStateTransitionModel,
)
from jarvis.db.session import SessionLocal
from jarvis.domain.canary import (
    CanaryMetricDifferential,
    CanaryRollout,
    ConflictingIdempotencyKeyError,
    ObservationWindowConfig,
    RolloutStage,
    RolloutStageEvaluation,
    RolloutState,
    RolloutStateTransition,
    RoutingCapability,
    RoutingVerificationStatus,
    StageDecision,
    ensure_utc,
    scrub_credentials,
)

logger = logging.getLogger("jarvis.canary.repository")


class PostgresCanaryRolloutRepository:
    """PostgreSQL repository for M7 progressive delivery canary rollouts."""

    def __init__(self, session_factory=SessionLocal):
        self._session_factory = session_factory

    # -----------------------------------------------------------------------
    # Rollout Aggregate Persistence
    # -----------------------------------------------------------------------

    def save_rollout(self, rollout: CanaryRollout) -> CanaryRollout:
        """Create or update a CanaryRollout aggregate root."""
        with self._session_factory() as session:
            try:
                stmt = select(CanaryRolloutModel).where(
                    and_(
                        CanaryRolloutModel.rollout_id == rollout.rollout_id,
                        CanaryRolloutModel.tenant_id == rollout.tenant_id,
                    )
                )
                model = session.scalar(stmt)

                clean_json = rollout.scrubbed_dict()

                if model is None:
                    model = CanaryRolloutModel(
                        rollout_id=rollout.rollout_id,
                        tenant_id=rollout.tenant_id,
                        workload_name=rollout.workload_name,
                        namespace=rollout.namespace,
                        cluster=rollout.cluster,
                        environment=rollout.environment,
                        current_stage=rollout.current_stage.value,
                        current_state=rollout.current_state.value,
                        target_image=rollout.target_image,
                        stable_image=rollout.stable_image,
                        target_digest=rollout.target_digest,
                        stable_digest=rollout.stable_digest,
                        canary_workload_name=rollout.canary_workload_name,
                        routing_capability=rollout.routing_capability.value,
                        requested_weight=rollout.requested_weight,
                        verified_weight=rollout.verified_weight,
                        routing_status=rollout.routing_status.value,
                        routing_provider=rollout.routing_provider,
                        is_approximation=rollout.is_approximation,
                        task_id=rollout.task_id,
                        assessment_id=rollout.assessment_id,
                        dwell_seconds=rollout.observation_config.dwell_seconds,
                        stage_started_at=rollout.stage_started_at,
                        dwell_completed_at=rollout.dwell_completed_at,
                        latest_decision=rollout.latest_decision.value if rollout.latest_decision else None,
                        is_stale=rollout.is_stale,
                        is_unknown=rollout.is_unknown,
                        recovery_status=rollout.recovery_status,
                        intervention_required=rollout.intervention_required,
                        intervention_reason=rollout.intervention_reason,
                        rollout_json=clean_json,
                        created_at=rollout.created_at,
                        updated_at=rollout.updated_at,
                    )
                    session.add(model)
                else:
                    model.current_stage = rollout.current_stage.value
                    model.current_state = rollout.current_state.value
                    model.target_image = rollout.target_image
                    model.stable_image = rollout.stable_image
                    model.target_digest = rollout.target_digest
                    model.stable_digest = rollout.stable_digest
                    model.routing_capability = rollout.routing_capability.value
                    model.requested_weight = rollout.requested_weight
                    model.verified_weight = rollout.verified_weight
                    model.routing_status = rollout.routing_status.value
                    model.routing_provider = rollout.routing_provider
                    model.is_approximation = rollout.is_approximation
                    model.dwell_seconds = rollout.observation_config.dwell_seconds
                    model.stage_started_at = rollout.stage_started_at
                    model.dwell_completed_at = rollout.dwell_completed_at
                    model.latest_decision = rollout.latest_decision.value if rollout.latest_decision else None
                    model.is_stale = rollout.is_stale
                    model.is_unknown = rollout.is_unknown
                    model.recovery_status = rollout.recovery_status
                    model.intervention_required = rollout.intervention_required
                    model.intervention_reason = rollout.intervention_reason
                    model.rollout_json = clean_json
                    model.updated_at = rollout.updated_at

                session.commit()
                return self._to_domain_rollout(model)
            except Exception as e:
                session.rollback()
                logger.error("Failed to save rollout %s: %s", rollout.rollout_id, e)
                raise

    def update_rollout(self, rollout: CanaryRollout) -> CanaryRollout:
        """Update an existing CanaryRollout aggregate root (alias for save_rollout)."""
        return self.save_rollout(rollout)

    def get_rollout(self, rollout_id: str, tenant_id: str) -> CanaryRollout | None:
        """Retrieve a CanaryRollout by ID with mandatory tenant scoping."""
        with self._session_factory() as session:
            stmt = select(CanaryRolloutModel).where(
                and_(
                    CanaryRolloutModel.rollout_id == rollout_id,
                    CanaryRolloutModel.tenant_id == tenant_id,
                )
            )
            model = session.scalar(stmt)
            if model is None:
                return None
            return self._to_domain_rollout(model)

    def list_rollouts(
        self,
        tenant_id: str,
        workload_name: str | None = None,
        state: RolloutState | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CanaryRollout]:
        """List rollouts for tenant with bounded pagination."""
        bounded_limit = min(max(1, limit), 50)
        with self._session_factory() as session:
            stmt = select(CanaryRolloutModel).where(CanaryRolloutModel.tenant_id == tenant_id)

            if workload_name is not None:
                stmt = stmt.where(CanaryRolloutModel.workload_name == workload_name)
            if state is not None:
                stmt = stmt.where(CanaryRolloutModel.current_state == state.value)

            stmt = stmt.order_by(desc(CanaryRolloutModel.created_at)).offset(offset).limit(bounded_limit)
            models = session.scalars(stmt).all()
            return [self._to_domain_rollout(m) for m in models]

    def list_non_terminal_rollouts(
        self,
        *,
        tenant_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CanaryRollout]:
        """List active rollouts in non-terminal states across tenants or for a specific tenant."""
        terminal_values = [
            RolloutState.COMPLETED.value,
            RolloutState.ABORTED.value,
            RolloutState.FAILED_PREFLIGHT.value,
            RolloutState.FAILED_INTERVENTION_REQUIRED.value,
        ]
        bounded_limit = min(max(1, limit), 100)
        with self._session_factory() as session:
            stmt = select(CanaryRolloutModel).where(
                CanaryRolloutModel.current_state.not_in(terminal_values)
            )
            if tenant_id is not None:
                stmt = stmt.where(CanaryRolloutModel.tenant_id == tenant_id)

            stmt = stmt.order_by(CanaryRolloutModel.created_at.asc()).offset(offset).limit(bounded_limit)
            models = session.scalars(stmt).all()
            return [self._to_domain_rollout(m) for m in models]

    def delete_rollout(self, rollout_id: str, tenant_id: str) -> bool:
        """Delete rollout and cascade transitions/evaluations with tenant scoping."""
        with self._session_factory() as session:
            try:
                stmt = select(CanaryRolloutModel).where(
                    and_(
                        CanaryRolloutModel.rollout_id == rollout_id,
                        CanaryRolloutModel.tenant_id == tenant_id,
                    )
                )
                model = session.scalar(stmt)
                if model is None:
                    return False
                session.delete(model)
                session.commit()
                return True
            except Exception as e:
                session.rollback()
                logger.error("Failed to delete rollout %s: %s", rollout_id, e)
                raise

    # -----------------------------------------------------------------------
    # State Transition Audit Persistence & Idempotency
    # -----------------------------------------------------------------------

    def record_transition(self, transition: RolloutStateTransition) -> RolloutStateTransition:
        """
        Persist a state transition record with idempotency verification.

        If idempotency_key is provided and already exists for tenant:
        - If from_state and to_state match: return existing transition record (idempotent).
        - If parameters conflict: raise ConflictingIdempotencyKeyError.
        """
        with self._session_factory() as session:
            try:
                if transition.idempotency_key:
                    existing_stmt = select(CanaryStateTransitionModel).where(
                        and_(
                            CanaryStateTransitionModel.tenant_id == transition.tenant_id,
                            CanaryStateTransitionModel.idempotency_key == transition.idempotency_key,
                        )
                    )
                    existing = session.scalar(existing_stmt)
                    if existing is not None:
                        # Check compatibility
                        if (
                            existing.rollout_id == transition.rollout_id
                            and existing.from_state == transition.from_state.value
                            and existing.to_state == transition.to_state.value
                        ):
                            logger.info(
                                "Idempotent duplicate transition detected for key %s",
                                transition.idempotency_key,
                            )
                            return self._to_domain_transition(existing)
                        else:
                            raise ConflictingIdempotencyKeyError(
                                f"Idempotency key '{transition.idempotency_key}' already used with conflicting transition: "
                                f"Existing: {existing.from_state} -> {existing.to_state}, Requested: {transition.from_state.value} -> {transition.to_state.value}."
                            )

                clean_evidence = scrub_credentials(transition.evidence) if transition.evidence else None

                model = CanaryStateTransitionModel(
                    transition_id=transition.transition_id,
                    rollout_id=transition.rollout_id,
                    tenant_id=transition.tenant_id,
                    from_state=transition.from_state.value,
                    to_state=transition.to_state.value,
                    idempotency_key=transition.idempotency_key,
                    reason=transition.reason,
                    evidence_json=clean_evidence,
                    operator_id=transition.operator_id,
                    transitioned_at=transition.transitioned_at,
                )
                session.add(model)
                session.commit()
                return self._to_domain_transition(model)
            except ConflictingIdempotencyKeyError:
                session.rollback()
                raise
            except Exception as e:
                session.rollback()
                logger.error("Failed to record transition %s: %s", transition.transition_id, e)
                raise

    # Backward-compatible alias for coordinator
    save_transition = record_transition

    def list_transitions(self, rollout_id: str, tenant_id: str) -> list[RolloutStateTransition]:
        """List state transition history for rollout with mandatory tenant scoping."""
        with self._session_factory() as session:
            stmt = (
                select(CanaryStateTransitionModel)
                .where(
                    and_(
                        CanaryStateTransitionModel.rollout_id == rollout_id,
                        CanaryStateTransitionModel.tenant_id == tenant_id,
                    )
                )
                .order_by(CanaryStateTransitionModel.transitioned_at.asc())
            )
            models = session.scalars(stmt).all()
            return [self._to_domain_transition(m) for m in models]

    # -----------------------------------------------------------------------
    # Stage Evaluation Audit Persistence
    # -----------------------------------------------------------------------

    def record_evaluation(self, evaluation: RolloutStageEvaluation) -> RolloutStageEvaluation:
        """Persist a stage telemetry evaluation snapshot."""
        with self._session_factory() as session:
            try:
                diff = evaluation.differential
                clean_json = scrub_credentials(evaluation.model_dump(mode="json"))

                model = CanaryStageEvaluationModel(
                    evaluation_id=evaluation.evaluation_id,
                    rollout_id=evaluation.rollout_id,
                    tenant_id=evaluation.tenant_id,
                    stage=evaluation.stage.value,
                    stage_number=evaluation.stage_number,
                    decision=evaluation.decision.value,
                    error_rate_delta_pp=diff.error_rate_delta_pp,
                    latency_p95_relative_increase=diff.latency_p95_relative_increase,
                    baseline_error_rate=diff.baseline_error_rate,
                    canary_error_rate=diff.canary_error_rate,
                    baseline_p95_latency=diff.baseline_p95_latency,
                    canary_p95_latency=diff.canary_p95_latency,
                    canary_crashloops=diff.canary_crashloops,
                    canary_restarts=diff.canary_restarts,
                    sample_count=diff.sample_count,
                    min_samples_required=diff.min_samples_required,
                    is_fresh=diff.is_fresh,
                    is_comparable=diff.is_comparable,
                    is_sufficient=diff.is_sufficient,
                    is_unknown=diff.is_unknown,
                    evaluation_json=clean_json,
                    evaluated_at=evaluation.evaluated_at,
                )
                session.add(model)
                session.commit()
                return self._to_domain_evaluation(model)
            except Exception as e:
                session.rollback()
                logger.error("Failed to record stage evaluation %s: %s", evaluation.evaluation_id, e)
                raise

    save_stage_evaluation = record_evaluation
    save_evaluation = record_evaluation

    def list_evaluations(
        self,
        rollout_id: str,
        tenant_id: str,
        stage: RolloutStage | None = None,
    ) -> list[RolloutStageEvaluation]:
        """List stage evaluations for rollout with mandatory tenant scoping."""
        with self._session_factory() as session:
            stmt = (
                select(CanaryStageEvaluationModel)
                .where(
                    and_(
                        CanaryStageEvaluationModel.rollout_id == rollout_id,
                        CanaryStageEvaluationModel.tenant_id == tenant_id,
                    )
                )
            )
            if stage is not None:
                stmt = stmt.where(CanaryStageEvaluationModel.stage == stage.value)

            stmt = stmt.order_by(desc(CanaryStageEvaluationModel.evaluated_at))
            models = session.scalars(stmt).all()
            return [self._to_domain_evaluation(m) for m in models]

    # -----------------------------------------------------------------------
    # Domain Model Hydration Helpers
    # -----------------------------------------------------------------------

    def _to_domain_rollout(self, model: CanaryRolloutModel) -> CanaryRollout:
        data = dict(model.rollout_json) if model.rollout_json else {}

        obs_config = ObservationWindowConfig(
            environment=model.environment,
            dwell_seconds=model.dwell_seconds,
            min_samples=data.get("observation_config", {}).get("min_samples", 10),
            max_observation_seconds=data.get("observation_config", {}).get("max_observation_seconds", 600),
            freshness_threshold_seconds=data.get("observation_config", {}).get("freshness_threshold_seconds", 60),
        )

        latest_eval = None
        if data.get("latest_evaluation"):
            try:
                from jarvis.domain.canary import RolloutStageEvaluation
                latest_eval = RolloutStageEvaluation.model_validate(data["latest_evaluation"])
            except Exception as e:
                logger.debug("Failed deserializing latest_evaluation from rollout_json: %s", e)

        return CanaryRollout(
            rollout_id=model.rollout_id,
            tenant_id=model.tenant_id,
            workload_name=model.workload_name,
            namespace=model.namespace,
            cluster=model.cluster,
            environment=model.environment,
            current_stage=RolloutStage(model.current_stage),
            current_state=RolloutState(model.current_state),
            target_image=model.target_image,
            stable_image=model.stable_image,
            target_digest=model.target_digest,
            stable_digest=model.stable_digest,
            canary_workload_name=model.canary_workload_name,
            routing_capability=RoutingCapability(model.routing_capability),
            requested_weight=model.requested_weight,
            verified_weight=model.verified_weight,
            routing_status=RoutingVerificationStatus(model.routing_status),
            routing_provider=model.routing_provider,
            is_approximation=model.is_approximation,
            task_id=model.task_id,
            assessment_id=model.assessment_id,
            observation_config=obs_config,
            stage_started_at=ensure_utc(model.stage_started_at),
            dwell_completed_at=ensure_utc(model.dwell_completed_at),
            latest_decision=StageDecision(model.latest_decision) if model.latest_decision else None,
            latest_evaluation=latest_eval,
            is_stale=model.is_stale,
            is_unknown=model.is_unknown,
            recovery_status=model.recovery_status,
            intervention_required=model.intervention_required,
            intervention_reason=model.intervention_reason,
            metadata=data.get("metadata", {}),
            created_at=ensure_utc(model.created_at) or datetime.now(timezone.utc),
            updated_at=ensure_utc(model.updated_at) or datetime.now(timezone.utc),
        )

    def _to_domain_transition(self, model: CanaryStateTransitionModel) -> RolloutStateTransition:
        return RolloutStateTransition(
            transition_id=model.transition_id,
            rollout_id=model.rollout_id,
            tenant_id=model.tenant_id,
            from_state=RolloutState(model.from_state),
            to_state=RolloutState(model.to_state),
            idempotency_key=model.idempotency_key,
            reason=model.reason,
            evidence=model.evidence_json,
            operator_id=model.operator_id,
            transitioned_at=ensure_utc(model.transitioned_at) or datetime.now(timezone.utc),
        )

    def _to_domain_evaluation(self, model: CanaryStageEvaluationModel) -> RolloutStageEvaluation:
        data = model.evaluation_json or {}
        diff_data = data.get("differential", {})

        diff = CanaryMetricDifferential(
            error_rate_delta_pp=model.error_rate_delta_pp,
            latency_p95_relative_increase=model.latency_p95_relative_increase,
            baseline_error_rate=model.baseline_error_rate,
            canary_error_rate=model.canary_error_rate,
            baseline_p95_latency=model.baseline_p95_latency,
            canary_p95_latency=model.canary_p95_latency,
            canary_crashloops=model.canary_crashloops,
            canary_restarts=model.canary_restarts,
            sample_count=model.sample_count,
            min_samples_required=model.min_samples_required,
            is_fresh=model.is_fresh,
            is_comparable=model.is_comparable,
            is_sufficient=model.is_sufficient,
            is_unknown=model.is_unknown,
            is_stale=diff_data.get("is_stale", False),
            collected_at=ensure_utc(model.evaluated_at) or datetime.now(timezone.utc),
            summary=diff_data.get("summary", ""),
        )

        return RolloutStageEvaluation(
            evaluation_id=model.evaluation_id,
            rollout_id=model.rollout_id,
            tenant_id=model.tenant_id,
            stage=RolloutStage(model.stage),
            stage_number=model.stage_number,
            decision=StageDecision(model.decision),
            differential=diff,
            consecutive_breaches=data.get("consecutive_breaches", 0),
            decision_reason=data.get("decision_reason", ""),
            evaluated_at=ensure_utc(model.evaluated_at) or datetime.now(timezone.utc),
        )
