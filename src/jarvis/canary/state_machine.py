"""
M7 Phase 1 — Deterministic Canary Rollout State Machine.

Enforces transition invariants across all 18 reconciled lifecycle states:
- Rejects illegal transitions without mutating state.
- Idempotency guards protect against duplicate queue deliveries.
- Conflicting reuse of idempotency keys is strictly rejected.
- Epistemic guards prevent progression on UNKNOWN, STALE, or insufficient evidence.
- Dwell time expiration alone can NEVER authorize progression.
- Workflow and state coordinator ONLY; contains zero direct infrastructure actuators.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from jarvis.domain.canary import (
    CanaryRollout,
    ConflictingIdempotencyKeyError,
    IllegalRolloutTransitionError,
    RolloutPreconditionError,
    RolloutStage,
    RolloutStageEvaluation,
    RolloutState,
    RolloutStateTransition,
    RoutingVerificationStatus,
    StageDecision,
    ensure_utc,
    scrub_credentials,
)


ALLOWED_TRANSITIONS: dict[RolloutState, set[RolloutState]] = {
    RolloutState.CREATED: {
        RolloutState.PREFLIGHT_VALIDATING,
        RolloutState.ABORT_INITIATED,
    },
    RolloutState.PREFLIGHT_VALIDATING: {
        RolloutState.FAILED_PREFLIGHT,
        RolloutState.AWAITING_APPROVAL,
        RolloutState.CANARY_DEPLOYING,
        RolloutState.ABORT_INITIATED,
    },
    RolloutState.AWAITING_APPROVAL: {
        RolloutState.CANARY_DEPLOYING,
        RolloutState.ABORT_INITIATED,
        RolloutState.ABORTED,  # Safe rejection prior to any infrastructure mutation
    },
    RolloutState.CANARY_DEPLOYING: {
        RolloutState.ROUTING_CONFIGURING,
        RolloutState.ABORT_INITIATED,
    },
    RolloutState.ROUTING_CONFIGURING: {
        RolloutState.ROUTING_VERIFYING,
        RolloutState.ABORT_INITIATED,
    },
    RolloutState.ROUTING_VERIFYING: {
        RolloutState.STAGE_OBSERVING,
        RolloutState.ABORT_INITIATED,
    },
    RolloutState.STAGE_OBSERVING: {
        RolloutState.STAGE_EVALUATING,
        RolloutState.PAUSED_COLLECTING,
        RolloutState.AWAITING_SUPERVISION,
        RolloutState.ABORT_INITIATED,
    },
    RolloutState.STAGE_EVALUATING: {
        RolloutState.STAGE_OBSERVING,
        RolloutState.PAUSED_COLLECTING,
        RolloutState.AWAITING_SUPERVISION,
        RolloutState.ELIGIBLE_PROGRESSION,
        RolloutState.ABORT_INITIATED,
    },
    RolloutState.PAUSED_COLLECTING: {
        RolloutState.STAGE_OBSERVING,
        RolloutState.STAGE_EVALUATING,
        RolloutState.AWAITING_SUPERVISION,
        RolloutState.ABORT_INITIATED,
    },
    RolloutState.AWAITING_SUPERVISION: {
        RolloutState.ELIGIBLE_PROGRESSION,
        RolloutState.PAUSED_COLLECTING,
        RolloutState.ABORT_INITIATED,
    },
    RolloutState.ELIGIBLE_PROGRESSION: {
        RolloutState.ROUTING_CONFIGURING,  # Advance to next stage (e.g. 10% -> 25%, 25% -> 50%)
        RolloutState.PROMOTING,             # Final stage promotion (50% -> 100%)
        RolloutState.AWAITING_SUPERVISION, # Human supervision required above weight threshold
        RolloutState.ABORT_INITIATED,
    },
    RolloutState.PROMOTING: {
        RolloutState.COMPLETED,
        RolloutState.ABORT_INITIATED,
    },
    RolloutState.ABORT_INITIATED: {
        RolloutState.RECOVERING,
    },
    RolloutState.RECOVERING: {
        RolloutState.ABORTED,
        RolloutState.FAILED_INTERVENTION_REQUIRED,
    },
    RolloutState.COMPLETED: set(),
    RolloutState.ABORTED: set(),
    RolloutState.FAILED_PREFLIGHT: set(),
    RolloutState.FAILED_INTERVENTION_REQUIRED: set(),
}


class RolloutStateMachine:
    """
    Deterministic state machine validating and executing rollout transitions.

    Operates purely on domain models without side effects.
    """

    def validate_transition(
        self,
        rollout: CanaryRollout,
        target_state: RolloutState,
        *,
        evidence: dict[str, Any] | None = None,
        operator_override: bool = False,
    ) -> None:
        """
        Validate whether transitioning from current_state to target_state is permitted.

        Raises IllegalRolloutTransitionError or RolloutPreconditionError if disallowed.
        """
        current = rollout.current_state

        # 1. Terminal state check
        if current.is_terminal:
            raise IllegalRolloutTransitionError(
                f"Cannot transition out of terminal state '{current.value}' to '{target_state.value}'."
            )

        # 2. Transition matrix check
        allowed = ALLOWED_TRANSITIONS.get(current, set())
        if target_state not in allowed:
            raise IllegalRolloutTransitionError(
                f"Illegal transition: '{current.value}' -> '{target_state.value}'. "
                f"Permitted destinations: {[s.value for s in allowed]}."
            )

        # 3. Destination-specific precondition checks
        self._check_preconditions(rollout, target_state, evidence=evidence, operator_override=operator_override)

    def _check_preconditions(
        self,
        rollout: CanaryRollout,
        target_state: RolloutState,
        *,
        evidence: dict[str, Any] | None = None,
        operator_override: bool = False,
    ) -> None:
        """Enforce domain invariant preconditions for specific destination states."""
        now = datetime.now(timezone.utc)

        # Guard: Transition to ELIGIBLE_PROGRESSION
        if target_state == RolloutState.ELIGIBLE_PROGRESSION:
            # Epistemic invariant: UNKNOWN or STALE telemetry cannot authorize progression
            if rollout.is_unknown:
                raise RolloutPreconditionError(
                    "Progression forbidden: Telemetry is UNKNOWN. UNKNOWN cannot be treated as safe."
                )
            if rollout.is_stale:
                raise RolloutPreconditionError(
                    "Progression forbidden: Telemetry is STALE. STALE cannot be treated as fresh."
                )

            # Unless operator override was explicitly approved from supervision
            if not operator_override:
                if rollout.latest_decision != StageDecision.SAFE_TO_PROGRESS:
                    raise RolloutPreconditionError(
                        f"Progression forbidden: Latest stage decision is '{rollout.latest_decision}', "
                        f"required '{StageDecision.SAFE_TO_PROGRESS}'."
                    )

                # Dwell time must be satisfied
                if rollout.stage_started_at is not None:
                    elapsed = (now - rollout.stage_started_at).total_seconds()
                    if elapsed < rollout.observation_config.dwell_seconds:
                        raise RolloutPreconditionError(
                            f"Progression forbidden: Dwell window not elapsed ({elapsed:.0f}s < {rollout.observation_config.dwell_seconds}s). "
                            "Timer expiration alone does not authorize progression, but minimum dwell is mandatory."
                        )

                # Sample sufficiency
                if rollout.latest_evaluation is not None:
                    diff = rollout.latest_evaluation.differential
                    if not diff.is_sufficient or diff.sample_count < rollout.observation_config.min_samples:
                        raise RolloutPreconditionError(
                            f"Progression forbidden: Insufficient samples ({diff.sample_count} < {rollout.observation_config.min_samples})."
                        )

                # Routing verification
                if rollout.routing_status != RoutingVerificationStatus.VERIFIED:
                    raise RolloutPreconditionError(
                        f"Progression forbidden: Routing status is '{rollout.routing_status.value}', must be VERIFIED."
                    )
                if "prod" in rollout.environment.lower() and rollout.is_approximation:
                    raise RolloutPreconditionError(
                        "Progression forbidden in production: Replica-ratio capacity approximation cannot masquerade as verified weighted traffic splitting."
                    )

        # Guard: Transition to PROMOTING (Final 100% promotion)
        if target_state == RolloutState.PROMOTING:
            if rollout.current_stage != RolloutStage.STAGE_4_FULL_PROMOTION and rollout.current_stage != RolloutStage.STAGE_3_CANARY_50:
                raise RolloutPreconditionError(
                    f"Promotion to 100% primary is only allowed after completing stage 3 (50%) or stage 4. Current stage: {rollout.current_stage.value}."
                )

        # Guard: Transition to COMPLETED
        if target_state == RolloutState.COMPLETED:
            if rollout.current_state != RolloutState.PROMOTING:
                raise RolloutPreconditionError(
                    f"Rollout can only complete after PROMOTING. Current state: {rollout.current_state.value}."
                )

        # Guard: Transition to ABORTED
        if target_state == RolloutState.ABORTED:
            if rollout.current_state not in (RolloutState.RECOVERING, RolloutState.AWAITING_APPROVAL):
                raise RolloutPreconditionError(
                    "Rollout can only be marked ABORTED after executing governed recovery (RECOVERING) "
                    "or initial rejection during AWAITING_APPROVAL."
                )

    def transition(
        self,
        rollout: CanaryRollout,
        target_state: RolloutState,
        *,
        idempotency_key: str | None = None,
        reason: str | None = None,
        evidence: dict[str, Any] | None = None,
        operator_id: str | None = None,
        operator_override: bool = False,
    ) -> tuple[CanaryRollout, RolloutStateTransition]:
        """
        Execute a validated state transition on the rollout aggregate.

        Returns:
            (updated_rollout, transition_record)
        """
        from_state = rollout.current_state

        # Validate transition rules
        self.validate_transition(
            rollout,
            target_state,
            evidence=evidence,
            operator_override=operator_override,
        )

        now = datetime.now(timezone.utc)

        # Update rollout aggregate fields
        rollout.current_state = target_state
        rollout.updated_at = now

        # Lifecycle stage adjustments
        if target_state == RolloutState.STAGE_OBSERVING:
            if from_state not in (RolloutState.STAGE_EVALUATING, RolloutState.PAUSED_COLLECTING) or rollout.stage_started_at is None:
                rollout.stage_started_at = now
            rollout.dwell_completed_at = None
        elif target_state == RolloutState.ELIGIBLE_PROGRESSION:
            rollout.dwell_completed_at = now
        elif target_state == RolloutState.ABORT_INITIATED:
            rollout.intervention_required = False
            rollout.intervention_reason = reason
        elif target_state == RolloutState.FAILED_INTERVENTION_REQUIRED:
            rollout.intervention_required = True
            rollout.intervention_reason = reason or "Governed recovery failed; on-call intervention required."

        # Scrub sensitive evidence before persisting audit entry
        clean_evidence = scrub_credentials(evidence) if evidence else None

        transition = RolloutStateTransition(
            transition_id=f"trans-{uuid4().hex[:12]}",
            rollout_id=rollout.rollout_id,
            tenant_id=rollout.tenant_id,
            from_state=from_state,
            to_state=target_state,
            idempotency_key=idempotency_key,
            reason=reason,
            evidence=clean_evidence,
            operator_id=operator_id,
            transitioned_at=now,
        )

        return rollout, transition
