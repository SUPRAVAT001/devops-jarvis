"""
Unit tests for M7 Phase 1 — Deterministic Canary State Machine.

Verifies:
- Valid lifecycle state progression
- Deterministic rejection of illegal transitions without mutating state
- Epistemic invariants: UNKNOWN/STALE/insufficient evidence cannot authorize progression
- Dwell time expiration alone cannot authorize progression
- Routing must be VERIFIED before progression
- Governed recovery sequence enforcement (cannot jump directly from ABORT_INITIATED to ABORTED)
- Terminal states have zero outbound transitions
"""

from datetime import datetime, timedelta, timezone
import pytest

from jarvis.canary.state_machine import RolloutStateMachine
from jarvis.domain.canary import (
    CanaryMetricDifferential,
    CanaryRollout,
    IllegalRolloutTransitionError,
    ObservationWindowConfig,
    RolloutPreconditionError,
    RolloutStage,
    RolloutStageEvaluation,
    RolloutState,
    RoutingCapability,
    RoutingVerificationStatus,
    StageDecision,
)


@pytest.fixture
def sm():
    return RolloutStateMachine()


@pytest.fixture
def base_rollout():
    obs = ObservationWindowConfig(
        environment="development",
        dwell_seconds=60,
        min_samples=10,
        max_observation_seconds=300,
        freshness_threshold_seconds=60,
    )
    return CanaryRollout(
        rollout_id="ro-test-01",
        tenant_id="tenant-sm",
        workload_name="payment-service",
        namespace="dev",
        environment="development",
        target_image="payment-service:v2.1.0",
        task_id="tsk-sm-01",
        observation_config=obs,
    )


def test_valid_happy_path_progression(sm, base_rollout):
    """Verify standard happy-path transition flow up to observation."""
    r = base_rollout
    assert r.current_state == RolloutState.CREATED

    # 1. Start preflight
    r, t1 = sm.transition(r, RolloutState.PREFLIGHT_VALIDATING)
    assert r.current_state == RolloutState.PREFLIGHT_VALIDATING
    assert t1.from_state == RolloutState.CREATED
    assert t1.to_state == RolloutState.PREFLIGHT_VALIDATING

    # 2. Deploy canary workload
    r, t2 = sm.transition(r, RolloutState.CANARY_DEPLOYING)
    assert r.current_state == RolloutState.CANARY_DEPLOYING

    # 3. Apply routing configuration
    r, t3 = sm.transition(r, RolloutState.ROUTING_CONFIGURING)
    assert r.current_state == RolloutState.ROUTING_CONFIGURING

    # 4. Verify routing on data plane
    r, t4 = sm.transition(r, RolloutState.ROUTING_VERIFYING)
    assert r.current_state == RolloutState.ROUTING_VERIFYING

    # 5. Begin stage observation
    r, t5 = sm.transition(r, RolloutState.STAGE_OBSERVING)
    assert r.current_state == RolloutState.STAGE_OBSERVING
    assert r.stage_started_at is not None


def test_illegal_transitions_rejected(sm, base_rollout):
    """Verify invalid transitions raise IllegalRolloutTransitionError without modifying state."""
    r = base_rollout
    initial_state = r.current_state

    # Cannot jump directly from CREATED to COMPLETED
    with pytest.raises(IllegalRolloutTransitionError):
        sm.transition(r, RolloutState.COMPLETED)
    assert r.current_state == initial_state

    # Cannot jump directly from CREATED to ELIGIBLE_PROGRESSION
    with pytest.raises(IllegalRolloutTransitionError):
        sm.transition(r, RolloutState.ELIGIBLE_PROGRESSION)
    assert r.current_state == initial_state


def test_terminal_state_outbound_transitions_rejected(sm, base_rollout):
    """Verify terminal states (COMPLETED, ABORTED, etc.) reject all outbound transitions."""
    r = base_rollout
    r.current_state = RolloutState.COMPLETED

    with pytest.raises(IllegalRolloutTransitionError, match="terminal state"):
        sm.transition(r, RolloutState.CREATED)

    r.current_state = RolloutState.ABORTED
    with pytest.raises(IllegalRolloutTransitionError, match="terminal state"):
        sm.transition(r, RolloutState.PREFLIGHT_VALIDATING)


def test_progression_preconditions_enforced(sm, base_rollout):
    """Verify stage progression mandates dwell time, samples, fresh telemetry, and verified routing."""
    r = base_rollout
    r.current_state = RolloutState.STAGE_EVALUATING
    r.stage_started_at = datetime.now(timezone.utc)  # Just started, dwell not elapsed
    r.routing_status = RoutingVerificationStatus.VERIFIED

    diff = CanaryMetricDifferential.calculate(
        baseline_err=0.0,
        canary_err=0.0,
        baseline_p95=50.0,
        canary_p95=50.0,
        sample_count=20,
        min_samples=10,
    )
    eval_record = RolloutStageEvaluation(
        rollout_id=r.rollout_id,
        tenant_id=r.tenant_id,
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        decision=StageDecision.SAFE_TO_PROGRESS,
        differential=diff,
        decision_reason="Clean metrics",
    )
    r.latest_decision = StageDecision.SAFE_TO_PROGRESS
    r.latest_evaluation = eval_record

    # 1. Failure: Dwell time not elapsed
    with pytest.raises(RolloutPreconditionError, match="Dwell window not elapsed"):
        sm.transition(r, RolloutState.ELIGIBLE_PROGRESSION)

    # Fast forward dwell start time
    r.stage_started_at = datetime.now(timezone.utc) - timedelta(seconds=120)

    # 2. Failure: Telemetry is UNKNOWN
    r.is_unknown = True
    with pytest.raises(RolloutPreconditionError, match="UNKNOWN"):
        sm.transition(r, RolloutState.ELIGIBLE_PROGRESSION)
    r.is_unknown = False

    # 3. Failure: Telemetry is STALE
    r.is_stale = True
    with pytest.raises(RolloutPreconditionError, match="STALE"):
        sm.transition(r, RolloutState.ELIGIBLE_PROGRESSION)
    r.is_stale = False

    # 4. Failure: Routing is unverified
    r.routing_status = RoutingVerificationStatus.UNVERIFIED
    with pytest.raises(RolloutPreconditionError, match="Routing status is 'unverified'"):
        sm.transition(r, RolloutState.ELIGIBLE_PROGRESSION)
    r.routing_status = RoutingVerificationStatus.VERIFIED

    # 5. Success: When all preconditions evaluate to TRUE
    r, t = sm.transition(r, RolloutState.ELIGIBLE_PROGRESSION)
    assert r.current_state == RolloutState.ELIGIBLE_PROGRESSION
    assert r.dwell_completed_at is not None


def test_governed_recovery_sequence_enforced(sm, base_rollout):
    """Verify abort must follow: ABORT_INITIATED -> RECOVERING -> ABORTED/FAILED."""
    r = base_rollout
    r.current_state = RolloutState.STAGE_OBSERVING

    # Emergency abort initiated
    r, t1 = sm.transition(r, RolloutState.ABORT_INITIATED, reason="Operator abort")
    assert r.current_state == RolloutState.ABORT_INITIATED

    # Cannot jump directly to ABORTED before executing recovery
    with pytest.raises(IllegalRolloutTransitionError):
        sm.transition(r, RolloutState.ABORTED)

    # Must transition to RECOVERING first
    r, t2 = sm.transition(r, RolloutState.RECOVERING)
    assert r.current_state == RolloutState.RECOVERING

    # From RECOVERING, can complete to ABORTED
    r, t3 = sm.transition(r, RolloutState.ABORTED)
    assert r.current_state == RolloutState.ABORTED
    assert r.current_state.is_terminal is True


def test_recovery_failure_transitions_to_intervention_required(sm, base_rollout):
    """Verify failed recovery results in FAILED_INTERVENTION_REQUIRED with intervention flag."""
    r = base_rollout
    r.current_state = RolloutState.RECOVERING

    r, t = sm.transition(
        r,
        RolloutState.FAILED_INTERVENTION_REQUIRED,
        reason="Baseline deployment degraded during recovery",
    )
    assert r.current_state == RolloutState.FAILED_INTERVENTION_REQUIRED
    assert r.intervention_required is True
    assert "Baseline deployment degraded" in r.intervention_reason
