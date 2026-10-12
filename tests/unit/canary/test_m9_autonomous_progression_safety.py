"""
Unit tests for M9 Phase 1: Autonomous CANARY_STAGE_EVALUATED Handling & Safety Gates.

Verifies:
1. Valid CANARY_STAGE_EVALUATED event advances stage via coordinator.
2. Missing rollout_id in payload is safely dropped.
3. Unknown/missing rollout in repository is safely dropped.
4. Terminal rollout (COMPLETED, ABORTED) drops stale event.
5. Ineligible rollout state (STAGE_OBSERVING, PAUSED_COLLECTING) drops event.
6. Stage mismatch between event payload and rollout drops stale event.
7. Unhealthy / non-safe decision in event payload or rollout drops advancement.
8. Human supervision requirement gates progression and transitions to AWAITING_SUPERVISION.
9. Unsatisfied dwell time rejects premature advancement.
10. Duplicate CANARY_STAGE_EVALUATED event is handled idempotently without duplicate actuation.
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
from uuid import uuid4
import pytest

from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.state_machine import RolloutStateMachine
from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.domain.canary import (
    CanaryRollout,
    ObservationWindowConfig,
    RolloutStage,
    RolloutState,
    RoutingCapability,
    RoutingVerificationStatus,
    StageDecision,
)


class InMemoryRolloutRepository:
    """In-memory rollout repository for fast unit tests."""
    def __init__(self) -> None:
        self._rollouts: dict[tuple[str, str], CanaryRollout] = {}
        self._transitions: list[Any] = []

    def get_rollout(self, rollout_id: str, tenant_id: str | None = None) -> CanaryRollout | None:
        for (r_id, t_id), r in self._rollouts.items():
            if r_id == rollout_id and (tenant_id is None or t_id == tenant_id):
                return r
        return None

    def save_rollout(self, rollout: CanaryRollout) -> None:
        self._rollouts[(rollout.rollout_id, rollout.tenant_id)] = rollout

    def save_transition(self, transition: Any) -> None:
        self._transitions.append(transition)


def _make_sample_rollout(
    *,
    state: RolloutState = RolloutState.ELIGIBLE_PROGRESSION,
    stage: RolloutStage = RolloutStage.STAGE_1_CANARY_10,
    decision: StageDecision = StageDecision.SAFE_TO_PROGRESS,
    dwell_seconds: int = 12,
    stage_elapsed_seconds: int = 20,
) -> CanaryRollout:
    now = datetime.now(timezone.utc)
    stage_started = now - timedelta(seconds=stage_elapsed_seconds)
    return CanaryRollout(
        rollout_id=f"ro-{uuid4().hex[:8]}",
        tenant_id="tenant-m9-unit",
        workload_name="demo-service",
        canary_workload_name="demo-service-canary",
        namespace="default",
        cluster="minikube",
        environment="test",
        current_stage=stage,
        current_state=state,
        target_image="demo:v2",
        stable_image="demo:v1",
        routing_capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
        routing_status=RoutingVerificationStatus.VERIFIED,
        requested_weight=stage.target_weight,
        verified_weight=stage.target_weight,
        task_id=f"tsk-{uuid4().hex[:8]}",
        observation_config=ObservationWindowConfig(
            environment="test",
            dwell_seconds=dwell_seconds,
            min_samples=10,
            max_observation_seconds=120,
        ),
        stage_started_at=stage_started,
        latest_decision=decision,
        created_at=stage_started,
        updated_at=now,
    )


def test_handle_canary_stage_evaluated_happy_path():
    """Verify worker processes CANARY_STAGE_EVALUATED and calls coordinator.advance_stage."""
    repo = InMemoryRolloutRepository()
    rollout = _make_sample_rollout()
    repo.save_rollout(rollout)

    mock_coordinator = MagicMock()
    mock_coordinator._rollout_repo = repo
    mock_coordinator.advance_stage.return_value = rollout

    worker = ControlLoopWorker(tenant_id="tenant-m9-unit", canary_coordinator=mock_coordinator)

    event = ControlLoopEvent(
        event_id=f"evt-{uuid4().hex[:8]}",
        tenant_id="tenant-m9-unit",
        event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
        aggregate_id=rollout.rollout_id,
        payload={
            "rollout_id": rollout.rollout_id,
            "stage": rollout.current_stage.value,
            "decision": StageDecision.SAFE_TO_PROGRESS.value,
            "operator_id": "operator-test-01",
        },
    )

    worker._handle_canary_stage_evaluated(event)
    mock_coordinator.advance_stage.assert_called_once_with(rollout, operator_id="operator-test-01")


def test_handle_canary_stage_evaluated_missing_rollout_id():
    """Verify event with missing rollout_id is safely dropped without calling advance_stage."""
    mock_coordinator = MagicMock()
    worker = ControlLoopWorker(tenant_id="tenant-m9-unit", canary_coordinator=mock_coordinator)

    event = ControlLoopEvent(
        event_id=f"evt-{uuid4().hex[:8]}",
        tenant_id="tenant-m9-unit",
        event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
        aggregate_id="unknown",
        payload={},
    )

    worker._handle_canary_stage_evaluated(event)
    mock_coordinator.advance_stage.assert_not_called()


def test_handle_canary_stage_evaluated_nonexistent_rollout():
    """Verify non-existent rollout in repository is safely dropped."""
    repo = InMemoryRolloutRepository()
    mock_coordinator = MagicMock()
    mock_coordinator._rollout_repo = repo

    worker = ControlLoopWorker(tenant_id="tenant-m9-unit", canary_coordinator=mock_coordinator)

    event = ControlLoopEvent(
        event_id=f"evt-{uuid4().hex[:8]}",
        tenant_id="tenant-m9-unit",
        event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
        aggregate_id="ro-does-not-exist",
        payload={
            "rollout_id": "ro-does-not-exist",
            "stage": "10%",
            "decision": StageDecision.SAFE_TO_PROGRESS.value,
        },
    )

    worker._handle_canary_stage_evaluated(event)
    mock_coordinator.advance_stage.assert_not_called()


def test_handle_canary_stage_evaluated_terminal_state_drops_event():
    """Verify rollout in terminal COMPLETED or ABORTED drops event."""
    repo = InMemoryRolloutRepository()
    rollout = _make_sample_rollout(state=RolloutState.COMPLETED)
    repo.save_rollout(rollout)

    mock_coordinator = MagicMock()
    mock_coordinator._rollout_repo = repo

    worker = ControlLoopWorker(tenant_id="tenant-m9-unit", canary_coordinator=mock_coordinator)

    event = ControlLoopEvent(
        event_id=f"evt-{uuid4().hex[:8]}",
        tenant_id="tenant-m9-unit",
        event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
        aggregate_id=rollout.rollout_id,
        payload={
            "rollout_id": rollout.rollout_id,
            "stage": rollout.current_stage.value,
            "decision": StageDecision.SAFE_TO_PROGRESS.value,
        },
    )

    worker._handle_canary_stage_evaluated(event)
    mock_coordinator.advance_stage.assert_not_called()


def test_handle_canary_stage_evaluated_ineligible_state_drops_event():
    """Verify rollout not in ELIGIBLE_PROGRESSION drops event."""
    repo = InMemoryRolloutRepository()
    rollout = _make_sample_rollout(state=RolloutState.STAGE_OBSERVING)
    repo.save_rollout(rollout)

    mock_coordinator = MagicMock()
    mock_coordinator._rollout_repo = repo

    worker = ControlLoopWorker(tenant_id="tenant-m9-unit", canary_coordinator=mock_coordinator)

    event = ControlLoopEvent(
        event_id=f"evt-{uuid4().hex[:8]}",
        tenant_id="tenant-m9-unit",
        event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
        aggregate_id=rollout.rollout_id,
        payload={
            "rollout_id": rollout.rollout_id,
            "stage": rollout.current_stage.value,
            "decision": StageDecision.SAFE_TO_PROGRESS.value,
        },
    )

    worker._handle_canary_stage_evaluated(event)
    mock_coordinator.advance_stage.assert_not_called()


def test_handle_canary_stage_evaluated_stage_mismatch_drops_event():
    """Verify event payload stage mismatching current rollout stage drops event."""
    repo = InMemoryRolloutRepository()
    rollout = _make_sample_rollout(stage=RolloutStage.STAGE_2_CANARY_25)
    repo.save_rollout(rollout)

    mock_coordinator = MagicMock()
    mock_coordinator._rollout_repo = repo

    worker = ControlLoopWorker(tenant_id="tenant-m9-unit", canary_coordinator=mock_coordinator)

    # Event is for old stage 10%, but rollout is already at 25%
    event = ControlLoopEvent(
        event_id=f"evt-{uuid4().hex[:8]}",
        tenant_id="tenant-m9-unit",
        event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
        aggregate_id=rollout.rollout_id,
        payload={
            "rollout_id": rollout.rollout_id,
            "stage": "10%",
            "decision": StageDecision.SAFE_TO_PROGRESS.value,
        },
    )

    worker._handle_canary_stage_evaluated(event)
    mock_coordinator.advance_stage.assert_not_called()


def test_handle_canary_stage_evaluated_unhealthy_decision_drops_event():
    """Verify non-safe decision in payload or rollout blocks advancement."""
    repo = InMemoryRolloutRepository()
    rollout = _make_sample_rollout(decision=StageDecision.PAUSE_COLLECT_MORE)
    repo.save_rollout(rollout)

    mock_coordinator = MagicMock()
    mock_coordinator._rollout_repo = repo

    worker = ControlLoopWorker(tenant_id="tenant-m9-unit", canary_coordinator=mock_coordinator)

    event = ControlLoopEvent(
        event_id=f"evt-{uuid4().hex[:8]}",
        tenant_id="tenant-m9-unit",
        event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
        aggregate_id=rollout.rollout_id,
        payload={
            "rollout_id": rollout.rollout_id,
            "stage": rollout.current_stage.value,
            "decision": StageDecision.PAUSE_COLLECT_MORE.value,
        },
    )

    worker._handle_canary_stage_evaluated(event)
    mock_coordinator.advance_stage.assert_not_called()


def test_handle_canary_stage_evaluated_human_supervision_gating():
    """Verify advancement requiring human supervision transitions to AWAITING_SUPERVISION."""
    repo = InMemoryRolloutRepository()
    # At 50%, next stage is 100% full promotion
    rollout = _make_sample_rollout(
        stage=RolloutStage.STAGE_3_CANARY_50,
        dwell_seconds=12,
        stage_elapsed_seconds=20,
    )
    # Set environment to production where policy requires human approval >= 50%
    rollout.environment = "production"
    repo.save_rollout(rollout)

    state_machine = RolloutStateMachine()
    mock_coordinator = MagicMock()
    mock_coordinator._rollout_repo = repo
    mock_coordinator._state_machine = state_machine

    worker = ControlLoopWorker(tenant_id="tenant-m9-unit", canary_coordinator=mock_coordinator)

    event = ControlLoopEvent(
        event_id=f"evt-{uuid4().hex[:8]}",
        tenant_id="tenant-m9-unit",
        event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
        aggregate_id=rollout.rollout_id,
        payload={
            "rollout_id": rollout.rollout_id,
            "stage": rollout.current_stage.value,
            "decision": StageDecision.SAFE_TO_PROGRESS.value,
        },
    )

    worker._handle_canary_stage_evaluated(event)
    # advance_stage should NOT have been called
    mock_coordinator.advance_stage.assert_not_called()
    # State should have transitioned to AWAITING_SUPERVISION
    saved = repo.get_rollout(rollout.rollout_id, tenant_id=rollout.tenant_id)
    assert saved is not None
    assert saved.current_state == RolloutState.AWAITING_SUPERVISION


def test_handle_canary_stage_evaluated_dwell_time_unsatisfied_drops_event():
    """Verify that if elapsed dwell is less than required dwell, advancement is dropped."""
    repo = InMemoryRolloutRepository()
    # Required dwell is 30s, but only 5s have elapsed
    rollout = _make_sample_rollout(
        dwell_seconds=30,
        stage_elapsed_seconds=5,
    )
    repo.save_rollout(rollout)

    mock_coordinator = MagicMock()
    mock_coordinator._rollout_repo = repo

    worker = ControlLoopWorker(tenant_id="tenant-m9-unit", canary_coordinator=mock_coordinator)

    event = ControlLoopEvent(
        event_id=f"evt-{uuid4().hex[:8]}",
        tenant_id="tenant-m9-unit",
        event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
        aggregate_id=rollout.rollout_id,
        payload={
            "rollout_id": rollout.rollout_id,
            "stage": rollout.current_stage.value,
            "decision": StageDecision.SAFE_TO_PROGRESS.value,
        },
    )

    worker._handle_canary_stage_evaluated(event)
    mock_coordinator.advance_stage.assert_not_called()


def test_handle_canary_stage_evaluated_duplicate_event_is_idempotent():
    """Verify duplicate event arriving after rollout has already advanced is safely dropped."""
    repo = InMemoryRolloutRepository()
    rollout = _make_sample_rollout()
    repo.save_rollout(rollout)

    # First advancement transitions rollout to STAGE_OBSERVING of next stage
    def advance_side_effect(r, operator_id=None):
        r.current_state = RolloutState.STAGE_OBSERVING
        r.current_stage = RolloutStage.STAGE_2_CANARY_25
        repo.save_rollout(r)
        return r

    mock_coordinator = MagicMock()
    mock_coordinator._rollout_repo = repo
    mock_coordinator.advance_stage.side_effect = advance_side_effect

    worker = ControlLoopWorker(tenant_id="tenant-m9-unit", canary_coordinator=mock_coordinator)

    event = ControlLoopEvent(
        event_id=f"evt-{uuid4().hex[:8]}",
        tenant_id="tenant-m9-unit",
        event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
        aggregate_id=rollout.rollout_id,
        payload={
            "rollout_id": rollout.rollout_id,
            "stage": "10%",
            "decision": StageDecision.SAFE_TO_PROGRESS.value,
        },
    )

    # First call: succeeds and advances
    worker._handle_canary_stage_evaluated(event)
    assert mock_coordinator.advance_stage.call_count == 1

    # Second duplicate call with same event: rollout is now in STAGE_OBSERVING, so dropped!
    worker._handle_canary_stage_evaluated(event)
    assert mock_coordinator.advance_stage.call_count == 1
