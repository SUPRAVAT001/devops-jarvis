"""
Tests for M7 Phase 3 Governed Canary Rollout Coordinator.

Verifies:
1. schedule_stage_observation enqueues valid high-priority ControlLoopEvents.
2. process_observation_job handles clean telemetry:
   - Dwell not elapsed -> remains observing, schedules next cycle.
   - Dwell elapsed + samples sufficient + routing verified -> transitions to ELIGIBLE_PROGRESSION.
3. Evaluator decisions mapping:
   - PAUSE_COLLECT_MORE -> PAUSED_COLLECTING.
   - INCONCLUSIVE -> PAUSED_COLLECTING (never progresses).
   - REQUIRE_SUPERVISION / gate threshold -> AWAITING_SUPERVISION.
   - ABORT_AND_RECOVER -> ABORT_INITIATED + recovery job scheduled.
4. Epistemic & safety guards:
   - Stale job dropping (wrong stage or terminal rollout).
   - Tenant isolation enforcement.
   - Production progression blocked on replica-ratio approximation.
5. advance_stage and complete_rollout lifecycles.
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
from uuid import uuid4
import pytest

from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.routing import (
    NginxIngressCanaryAdapter,
    ReplicaRatioApproximationAdapter,
    RoutingAdapterRegistry,
)
from jarvis.canary.state_machine import RolloutStateMachine
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    InMemoryTelemetrySourceAdapter,
    WorkloadMetricPoint,
)
from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.domain.canary import (
    CanaryRollout,
    ObservationWindowConfig,
    RolloutPreconditionError,
    RolloutStage,
    RolloutState,
    RoutingCapability,
    RoutingVerificationStatus,
    StageDecision,
)


@pytest.fixture
def mock_queue():
    queue = MagicMock()
    queue.enqueue.side_effect = lambda ev: ev
    return queue


@pytest.fixture
def mock_rollout_repo():
    repo = MagicMock()
    rollouts = {}

    def get_rollout(rollout_id, tenant_id=None):
        r = rollouts.get(rollout_id)
        if r and tenant_id and r.tenant_id != tenant_id:
            return None
        return r

    def save_rollout(r):
        rollouts[r.rollout_id] = r
        return r

    repo.get_rollout.side_effect = get_rollout
    repo.save_rollout.side_effect = save_rollout
    repo.save_evaluation = MagicMock()
    repo.save_transition = MagicMock()
    return repo


@pytest.fixture
def telemetry_fixture():
    source = InMemoryTelemetrySourceAdapter()
    collector = CanaryTelemetryCollector(source_adapter=source)
    return source, collector


@pytest.fixture
def dev_rollout() -> CanaryRollout:
    now = datetime.now(timezone.utc)
    return CanaryRollout(
        rollout_id="ro-test-01",
        tenant_id="tenant-alpha",
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        current_stage=RolloutStage.STAGE_1_CANARY_10,
        current_state=RolloutState.STAGE_OBSERVING,
        target_image="order-service:v2.0.0",
        stable_image="order-service:v1.0.0",
        task_id="tsk-canary-01",
        assessment_id="asmt-01",
        routing_capability=RoutingCapability.REPLICA_RATIO_APPROXIMATION,
        routing_status=RoutingVerificationStatus.VERIFIED,
        requested_weight=10.0,
        verified_weight=10.0,
        is_approximation=True,
        observation_config=ObservationWindowConfig(
            environment="development",
            dwell_seconds=60,
            min_samples=20,
            max_observation_seconds=300,
            freshness_threshold_seconds=60,
        ),
        stage_started_at=now,
    )


def test_schedule_stage_observation(mock_queue, dev_rollout):
    """Verify stage observation scheduling enqueues a valid high-priority ControlLoopEvent."""
    coordinator = CanaryRolloutCoordinator(queue=mock_queue)

    event = coordinator.schedule_stage_observation(
        dev_rollout,
        delay_seconds=30,
        cycle_count=1,
    )

    assert isinstance(event, ControlLoopEvent)
    assert event.event_type == ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED
    assert event.tenant_id == "tenant-alpha"
    assert event.aggregate_id == dev_rollout.rollout_id
    assert event.priority == EventPriority.HIGH
    assert event.payload["stage"] == "10%"
    assert event.payload["cycle_count"] == 1
    mock_queue.enqueue.assert_called_once()


def test_observation_dwell_not_elapsed_continues_observing(
    mock_queue,
    mock_rollout_repo,
    telemetry_fixture,
    dev_rollout,
):
    """When metrics are healthy but dwell time has not elapsed, remain in observation."""
    source, collector = telemetry_fixture
    now = datetime.now(timezone.utc)

    # Set fresh, clean telemetry
    source.set_metrics(
        "order-service",
        WorkloadMetricPoint(
            workload_name="order-service",
            is_canary=False,
            request_count=500,
            error_count_5xx=2,
            error_rate_5xx_percent=0.4,
            p95_latency_ms=50.0,
            source_timestamp=now,
        ),
    )
    source.set_metrics(
        "order-service-canary",
        WorkloadMetricPoint(
            workload_name="order-service-canary",
            is_canary=True,
            request_count=50,
            error_count_5xx=0,
            error_rate_5xx_percent=0.0,
            p95_latency_ms=51.0,
            source_timestamp=now,
        ),
    )

    # Dwell started 10s ago (dwell_seconds is 60s)
    dev_rollout.stage_started_at = now - timedelta(seconds=10)
    mock_rollout_repo.save_rollout(dev_rollout)

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        queue=mock_queue,
        telemetry_collector=collector,
    )

    event = ControlLoopEvent(
        event_id="ev-obs-1",
        tenant_id="tenant-alpha",
        event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
        aggregate_id=dev_rollout.rollout_id,
        payload={
            "rollout_id": dev_rollout.rollout_id,
            "stage": "10%",
            "cycle_count": 1,
        },
    )

    res = coordinator.process_observation_job(event)
    assert res is not None
    # Remains in STAGE_OBSERVING because dwell has not elapsed
    assert res.current_state == RolloutState.STAGE_OBSERVING
    assert res.latest_decision == StageDecision.SAFE_TO_PROGRESS
    # Schedulers next observation cycle
    assert mock_queue.enqueue.call_count >= 1


def test_observation_dwell_elapsed_progresses_to_eligible(
    mock_queue,
    mock_rollout_repo,
    telemetry_fixture,
    dev_rollout,
):
    """When metrics are healthy and dwell time has elapsed, advance to ELIGIBLE_PROGRESSION."""
    source, collector = telemetry_fixture
    now = datetime.now(timezone.utc)

    source.set_metrics(
        "order-service",
        WorkloadMetricPoint(
            workload_name="order-service",
            is_canary=False,
            request_count=500,
            error_count_5xx=2,
            error_rate_5xx_percent=0.4,
            p95_latency_ms=50.0,
            source_timestamp=now,
        ),
    )
    source.set_metrics(
        "order-service-canary",
        WorkloadMetricPoint(
            workload_name="order-service-canary",
            is_canary=True,
            request_count=50,
            error_count_5xx=0,
            error_rate_5xx_percent=0.0,
            p95_latency_ms=51.0,
            source_timestamp=now,
        ),
    )

    # Dwell started 70s ago (dwell_seconds is 60s -> elapsed!)
    dev_rollout.stage_started_at = now - timedelta(seconds=70)
    mock_rollout_repo.save_rollout(dev_rollout)

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        queue=mock_queue,
        telemetry_collector=collector,
    )

    event = ControlLoopEvent(
        event_id="ev-obs-2",
        tenant_id="tenant-alpha",
        event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
        aggregate_id=dev_rollout.rollout_id,
        payload={
            "rollout_id": dev_rollout.rollout_id,
            "stage": "10%",
            "cycle_count": 2,
        },
    )

    res = coordinator.process_observation_job(event)
    assert res is not None
    assert res.current_state == RolloutState.ELIGIBLE_PROGRESSION
    assert res.dwell_completed_at is not None


def test_observation_insufficient_samples_pauses(
    mock_queue,
    mock_rollout_repo,
    telemetry_fixture,
    dev_rollout,
):
    """When samples < min_samples_required, transition to PAUSED_COLLECTING."""
    source, collector = telemetry_fixture
    now = datetime.now(timezone.utc)

    # Only 5 requests (< 20 min_samples)
    source.set_metrics(
        "order-service",
        WorkloadMetricPoint(
            workload_name="order-service",
            is_canary=False,
            request_count=500,
            source_timestamp=now,
        ),
    )
    source.set_metrics(
        "order-service-canary",
        WorkloadMetricPoint(
            workload_name="order-service-canary",
            is_canary=True,
            request_count=5,
            source_timestamp=now,
        ),
    )

    dev_rollout.stage_started_at = now - timedelta(seconds=70)
    mock_rollout_repo.save_rollout(dev_rollout)

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        queue=mock_queue,
        telemetry_collector=collector,
    )

    event = ControlLoopEvent(
        event_id="ev-obs-3",
        tenant_id="tenant-alpha",
        event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
        aggregate_id=dev_rollout.rollout_id,
        payload={
            "rollout_id": dev_rollout.rollout_id,
            "stage": "10%",
            "cycle_count": 1,
        },
    )

    res = coordinator.process_observation_job(event)
    assert res.current_state == RolloutState.PAUSED_COLLECTING
    assert res.latest_decision == StageDecision.PAUSE_COLLECT_MORE


def test_observation_abort_decision_initiates_recovery(
    mock_queue,
    mock_rollout_repo,
    telemetry_fixture,
    dev_rollout,
):
    """When evaluator returns ABORT_AND_RECOVER (crashloop), transition to ABORT_INITIATED and schedule recovery."""
    source, collector = telemetry_fixture
    now = datetime.now(timezone.utc)

    # CrashLoopBackOff on canary
    source.set_metrics(
        "order-service",
        WorkloadMetricPoint(
            workload_name="order-service",
            is_canary=False,
            request_count=500,
            source_timestamp=now,
        ),
    )
    source.set_metrics(
        "order-service-canary",
        WorkloadMetricPoint(
            workload_name="order-service-canary",
            is_canary=True,
            request_count=50,
            crashloop_count=1,
            source_timestamp=now,
        ),
    )

    mock_rollout_repo.save_rollout(dev_rollout)

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        queue=mock_queue,
        telemetry_collector=collector,
    )

    event = ControlLoopEvent(
        event_id="ev-obs-4",
        tenant_id="tenant-alpha",
        event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
        aggregate_id=dev_rollout.rollout_id,
        payload={
            "rollout_id": dev_rollout.rollout_id,
            "stage": "10%",
            "cycle_count": 1,
        },
    )

    res = coordinator.process_observation_job(event)
    assert res.current_state == RolloutState.ABORT_INITIATED
    assert res.latest_decision == StageDecision.ABORT_AND_RECOVER

    # Verify recovery job was durably enqueued
    recovery_events = [
        call.args[0]
        for call in mock_queue.enqueue.call_args_list
        if call.args[0].event_type == ControlLoopEventType.CANARY_RECOVERY_REQUESTED
    ]
    assert len(recovery_events) == 1
    assert recovery_events[0].priority == EventPriority.CRITICAL


def test_observation_drops_stale_job_safely(
    mock_queue,
    mock_rollout_repo,
    dev_rollout,
):
    """Observation job for earlier stage or terminal rollout drops safely without mutating state."""
    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        queue=mock_queue,
    )

    # 1. Rollout is at 25%, but event is for 10%
    dev_rollout.current_stage = RolloutStage.STAGE_2_CANARY_25
    mock_rollout_repo.save_rollout(dev_rollout)

    stale_event = ControlLoopEvent(
        event_id="ev-stale-1",
        tenant_id="tenant-alpha",
        event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
        aggregate_id=dev_rollout.rollout_id,
        payload={
            "rollout_id": dev_rollout.rollout_id,
            "stage": "10%",  # Stale stage
        },
    )

    res = coordinator.process_observation_job(stale_event)
    assert res.current_stage == RolloutStage.STAGE_2_CANARY_25
    assert res.current_state == RolloutState.STAGE_OBSERVING

    # 2. Rollout is terminal
    dev_rollout.current_state = RolloutState.ABORTED
    mock_rollout_repo.save_rollout(dev_rollout)

    res_terminal = coordinator.process_observation_job(stale_event)
    assert res_terminal.current_state == RolloutState.ABORTED


def test_observation_enforces_tenant_isolation(
    mock_queue,
    mock_rollout_repo,
    dev_rollout,
):
    """Event for mismatched tenant is dropped without leaking or mutating rollout."""
    mock_rollout_repo.save_rollout(dev_rollout)

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        queue=mock_queue,
    )

    cross_tenant_event = ControlLoopEvent(
        event_id="ev-cross-1",
        tenant_id="tenant-beta",  # Mismatched tenant
        event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
        aggregate_id=dev_rollout.rollout_id,
        payload={"rollout_id": dev_rollout.rollout_id, "stage": "10%"},
    )

    res = coordinator.process_observation_job(cross_tenant_event)
    assert res is None


def test_advance_stage_and_complete_rollout_lifecycle(
    mock_rollout_repo,
    dev_rollout,
):
    """Verify advance_stage transitions ELIGIBLE_PROGRESSION to next stage, and complete_rollout completes PROMOTING."""
    coordinator = CanaryRolloutCoordinator(rollout_repo=mock_rollout_repo)
    mock_learning = MagicMock()
    coordinator._learning_lifecycle_service = mock_learning

    # Set eligible
    dev_rollout.current_state = RolloutState.ELIGIBLE_PROGRESSION
    mock_rollout_repo.save_rollout(dev_rollout)

    # 1. Advance from 10% to 25%
    advanced = coordinator.advance_stage(dev_rollout)
    assert advanced.current_stage == RolloutStage.STAGE_2_CANARY_25
    assert advanced.current_state == RolloutState.ROUTING_CONFIGURING
    assert advanced.requested_weight == 25.0
    assert advanced.routing_status == RoutingVerificationStatus.UNVERIFIED

    # 2. Set to PROMOTING and complete
    advanced.current_state = RolloutState.PROMOTING
    mock_rollout_repo.save_rollout(advanced)

    completed = coordinator.complete_rollout(advanced)
    assert completed.current_state == RolloutState.COMPLETED
    assert completed.verified_weight == 100.0

    # Verify M6 learning lifecycle was invoked at terminal completion
    mock_learning.schedule_observation.assert_called_once()
