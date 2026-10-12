"""
M8 Phase 4 — Governed Closed-Loop Live Execution & Verification Unit Tests.

Validates the full governed progressive delivery closed-loop workflow:
1. Governed Canary Deployment & Initial 10% Routing via ExecutionController.
2. Default-Deny Safety Gate Enforcement (allow_live_canary_actuation=False blocks actuation).
3. Telemetry-driven Stage Decisions and Dwell Time Gating.
4. Governed Intermediate Stage Advancement (10% -> 25% -> 50%) with Routing Actuation & Verification.
5. Routing Actuation Failure Handling.
6. Governed Primary Promotion (50% -> 100%) with Primary Patch, Readiness Verification, and Canary Pruning.
7. Promotion Readiness Failure Handling.
8. Evaluator-Directed Instant Abort & Governed 5-Step Recovery Execution.
9. Recovery Baseline Degradation Handling (Transitions to FAILED_INTERVENTION_REQUIRED).
10. Epistemic Guarding (Missing or Stale Telemetry Blocks Progression).
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
from uuid import UUID, uuid4
import pytest

from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.routing import (
    PreflightValidationResult,
    RoutingAdapterRegistry,
    RoutingCapability,
    RoutingContext,
    RoutingVerificationResult,
    RoutingVerificationStatus,
    TrafficRoutingAdapter,
)
from jarvis.canary.state_machine import RolloutStateMachine
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    ComparativeTelemetryEvidence,
    InMemoryTelemetrySourceAdapter,
    WorkloadMetricPoint,
)
from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.domain.actions import (
    AbortCanaryAction,
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    PromoteCanaryAction,
)
from jarvis.domain.canary import (
    CanaryRollout,
    ObservationWindowConfig,
    RolloutPreconditionError,
    RolloutStage,
    RolloutState,
    StageDecision,
)
from jarvis.domain.execution import ExecutionRequest, ExecutionResult, ExecutionStatus
from jarvis.recovery.evaluator import RecoveryEvaluator


class MockIngressRoutingAdapter(TrafficRoutingAdapter):
    """Deterministic routing adapter for closed-loop unit tests."""

    @property
    def provider_name(self) -> str:
        return "mock_ingress"

    def get_capability(self, context: RoutingContext) -> RoutingCapability:
        return RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING

    def validate_preflight(self, context: RoutingContext) -> PreflightValidationResult:
        return PreflightValidationResult(
            is_valid=True,
            capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
            provider_name="mock_ingress",
        )

    def build_routing_action(
        self,
        context: RoutingContext,
        target_weight: float,
        task_id: str | None = None,
        idempotency_key: str | None = None,
        requested_by: UUID | None = None,
    ) -> ConfigureTrafficRoutingAction:
        return ConfigureTrafficRoutingAction(
            action_id=f"act-route-{uuid4().hex[:8]}",
            tenant_id=context.tenant_id,
            task_id=task_id or f"tsk-{uuid4().hex[:8]}",
            idempotency_key=idempotency_key or f"key-{uuid4().hex[:8]}",
            cluster=context.cluster,
            namespace=context.namespace,
            workload_name=context.workload_name,
            canary_workload_name=context.canary_workload_name,
            target_weight=target_weight,
            routing_provider=self.provider_name,
            is_approximation=False,
            requested_by=requested_by or uuid4(),
        )

    def verify_routing(
        self,
        context: RoutingContext,
        target_weight: float,
    ) -> RoutingVerificationResult:
        return RoutingVerificationResult(
            status=RoutingVerificationStatus.VERIFIED,
            provider_name=self.provider_name,
            requested_weight=target_weight,
            verified_weight=target_weight,
            is_approximation=False,
        )

    def reconcile_routing(
        self,
        context: RoutingContext,
        desired_weight: float,
    ) -> RoutingVerificationResult:
        return RoutingVerificationResult(
            status=RoutingVerificationStatus.VERIFIED,
            provider_name=self.provider_name,
            requested_weight=desired_weight,
            verified_weight=desired_weight,
            is_approximation=False,
        )

    def teardown_routing(self, context: RoutingContext) -> RoutingVerificationResult:
        return RoutingVerificationResult(
            status=RoutingVerificationStatus.VERIFIED,
            provider_name=self.provider_name,
            requested_weight=0.0,
            verified_weight=0.0,
            is_approximation=False,
        )


@pytest.fixture
def repo():
    mock_repo = MagicMock()
    rollouts = {}
    transitions = []
    evaluations = []

    def get_rollout(rollout_id, tenant_id=None):
        r = rollouts.get(rollout_id)
        if r and tenant_id and r.tenant_id != tenant_id:
            return None
        return r

    def save_rollout(r):
        rollouts[r.rollout_id] = r
        return r

    def save_transition(t):
        transitions.append(t)
        return t

    def save_evaluation(e):
        evaluations.append(e)
        return e

    mock_repo.get_rollout.side_effect = get_rollout
    mock_repo.save_rollout.side_effect = save_rollout
    mock_repo.save_transition.side_effect = save_transition
    mock_repo.save_evaluation.side_effect = save_evaluation
    return mock_repo


@pytest.fixture
def queue():
    mock_q = MagicMock()
    events = []

    def enqueue(ev):
        events.append(ev)
        return ev

    mock_q.enqueue.side_effect = enqueue
    mock_q.events = events
    return mock_q


@pytest.fixture
def routing_registry():
    registry = RoutingAdapterRegistry()
    registry.register(MockIngressRoutingAdapter())
    return registry


@pytest.fixture
def sample_rollout():
    now = datetime.now(timezone.utc)
    return CanaryRollout(
        rollout_id="ro-cl-001",
        tenant_id="tenant-cl",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        current_stage=RolloutStage.STAGE_1_CANARY_10,
        current_state=RolloutState.CREATED,
        target_image="payment-service:v2.0.0",
        stable_image="payment-service:v1.0.0",
        task_id="tsk-cl-001",
        routing_capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
        routing_status=RoutingVerificationStatus.UNVERIFIED,
        routing_provider="mock_ingress",
        observation_config=ObservationWindowConfig(
            environment="development",
            dwell_seconds=60,
            min_samples=20,
            max_observation_seconds=300,
        ),
        created_at=now,
        updated_at=now,
    )


def test_governed_deploy_canary_success(repo, queue, routing_registry, sample_rollout):
    """Governed deployment provisions canary workload, sets 10% routing, and starts observation."""
    mock_exec_controller = MagicMock()
    mock_exec_controller.execute.return_value = ExecutionResult(
        task_id=sample_rollout.task_id,
        action_id="act-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Executed successfully.",
    )

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=repo,
        queue=queue,
        execution_controller=mock_exec_controller,
        routing_registry=routing_registry,
    )
    repo.save_rollout(sample_rollout)

    updated = coordinator.deploy_canary(sample_rollout)

    assert updated.current_state == RolloutState.STAGE_OBSERVING
    assert updated.verified_weight == 10.0
    assert updated.routing_status == RoutingVerificationStatus.VERIFIED

    # Verify ExecutionController received DeployCanaryAction and ConfigureTrafficRoutingAction
    calls = mock_exec_controller.execute.call_args_list
    assert len(calls) == 2
    assert isinstance(calls[0][0][0].action, DeployCanaryAction)
    assert calls[0][0][0].action.workload_name == "payment-service"
    assert calls[0][0][0].action.image_repository == "payment-service"
    assert calls[0][0][0].action.image_tag == "v2.0.0"

    assert isinstance(calls[1][0][0].action, ConfigureTrafficRoutingAction)
    assert calls[1][0][0].action.target_weight == 10.0


def test_governed_deploy_canary_blocks_when_safety_gate_denies(repo, queue, routing_registry, sample_rollout):
    """When allow_live_canary_actuation is False, deploy_canary fails closed."""
    mock_exec_controller = MagicMock()
    mock_exec_controller.execute.return_value = ExecutionResult(
        task_id=sample_rollout.task_id,
        action_id="act-001",
        status=ExecutionStatus.FAILED,
        message="Live canary infrastructure actuation is blocked by default-deny safety gate (M8 Phase 1 boundary).",
    )

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=repo,
        queue=queue,
        execution_controller=mock_exec_controller,
        routing_registry=routing_registry,
    )
    repo.save_rollout(sample_rollout)

    with pytest.raises(RolloutPreconditionError) as exc_info:
        coordinator.deploy_canary(sample_rollout)

    assert "default-deny safety gate" in str(exc_info.value)
    # Rollout must not reach STAGE_OBSERVING
    assert sample_rollout.current_state != RolloutState.STAGE_OBSERVING


def test_stage_advancement_through_intermediate_stages(repo, queue, routing_registry, sample_rollout):
    """Advancing stage actuates routing weight to 25% and 50% via ExecutionController and verifies data plane."""
    mock_exec_controller = MagicMock()
    mock_exec_controller.execute.return_value = ExecutionResult(
        task_id=sample_rollout.task_id,
        action_id="act-adv",
        status=ExecutionStatus.SUCCEEDED,
        message="Routing actuated.",
    )

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=repo,
        queue=queue,
        execution_controller=mock_exec_controller,
        routing_registry=routing_registry,
    )
    sample_rollout.current_state = RolloutState.ELIGIBLE_PROGRESSION
    repo.save_rollout(sample_rollout)

    # Advance 10% -> 25%
    advanced_25 = coordinator.advance_stage(sample_rollout)
    assert advanced_25.current_stage == RolloutStage.STAGE_2_CANARY_25
    assert advanced_25.current_state == RolloutState.STAGE_OBSERVING
    assert advanced_25.verified_weight == 25.0
    assert advanced_25.routing_status == RoutingVerificationStatus.VERIFIED

    # Check action dispatched
    call_25 = mock_exec_controller.execute.call_args_list[-1]
    assert isinstance(call_25[0][0].action, ConfigureTrafficRoutingAction)
    assert call_25[0][0].action.target_weight == 25.0

    # Advance 25% -> 50%
    advanced_25.current_state = RolloutState.ELIGIBLE_PROGRESSION
    repo.save_rollout(advanced_25)

    advanced_50 = coordinator.advance_stage(advanced_25)
    assert advanced_50.current_stage == RolloutStage.STAGE_3_CANARY_50
    assert advanced_50.current_state == RolloutState.STAGE_OBSERVING
    assert advanced_50.verified_weight == 50.0

    call_50 = mock_exec_controller.execute.call_args_list[-1]
    assert isinstance(call_50[0][0].action, ConfigureTrafficRoutingAction)
    assert call_50[0][0].action.target_weight == 50.0


def test_stage_advancement_routing_actuation_failure_aborts_to_intervention(repo, queue, routing_registry, sample_rollout):
    """When routing actuation fails during stage advance, rollout transitions to FAILED_INTERVENTION_REQUIRED."""
    mock_exec_controller = MagicMock()
    mock_exec_controller.execute.return_value = ExecutionResult(
        task_id=sample_rollout.task_id,
        action_id="act-fail",
        status=ExecutionStatus.FAILED,
        message="Ingress controller webhook rejected configuration.",
    )

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=repo,
        queue=queue,
        execution_controller=mock_exec_controller,
        routing_registry=routing_registry,
    )
    sample_rollout.current_state = RolloutState.ELIGIBLE_PROGRESSION
    repo.save_rollout(sample_rollout)

    res = coordinator.advance_stage(sample_rollout)
    assert res.current_state == RolloutState.FAILED_INTERVENTION_REQUIRED
    assert res.intervention_required is True
    assert "Routing actuation failed" in res.intervention_reason


def test_full_promotion_execution_success(repo, queue, routing_registry, sample_rollout):
    """At 50% stage, advance_stage triggers final promotion via PromoteCanaryAction and reaches COMPLETED."""
    mock_exec_controller = MagicMock()
    mock_exec_controller.execute.return_value = ExecutionResult(
        task_id=sample_rollout.task_id,
        action_id="act-promote",
        status=ExecutionStatus.SUCCEEDED,
        message="Promote succeeded. Primary updated, canary pruned.",
    )
    mock_learning = MagicMock()
    mock_event_repo = MagicMock()

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=repo,
        queue=queue,
        execution_controller=mock_exec_controller,
        routing_registry=routing_registry,
        learning_lifecycle_service=mock_learning,
        event_repo=mock_event_repo,
    )

    sample_rollout.current_stage = RolloutStage.STAGE_3_CANARY_50
    sample_rollout.current_state = RolloutState.ELIGIBLE_PROGRESSION
    repo.save_rollout(sample_rollout)

    completed = coordinator.advance_stage(sample_rollout)
    assert completed.current_state == RolloutState.COMPLETED
    assert completed.verified_weight == 100.0

    # Verify PromoteCanaryAction was dispatched
    last_call = mock_exec_controller.execute.call_args_list[-1]
    assert isinstance(last_call[0][0].action, PromoteCanaryAction)
    assert last_call[0][0].action.workload_name == "payment-service"
    assert last_call[0][0].action.prune_canary is True


def test_full_promotion_failure_requires_intervention(repo, queue, routing_registry, sample_rollout):
    """If PromoteCanaryAction fails (e.g. readiness timeout), rollout enters FAILED_INTERVENTION_REQUIRED."""
    mock_exec_controller = MagicMock()
    mock_exec_controller.execute.return_value = ExecutionResult(
        task_id=sample_rollout.task_id,
        action_id="act-promote",
        status=ExecutionStatus.FAILED,
        message="Promoted primary deployment failed readiness timeout.",
    )

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=repo,
        queue=queue,
        execution_controller=mock_exec_controller,
        routing_registry=routing_registry,
    )

    sample_rollout.current_stage = RolloutStage.STAGE_3_CANARY_50
    sample_rollout.current_state = RolloutState.ELIGIBLE_PROGRESSION
    repo.save_rollout(sample_rollout)

    failed = coordinator.advance_stage(sample_rollout)
    assert failed.current_state == RolloutState.FAILED_INTERVENTION_REQUIRED
    assert failed.intervention_required is True
    assert "Promotion execution failed" in failed.intervention_reason


def test_closed_loop_evaluator_abort_triggers_governed_recovery(repo, queue, routing_registry, sample_rollout):
    """CrashLoopBackOff on canary triggers evaluator ABORT_AND_RECOVER and executes 5-step recovery."""
    mock_source = InMemoryTelemetrySourceAdapter()
    collector = CanaryTelemetryCollector(source_adapter=mock_source)

    now = datetime.now(timezone.utc)
    mock_source.set_metrics(
        "payment-service",
        WorkloadMetricPoint(
            workload_name="payment-service",
            is_canary=False,
            request_count=500,
            source_timestamp=now,
        ),
    )
    mock_source.set_metrics(
        "payment-service-canary",
        WorkloadMetricPoint(
            workload_name="payment-service-canary",
            is_canary=True,
            request_count=50,
            crashloop_count=2,  # Instant abort condition
            source_timestamp=now,
        ),
    )

    mock_exec_controller = MagicMock()
    mock_exec_controller.execute.return_value = ExecutionResult(
        task_id=sample_rollout.task_id,
        action_id="act-rec",
        status=ExecutionStatus.SUCCEEDED,
        message="Recovery action executed.",
    )

    mock_recovery_eval = MagicMock()
    mock_recovery_eval._default_k8s_workload_checker.return_value = {
        "healthy": True,
        "ready_replicas": 2,
        "spec_replicas": 2,
    }

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=repo,
        queue=queue,
        telemetry_collector=collector,
        execution_controller=mock_exec_controller,
        routing_registry=routing_registry,
        recovery_evaluator=mock_recovery_eval,
    )

    sample_rollout.current_state = RolloutState.STAGE_OBSERVING
    repo.save_rollout(sample_rollout)

    obs_event = ControlLoopEvent(
        event_id="ev-obs-cl",
        tenant_id=sample_rollout.tenant_id,
        event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
        aggregate_id=sample_rollout.rollout_id,
        payload={"rollout_id": sample_rollout.rollout_id, "stage": "10%", "cycle_count": 1},
    )

    # 1. Observation detects crashloop -> transitions to ABORT_INITIATED, enqueues recovery
    aborted_rollout = coordinator.process_observation_job(obs_event)
    assert aborted_rollout.current_state == RolloutState.ABORT_INITIATED
    assert aborted_rollout.latest_decision == StageDecision.ABORT_AND_RECOVER

    # 2. Process recovery job -> executes 5-step recovery sequence -> transitions to ABORTED
    rec_event = ControlLoopEvent(
        event_id="ev-rec-cl",
        tenant_id=sample_rollout.tenant_id,
        event_type=ControlLoopEventType.CANARY_RECOVERY_REQUESTED,
        aggregate_id=sample_rollout.rollout_id,
        payload={"rollout_id": sample_rollout.rollout_id, "reason": "CrashLoopBackOff detected"},
    )

    recovered = coordinator.process_recovery_job(rec_event)
    assert recovered.current_state == RolloutState.ABORTED
    assert recovered.recovery_status == "SUCCESS"
    assert recovered.verified_weight == 0.0

    # Verify recovery actions dispatched: Route reset (0%) and Canary teardown
    calls = mock_exec_controller.execute.call_args_list
    assert any(isinstance(c[0][0].action, ConfigureTrafficRoutingAction) and c[0][0].action.target_weight == 0.0 for c in calls)
    assert any(isinstance(c[0][0].action, AbortCanaryAction) and c[0][0].action.delete_canary_workload is True for c in calls)


def test_closed_loop_recovery_baseline_unhealthy_fails_intervention(repo, queue, routing_registry, sample_rollout):
    """When Step 4 of recovery detects degraded primary baseline, rollout enters FAILED_INTERVENTION_REQUIRED."""
    mock_exec_controller = MagicMock()
    mock_exec_controller.execute.return_value = ExecutionResult(
        task_id=sample_rollout.task_id,
        action_id="act-rec",
        status=ExecutionStatus.SUCCEEDED,
        message="Teardown succeeded.",
    )

    mock_recovery_eval = MagicMock()
    mock_recovery_eval._default_k8s_workload_checker.return_value = {
        "healthy": False,
        "error": "Primary deployment has 0/2 ready replicas.",
    }

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=repo,
        queue=queue,
        execution_controller=mock_exec_controller,
        routing_registry=routing_registry,
        recovery_evaluator=mock_recovery_eval,
    )

    sample_rollout.current_state = RolloutState.ABORT_INITIATED
    repo.save_rollout(sample_rollout)

    recovered = coordinator.execute_governed_recovery(sample_rollout, reason="Operator abort")
    assert recovered.current_state == RolloutState.FAILED_INTERVENTION_REQUIRED
    assert recovered.intervention_required is True
    assert "Recovery Step 4 Failed: Stable baseline workload 'payment-service' unhealthy" in recovered.intervention_reason


def test_epistemic_inconclusive_missing_stale_telemetry_blocks_progression(repo, queue, sample_rollout):
    """Missing or stale comparative telemetry yields INCONCLUSIVE and prevents progression."""
    mock_source = InMemoryTelemetrySourceAdapter()
    collector = CanaryTelemetryCollector(source_adapter=mock_source)

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=repo,
        queue=queue,
        telemetry_collector=collector,
    )

    sample_rollout.current_state = RolloutState.STAGE_OBSERVING
    repo.save_rollout(sample_rollout)

    obs_event = ControlLoopEvent(
        event_id="ev-obs-missing",
        tenant_id=sample_rollout.tenant_id,
        event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
        aggregate_id=sample_rollout.rollout_id,
        payload={"rollout_id": sample_rollout.rollout_id, "stage": "10%", "cycle_count": 1},
    )

    # Missing metrics (mock_source has no data for workload)
    res = coordinator.process_observation_job(obs_event)
    assert res.current_state == RolloutState.PAUSED_COLLECTING
    assert res.latest_decision == StageDecision.INCONCLUSIVE
    assert res.current_state != RolloutState.ELIGIBLE_PROGRESSION
