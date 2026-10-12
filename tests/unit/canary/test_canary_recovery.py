"""
Tests for M7 Phase 3 Governed Abort & Recovery Orchestration.

Verifies:
1. Complete 5-step governed recovery happy path:
   - Step 1: ExecutionController executes route reset to 0%.
   - Step 2: TrafficRoutingAdapter verifies data-plane teardown.
   - Step 3: ExecutionController executes canary workload teardown.
   - Step 4: RecoveryEvaluator verifies stable baseline health.
   - Step 5: State machine transitions to ABORTED; M6 post-change verification and M4.2 events invoked.
2. Step failure handling (all failure modes enter FAILED_INTERVENTION_REQUIRED):
   - Step 1 failure: Route reset execution failure.
   - Step 2 failure: Route teardown unverifiable on data plane.
   - Step 3 failure: Canary workload teardown failure.
   - Step 4 failure: Stable baseline unhealthy after recovery.
3. Restart-safety & re-entrancy from RECOVERING state.
4. Duplicate recovery job idempotency.
"""

from datetime import datetime, timezone
from unittest.mock import MagicMock
from uuid import uuid4
import pytest

from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.routing import (
    NginxIngressCanaryAdapter,
    RoutingAdapterRegistry,
    RoutingVerificationResult,
)
from jarvis.domain.actions import ActionType, ConfigureTrafficRoutingAction
from jarvis.domain.canary import (
    CanaryRollout,
    ObservationWindowConfig,
    RolloutStage,
    RolloutState,
    RoutingCapability,
    RoutingVerificationStatus,
)
from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.recovery.evaluator import RecoveryEvaluator


@pytest.fixture
def aborting_rollout() -> CanaryRollout:
    return CanaryRollout(
        rollout_id="ro-rec-01",
        tenant_id="tenant-alpha",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        current_stage=RolloutStage.STAGE_1_CANARY_10,
        current_state=RolloutState.ABORT_INITIATED,
        target_image="payment-service:v2.0.0",
        stable_image="payment-service:v1.0.0",
        task_id="tsk-rec-01",
        assessment_id="asmt-rec-01",
        routing_capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
        routing_status=RoutingVerificationStatus.VERIFIED,
        requested_weight=10.0,
        verified_weight=10.0,
        observation_config=ObservationWindowConfig(
            environment="development",
            dwell_seconds=60,
            min_samples=10,
            max_observation_seconds=300,
        ),
    )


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
    repo.save_transition = MagicMock()
    return repo


def _create_mock_routing_adapter():
    adapter = MagicMock()
    adapter.provider_name = "MockAdapter"
    adapter.build_routing_action.side_effect = (
        lambda ctx, target_weight, task_id, idempotency_key, requested_by: ConfigureTrafficRoutingAction(
            action_id=f"act-route-{uuid4().hex[:8]}",
            tenant_id=ctx.tenant_id,
            task_id=task_id,
            idempotency_key=idempotency_key,
            cluster=ctx.cluster,
            namespace=ctx.namespace,
            workload_name=ctx.workload_name,
            canary_workload_name=ctx.canary_workload_name,
            target_weight=target_weight,
            routing_provider="MockAdapter",
            is_approximation=False,
            requested_by=requested_by,
        )
    )
    adapter.teardown_routing.return_value = RoutingVerificationResult(
        status=RoutingVerificationStatus.VERIFIED,
        requested_weight=0.0,
        verified_weight=0.0,
        provider_name="MockAdapter",
    )
    return adapter


def test_governed_recovery_happy_path(aborting_rollout, mock_rollout_repo):
    """Verify complete 5-step recovery sequence successfully transitions to ABORTED."""
    mock_rollout_repo.save_rollout(aborting_rollout)

    # Mock ExecutionController
    exec_controller = MagicMock()
    exec_controller.execute.return_value = ExecutionResult(
        task_id="tsk-rec-01",
        action_id="act-rec-01",
        status=ExecutionStatus.SUCCEEDED,
        message="Action executed successfully.",
    )

    # Mock routing adapter
    routing_adapter = _create_mock_routing_adapter()
    registry = MagicMock()
    registry.resolve_for_context.return_value = routing_adapter

    # Mock RecoveryEvaluator (baseline healthy)
    recovery_evaluator = MagicMock()
    recovery_evaluator._default_k8s_workload_checker.return_value = {
        "exists": True,
        "healthy": True,
        "ready_replicas": 3,
        "spec_replicas": 3,
    }

    mock_learning = MagicMock()
    mock_event_repo = MagicMock()

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        execution_controller=exec_controller,
        routing_registry=registry,
        recovery_evaluator=recovery_evaluator,
        learning_lifecycle_service=mock_learning,
        event_repo=mock_event_repo,
    )

    res = coordinator.execute_governed_recovery(
        aborting_rollout,
        reason="Performance abort triggered by evaluator.",
    )

    assert res.current_state == RolloutState.ABORTED
    assert res.recovery_status == "SUCCESS"
    assert not res.intervention_required
    assert res.verified_weight == 0.0

    # Verify both execution calls occurred (route reset + canary teardown)
    assert exec_controller.execute.call_count == 2
    # Verify baseline health was verified
    recovery_evaluator._default_k8s_workload_checker.assert_called_once_with(
        "payment-service",
        "development",
    )
    # Verify M6 and M4.2 were invoked at terminal boundary
    mock_learning.schedule_observation.assert_called_once()
    mock_event_repo.save.assert_called_once()


def test_recovery_step1_route_execution_failure(aborting_rollout, mock_rollout_repo):
    """When Step 1 (route reset execution) fails, transition to FAILED_INTERVENTION_REQUIRED."""
    mock_rollout_repo.save_rollout(aborting_rollout)

    exec_controller = MagicMock()
    exec_controller.execute.return_value = ExecutionResult(
        task_id="tsk-rec-01",
        action_id="act-rec-01",
        status=ExecutionStatus.FAILED,
        message="Kubernetes API error resetting ingress.",
    )

    routing_adapter = _create_mock_routing_adapter()
    registry = MagicMock()
    registry.resolve_for_context.return_value = routing_adapter

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        execution_controller=exec_controller,
        routing_registry=registry,
    )

    res = coordinator.execute_governed_recovery(aborting_rollout, reason="Evaluator abort.")
    assert res.current_state == RolloutState.FAILED_INTERVENTION_REQUIRED
    assert res.intervention_required is True
    assert "Recovery Step 1 Failed" in (res.intervention_reason or "")


def test_recovery_step2_route_verification_failure(aborting_rollout, mock_rollout_repo):
    """When Step 2 (route teardown verification) fails, transition to FAILED_INTERVENTION_REQUIRED."""
    mock_rollout_repo.save_rollout(aborting_rollout)

    exec_controller = MagicMock()
    exec_controller.execute.return_value = ExecutionResult(
        task_id="tsk-rec-01",
        action_id="act-rec-01",
        status=ExecutionStatus.SUCCEEDED,
        message="OK",
    )

    routing_adapter = _create_mock_routing_adapter()
    routing_adapter.teardown_routing.return_value = RoutingVerificationResult(
        status=RoutingVerificationStatus.FAILED,
        requested_weight=0.0,
        verified_weight=None,
        provider_name="MockAdapter",
        verification_error="Data-plane canary annotation still present on ingress.",
    )
    registry = MagicMock()
    registry.resolve_for_context.return_value = routing_adapter

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        execution_controller=exec_controller,
        routing_registry=registry,
    )

    res = coordinator.execute_governed_recovery(aborting_rollout, reason="Evaluator abort.")
    assert res.current_state == RolloutState.FAILED_INTERVENTION_REQUIRED
    assert res.intervention_required is True
    assert "Recovery Step 2 Failed" in (res.intervention_reason or "")


def test_recovery_step3_canary_teardown_failure(aborting_rollout, mock_rollout_repo):
    """When Step 3 (canary workload teardown execution) fails, transition to FAILED_INTERVENTION_REQUIRED."""
    mock_rollout_repo.save_rollout(aborting_rollout)

    exec_controller = MagicMock()
    # Step 1 succeeds, Step 3 fails
    exec_controller.execute.side_effect = [
        ExecutionResult(task_id="t1", action_id="a1", status=ExecutionStatus.SUCCEEDED, message="OK"),
        ExecutionResult(task_id="t1", action_id="a2", status=ExecutionStatus.FAILED, message="Failed to delete pod."),
    ]

    routing_adapter = _create_mock_routing_adapter()
    registry = MagicMock()
    registry.resolve_for_context.return_value = routing_adapter

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        execution_controller=exec_controller,
        routing_registry=registry,
    )

    res = coordinator.execute_governed_recovery(aborting_rollout, reason="Evaluator abort.")
    assert res.current_state == RolloutState.FAILED_INTERVENTION_REQUIRED
    assert res.intervention_required is True
    assert "Recovery Step 3 Failed" in (res.intervention_reason or "")


def test_recovery_step4_baseline_unhealthy_failure(aborting_rollout, mock_rollout_repo):
    """When Step 4 (RecoveryEvaluator baseline check) finds baseline unhealthy, transition to FAILED_INTERVENTION_REQUIRED."""
    mock_rollout_repo.save_rollout(aborting_rollout)

    exec_controller = MagicMock()
    exec_controller.execute.return_value = ExecutionResult(
        task_id="t1", action_id="a1", status=ExecutionStatus.SUCCEEDED, message="OK"
    )

    routing_adapter = _create_mock_routing_adapter()
    registry = MagicMock()
    registry.resolve_for_context.return_value = routing_adapter

    recovery_evaluator = MagicMock()
    # Baseline is unhealthy!
    recovery_evaluator._default_k8s_workload_checker.return_value = {
        "exists": True,
        "healthy": False,
        "error": "Payment-service baseline pods CrashLoopBackOff.",
    }

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        execution_controller=exec_controller,
        routing_registry=registry,
        recovery_evaluator=recovery_evaluator,
    )

    res = coordinator.execute_governed_recovery(aborting_rollout, reason="Evaluator abort.")
    assert res.current_state == RolloutState.FAILED_INTERVENTION_REQUIRED
    assert res.intervention_required is True
    assert "Recovery Step 4 Failed" in (res.intervention_reason or "")


def test_recovery_restart_safety_from_recovering_state(aborting_rollout, mock_rollout_repo):
    """When a worker restarts while rollout is in RECOVERING, recovery resumes cleanly to completion."""
    # Worker had already transitioned to RECOVERING before crash
    aborting_rollout.current_state = RolloutState.RECOVERING
    mock_rollout_repo.save_rollout(aborting_rollout)

    exec_controller = MagicMock()
    exec_controller.execute.return_value = ExecutionResult(
        task_id="t1", action_id="a1", status=ExecutionStatus.SUCCEEDED, message="OK"
    )
    routing_adapter = _create_mock_routing_adapter()
    registry = MagicMock()
    registry.resolve_for_context.return_value = routing_adapter

    recovery_evaluator = MagicMock()
    recovery_evaluator._default_k8s_workload_checker.return_value = {"exists": True, "healthy": True}

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=mock_rollout_repo,
        execution_controller=exec_controller,
        routing_registry=registry,
        recovery_evaluator=recovery_evaluator,
    )

    res = coordinator.execute_governed_recovery(aborting_rollout, reason="Resuming after restart.")
    assert res.current_state == RolloutState.ABORTED
    assert res.recovery_status == "SUCCESS"


def test_duplicate_recovery_job_idempotency(aborting_rollout, mock_rollout_repo):
    """When rollout has already reached terminal ABORTED state, duplicate recovery call returns safely."""
    aborting_rollout.current_state = RolloutState.ABORTED
    aborting_rollout.recovery_status = "SUCCESS"
    mock_rollout_repo.save_rollout(aborting_rollout)

    coordinator = CanaryRolloutCoordinator(rollout_repo=mock_rollout_repo)
    res = coordinator.execute_governed_recovery(aborting_rollout, reason="Duplicate delivery.")
    assert res.current_state == RolloutState.ABORTED
