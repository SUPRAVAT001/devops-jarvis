"""
Integration and lifecycle tests connecting progressive canary observation
with the existing governed execution, task lifecycle, and recovery contracts.

Validates:
1. Canary stage completion transitions associated Task from VERIFYING to SUCCESS.
2. Governed canary recovery transitions associated Task from VERIFYING -> ROLLING_BACK -> ROLLED_BACK.
3. Governed canary recovery failure transitions associated Task to FAILED (no false success).
4. WorkflowReconciliationService.reconcile_rollout reconciles promoting rollouts to SUCCESS without error.
5. WorkflowReconciliationService.reconcile_rollout reconciles recovering rollouts to ROLLED_BACK.
6. M1OrchestrationService canary deployment retains TaskState.VERIFYING pending canary observation.
7. Successful recovery evaluation in reconciliation resets evaluator failure streaks.
8. Evaluator exceptions during observation reconciliation increment failure streaks with backoff.
9. Strict multi-tenant isolation across canary rollout task lifecycle transitions.
10. Default safety invariant: allow_live_canary_actuation=False is preserved in KubernetesExecutor.
"""

from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, Mock
from uuid import UUID, uuid4
import pytest

from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.repository import PostgresCanaryRolloutRepository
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
from jarvis.control_loop.reconciliation import WorkflowReconciliationService
from jarvis.domain.actions import (
    AbortCanaryAction,
    ActionType,
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    PromoteCanaryAction,
)
from jarvis.domain.canary import (
    CanaryRollout,
    ObservationWindowConfig,
    RolloutStage,
    RolloutState,
    StageDecision,
)
from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.reconciliation import (
    ReconciliationCandidateType,
    ReconciliationOutcome,
)
from jarvis.domain.recovery import (
    RecoveryEvaluationResult,
    RecoveryObservation,
    RecoveryStatus,
)
from jarvis.domain.risk import PlanRiskAssessment, RiskAssessment, RiskLevel, StepRisk
from jarvis.domain.task import ExecutionContext, Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.recovery.backoff import (
    get_failure_count,
    increment_failure_count,
    reset_failure_count,
)
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


class TestRoutingAdapter(TrafficRoutingAdapter):
    @property
    def provider_name(self) -> str:
        return "test_router"

    def get_capability(self, context: RoutingContext) -> RoutingCapability:
        return RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING

    def validate_preflight(self, context: RoutingContext) -> PreflightValidationResult:
        return PreflightValidationResult(
            is_valid=True,
            capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
            provider_name="test_router",
        )

    def build_routing_action(
        self,
        context: RoutingContext,
        target_weight: float,
        *,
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


def _make_sample_rollout(
    tenant_id: str = "tenant-001",
    task_id: str = "task-001",
    state: RolloutState = RolloutState.STAGE_OBSERVING,
) -> CanaryRollout:
    now = datetime.now(timezone.utc)
    return CanaryRollout(
        rollout_id=f"ro-{uuid4().hex[:8]}",
        tenant_id=tenant_id,
        workload_name="order-service",
        canary_workload_name="order-service-canary",
        namespace="production",
        cluster="minikube",
        environment="production",
        current_stage=RolloutStage.STAGE_3_CANARY_50,
        current_state=state,
        target_image="order-service:v2.0.0",
        stable_image="order-service:v1.0.0",
        task_id=task_id,
        routing_capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
        routing_status=RoutingVerificationStatus.VERIFIED,
        routing_provider="test_router",
        verified_weight=50.0,
        observation_config=ObservationWindowConfig.default_for_environment("production"),
        created_at=now,
        updated_at=now,
    )


def test_canary_rollout_completion_transitions_task_to_success():
    """Authoritative rollout completion transitions task from VERIFYING to SUCCESS."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)

    task_id = "tsk-canary-success-1"
    tenant_id = "tenant-001"
    task = Task(
        task_id=task_id,
        tenant_id=tenant_id,
        user_id="user-001",
        state=TaskState.VERIFYING,
        request_id=task_id,
    )
    task_repo.create(task)

    rollout_repo = PostgresCanaryRolloutRepository()
    rollout = _make_sample_rollout(tenant_id=tenant_id, task_id=task_id, state=RolloutState.PROMOTING)
    rollout_repo.save_rollout(rollout)

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=rollout_repo,
        task_state_machine=tsm,
    )

    completed = coordinator.complete_rollout(rollout)
    assert completed.current_state == RolloutState.COMPLETED

    final_task = task_repo.get(task_id, tenant_id=tenant_id)
    assert final_task is not None
    assert final_task.state == TaskState.SUCCESS


def test_canary_governed_recovery_transitions_task_to_rolled_back():
    """Governed 5-step recovery transitions task from VERIFYING to ROLLING_BACK to ROLLED_BACK."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)

    task_id = "tsk-canary-abort-1"
    tenant_id = "tenant-001"
    task = Task(
        task_id=task_id,
        tenant_id=tenant_id,
        user_id="user-001",
        state=TaskState.VERIFYING,
        request_id=task_id,
    )
    task_repo.create(task)

    rollout_repo = PostgresCanaryRolloutRepository()
    rollout = _make_sample_rollout(tenant_id=tenant_id, task_id=task_id, state=RolloutState.ABORT_INITIATED)
    rollout_repo.save_rollout(rollout)

    routing_registry = RoutingAdapterRegistry()
    routing_registry.register(TestRoutingAdapter())

    mock_exec = MagicMock()
    mock_exec.execute.return_value = ExecutionResult(
        task_id=task_id,
        action_id="act-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Recovery action ok",
    )

    mock_recovery_evaluator = MagicMock()
    mock_recovery_evaluator._default_k8s_workload_checker.return_value = {
        "exists": True,
        "healthy": True,
        "ready_replicas": 3,
        "spec_replicas": 3,
    }

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=rollout_repo,
        execution_controller=mock_exec,
        routing_registry=routing_registry,
        recovery_evaluator=mock_recovery_evaluator,
        task_state_machine=tsm,
    )

    aborted = coordinator.execute_governed_recovery(rollout, reason="Error rate breach")
    assert aborted.current_state == RolloutState.ABORTED

    final_task = task_repo.get(task_id, tenant_id=tenant_id)
    assert final_task is not None
    assert final_task.state == TaskState.ROLLED_BACK


def test_canary_recovery_failure_transitions_task_to_failed():
    """When recovery step fails (e.g. baseline degraded), task transitions to FAILED, not SUCCESS."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)

    task_id = "tsk-canary-fail-1"
    tenant_id = "tenant-001"
    task = Task(
        task_id=task_id,
        tenant_id=tenant_id,
        user_id="user-001",
        state=TaskState.VERIFYING,
        request_id=task_id,
    )
    task_repo.create(task)

    rollout_repo = PostgresCanaryRolloutRepository()
    rollout = _make_sample_rollout(tenant_id=tenant_id, task_id=task_id, state=RolloutState.ABORT_INITIATED)
    rollout_repo.save_rollout(rollout)

    routing_registry = RoutingAdapterRegistry()
    routing_registry.register(TestRoutingAdapter())

    mock_exec = MagicMock()
    mock_exec.execute.return_value = ExecutionResult(
        task_id=task_id,
        action_id="act-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Route reset ok",
    )

    mock_recovery_evaluator = MagicMock()
    # Baseline health check fails
    mock_recovery_evaluator._default_k8s_workload_checker.return_value = {
        "exists": True,
        "healthy": False,
        "error": "Pods CrashLooping",
    }

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=rollout_repo,
        execution_controller=mock_exec,
        routing_registry=routing_registry,
        recovery_evaluator=mock_recovery_evaluator,
        task_state_machine=tsm,
    )

    failed = coordinator.execute_governed_recovery(rollout, reason="Canary breach")
    assert failed.current_state == RolloutState.FAILED_INTERVENTION_REQUIRED

    final_task = task_repo.get(task_id, tenant_id=tenant_id)
    assert final_task is not None
    assert final_task.state == TaskState.FAILED


def test_reconciliation_synchronizes_promoting_rollout_and_task():
    """Reconciliation verifies promoting rollout and safely transitions task to SUCCESS."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)

    task_id = "tsk-reconcile-prom-1"
    tenant_id = "tenant-001"
    task = Task(
        task_id=task_id,
        tenant_id=tenant_id,
        user_id="user-001",
        state=TaskState.VERIFYING,
        request_id=task_id,
    )
    task_repo.create(task)

    rollout_repo = PostgresCanaryRolloutRepository()
    rollout = _make_sample_rollout(tenant_id=tenant_id, task_id=task_id, state=RolloutState.PROMOTING)
    rollout_repo.save_rollout(rollout)

    mock_executor = MagicMock()
    mock_executor._inspect_promote_canary = MagicMock()
    mock_executor.inspect_action_state.return_value = ExecutionResult(
        task_id=task_id,
        action_id="act-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Promote succeeded",
    )

    svc = WorkflowReconciliationService(
        task_state_machine=tsm,
        canary_repo=rollout_repo,
        executor=mock_executor,
    )

    record = svc.reconcile_rollout(rollout)
    assert record.outcome == ReconciliationOutcome.ALREADY_COMPLETED

    updated_ro = rollout_repo.get_rollout(rollout.rollout_id, tenant_id=tenant_id)
    assert updated_ro.current_state == RolloutState.COMPLETED

    updated_task = task_repo.get(task_id, tenant_id=tenant_id)
    assert updated_task.state == TaskState.SUCCESS


def test_reconciliation_synchronizes_recovering_rollout_and_task():
    """Reconciliation verifies recovering rollout and safely transitions task to ROLLED_BACK."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)

    task_id = "tsk-reconcile-abort-1"
    tenant_id = "tenant-001"
    task = Task(
        task_id=task_id,
        tenant_id=tenant_id,
        user_id="user-001",
        state=TaskState.VERIFYING,
        request_id=task_id,
    )
    task_repo.create(task)

    rollout_repo = PostgresCanaryRolloutRepository()
    rollout = _make_sample_rollout(tenant_id=tenant_id, task_id=task_id, state=RolloutState.RECOVERING)
    rollout_repo.save_rollout(rollout)

    mock_executor = MagicMock()
    mock_executor._inspect_abort_canary = MagicMock()
    mock_executor.inspect_action_state.return_value = ExecutionResult(
        task_id=task_id,
        action_id="act-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Abort succeeded",
    )

    svc = WorkflowReconciliationService(
        task_state_machine=tsm,
        canary_repo=rollout_repo,
        executor=mock_executor,
    )

    record = svc.reconcile_rollout(rollout)
    assert record.outcome == ReconciliationOutcome.ALREADY_COMPLETED

    updated_ro = rollout_repo.get_rollout(rollout.rollout_id, tenant_id=tenant_id)
    assert updated_ro.current_state == RolloutState.ABORTED

    updated_task = task_repo.get(task_id, tenant_id=tenant_id)
    assert updated_task.state == TaskState.ROLLED_BACK


def test_reconciliation_resets_failure_count_on_successful_eval():
    """Phase 4: Successful recovery evaluation in reconciliation resets evaluator failure streaks."""
    obs_id = f"obs-reset-{uuid4().hex[:6]}"
    now = datetime.now(timezone.utc)

    metadata = {}
    metadata, _ = increment_failure_count(metadata)
    metadata, count = increment_failure_count(metadata)
    assert count == 2

    obs = RecoveryObservation(
        observation_id=obs_id,
        tenant_id="tenant-001",
        incident_id="inc-reset-1",
        proposal_id="prop-reset-1",
        task_id="tsk-reset-1",
        status=RecoveryStatus.OBSERVING,
        started_at=now - timedelta(minutes=5),
        deadline=now - timedelta(seconds=10),
        recurrence_fingerprint="tenant-001:production:default:svc:fault",
        last_evaluated_at=now - timedelta(minutes=1),
        metadata=metadata,
    )

    mock_self_healing = MagicMock()
    mock_self_healing.evaluate_incident_recovery.return_value = (
        obs,
        RecoveryEvaluationResult(
            observation_id=obs_id,
            incident_id="inc-reset-1",
            tenant_id="tenant-001",
            status=RecoveryStatus.RECOVERED,
            elapsed_seconds=120.0,
            remaining_seconds=0.0,
            is_window_elapsed=True,
            is_recovered=True,
            is_recurrence=False,
            is_escalated=False,
            signals_verified=["workload_ready"],
            summary="Sustained recovery confirmed",
        ),
    )

    svc = WorkflowReconciliationService(self_healing_service=mock_self_healing)
    record = svc.reconcile_observation(obs)

    # Streak is reset to 0 in observation metadata
    assert get_failure_count(obs.metadata) == 0
    assert obs.metadata.get("evaluator_failure_count") == 0


def test_reconciliation_evaluator_exception_increments_failure_streak():
    """Phase 4: Evaluator exception increments failure streak with backoff delay."""
    obs_id = f"obs-fail-{uuid4().hex[:6]}"
    now = datetime.now(timezone.utc)

    metadata = {}
    obs = RecoveryObservation(
        observation_id=obs_id,
        tenant_id="tenant-001",
        incident_id="inc-fail-1",
        proposal_id="prop-fail-1",
        task_id="tsk-fail-1",
        status=RecoveryStatus.OBSERVING,
        started_at=now - timedelta(minutes=5),
        deadline=now - timedelta(seconds=10),
        recurrence_fingerprint="tenant-001:production:default:svc:fault",
        last_evaluated_at=now - timedelta(minutes=1),
        metadata=metadata,
    )

    mock_self_healing = MagicMock()
    mock_self_healing.evaluate_incident_recovery.side_effect = RuntimeError("Prometheus timeout")

    svc = WorkflowReconciliationService(self_healing_service=mock_self_healing)
    record = svc.reconcile_observation(obs)

    assert record.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert get_failure_count(obs.metadata) == 1
    assert obs.metadata.get("evaluator_failure_count") == 1
    assert "next_eval_not_before" in record.details


def test_canary_orchestration_canary_intent_retains_verifying_state():
    """Canary deployment in M1OrchestrationService retains TaskState.VERIFYING pending canary observation."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)

    mock_executor = MagicMock()
    mock_executor.execute.return_value = ExecutionResult(
        task_id="task-canary-orch-1",
        action_id="act-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Canary deployed",
    )
    controller = ExecutionController(
        mock_executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=task_repo,
    )

    mock_recovery = MagicMock()
    mock_recovery.verify_dependencies.return_value = MagicMock(passed=True, summary="Initial healthy")

    # Mock planner that produces a canary action
    mock_planner = MagicMock()
    canary_action = DeployCanaryAction(
        action_id="act-c-1",
        tenant_id="tenant-001",
        task_id="task-canary-orch-1",
        idempotency_key="key-c-1",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        canary_workload_name="payment-service-canary",
        image_repository="payment-service",
        image_tag="v2.0.0",
        requested_by=uuid4(),
    )
    mock_planner.create_plan.return_value = [canary_action]

    mock_risk = MagicMock()
    mock_risk.assess_intent.return_value = RiskAssessment(
        level=RiskLevel.LOW,
        reasons=["Low risk intent"],
        requires_approval=False,
        block=False,
        autonomous_execution_allowed=True,
    )
    mock_risk.assess_plan.return_value = PlanRiskAssessment(
        overall_risk_level=RiskLevel.LOW,
        per_step_risk=[StepRisk(action_id="act-c-1", risk_level=RiskLevel.LOW, reasons=["Low risk step"])],
        requires_approval=False,
        approval_reason=None,
        plan_matches_intent=True,
        rollback_feasible=True,
        rollback_plan=[canary_action],
        aggregate_blast_radius="single_workload",
    )

    mock_policy = MagicMock()
    mock_policy.evaluate.return_value = PolicyDecision(
        decision=PolicyDecisionType.ALLOW,
        reasons=["Policy allows canary"],
        policy="canary-policy",
    )

    mock_sim = MagicMock()
    mock_sim.simulate.return_value = MagicMock(passed=True)

    orch_svc = M1OrchestrationService(
        planner=mock_planner,
        risk_engine=mock_risk,
        policy_engine=mock_policy,
        approval_service=MagicMock(),
        execution_controller=controller,
        task_state_machine=tsm,
        simulation_service=mock_sim,
        recovery_evaluator=mock_recovery,
    )

    intent = IntentSchema(
        request_id="task-canary-orch-1",
        tenant_id="tenant-001",
        user_id="user-001",
        action="deploy",
        service="web-svc",
        environment="development",
        version="v2",
        replicas=1,
    )

    res = orch_svc.process(intent)
    task = task_repo.get("task-canary-orch-1", tenant_id="tenant-001")
    assert task is not None
    # Crucial assertion: Because it is a canary deployment, requires_obs was True,
    # so the task is NOT marked SUCCESS; it remains in VERIFYING pending canary evaluation.
    assert task.state == TaskState.VERIFYING


def test_canary_cross_tenant_isolation():
    """Canary rollout transitions and queries strictly isolate tenant records."""
    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)

    task_a = Task(task_id="tsk-a", tenant_id="tenant-A", user_id="user-001", state=TaskState.VERIFYING, request_id="tsk-a")
    task_b = Task(task_id="tsk-b", tenant_id="tenant-B", user_id="user-001", state=TaskState.VERIFYING, request_id="tsk-b")
    task_repo.create(task_a)
    task_repo.create(task_b)

    rollout_repo = PostgresCanaryRolloutRepository()
    rollout_a = _make_sample_rollout(tenant_id="tenant-A", task_id="tsk-a", state=RolloutState.PROMOTING)
    rollout_b = _make_sample_rollout(tenant_id="tenant-B", task_id="tsk-b", state=RolloutState.PROMOTING)
    rollout_repo.save_rollout(rollout_a)
    rollout_repo.save_rollout(rollout_b)

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=rollout_repo,
        task_state_machine=tsm,
    )

    # Complete Tenant A's rollout
    coordinator.complete_rollout(rollout_a)

    # Tenant A task is SUCCESS, Tenant B task remains VERIFYING
    assert task_repo.get("tsk-a", tenant_id="tenant-A").state == TaskState.SUCCESS
    assert task_repo.get("tsk-b", tenant_id="tenant-B").state == TaskState.VERIFYING


def test_production_safety_allow_live_canary_actuation_default_deny():
    """Default safety gate requires allow_live_canary_actuation=False in KubernetesExecutor."""
    executor = KubernetesExecutor(rollback_state_store=MagicMock())
    assert executor._allow_live_canary_actuation is False
