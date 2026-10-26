"""
Multi-Cluster Staging Integration Validation (M9 Phase 5 Slice C.4).

Verifies the end-to-end event-driven progressive delivery lifecycle:
1. Child rollout completion -> durable CANARY_ROLLOUT_COMPLETED event in PostgreSQL work queue.
2. ControlLoopWorker claims event, performs authoritative tenant, plan, and fingerprint validation.
3. Worker delegates to WorkflowReconciliationService under PostgreSQL distributed reconciliation lease.
4. Distributed lease enforces monotonic fencing tokens and owner fencing across worker instances.
5. MultiClusterCanaryCoordinator advances sequential and coordinated waves safely.
6. CanaryEvaluator epistemic rules prevent unobserved, missing, or stale telemetry from authorizing a stage.
7. Approval-required plans remain strictly non-actuating upon event arrival.
8. Duplicate and delayed events are processed idempotently as harmless no-ops.
9. Periodic reconciliation sweep recovers lost or unemitted events without stalling progression.
10. Multi-cluster aggregate and child rollout states reconstruct safely across worker restarts.
11. Multi-tenant isolation is strictly maintained across events, plans, and leases.
12. Terminal plans (COMPLETED, ABORTED, PARTIAL_FAILURE_ABORTED) do not spawn new child rollouts.
13. External-action safety review:
    - Lease TTL expiry race: stale worker write is rejected with StaleFencingTokenError.
    - Idempotency key enforcement in ExecutionController.
    - Ambiguous timeout reconciliation against infrastructure state.
    - Global default-deny safety gate (allow_live_canary_actuation=False) is strictly enforced.

SAFETY INVARIANTS:
- Verification-first staging integration test.
- Production default allow_live_canary_actuation=False is verified and preserved.
- Isolated deterministic adapters and PostgreSQL storage are used for end-to-end lifecycle proof.
- No production infrastructure or cloud resources are mutated.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from sqlalchemy import text

from jarvis.approval.service import ApprovalService
from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.multi_cluster import MultiClusterCanaryCoordinator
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
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    ClusterTelemetryResolver,
    ComparativeTelemetryEvidence,
    InMemoryTelemetrySourceAdapter,
    WorkloadMetricPoint,
)
from jarvis.cluster.repository import PostgresClusterRepository
from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.control_loop.metrics import ControlLoopMetrics
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.control_loop.reconciliation import WorkflowReconciliationService
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.db.session import SessionLocal
from jarvis.domain.actions import (
    ActionType,
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    DeploymentAction,
)
from jarvis.domain.approval import ApprovalStatus
from jarvis.domain.canary import (
    CanaryRollout,
    MultiClusterCanaryAggregate,
    MultiClusterCanaryPlan,
    MultiClusterProgressionStrategy,
    MultiClusterRolloutState,
    ObservationWindowConfig,
    RolloutStage,
    RolloutState,
    StageDecision,
)
from jarvis.domain.cluster import Cluster
from jarvis.domain.execution import (
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
)
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.reconciliation import (
    ReconciliationCandidateType,
    ReconciliationOutcome,
)
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import (
    ConcurrentExecutionConflictError,
    ConflictingIdempotencyPayloadError,
    ExecutionController,
)
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.postgres_idempotency import (
    IdempotencyRecordModel,
    LeaseAcquisitionResult,
    LeaseAcquisitionStatus,
    PostgresIdempotencyStore,
    StaleFencingTokenError,
)
from jarvis.execution.postgres_rollback_state import PostgresRollbackStateStore
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.postgres_repository import PostgresTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


# =============================================================================
# Isolated Test Routing Adapter
# =============================================================================


class StagingTestRoutingAdapter(TrafficRoutingAdapter):
    """Deterministic routing adapter for isolated staging validation."""

    def __init__(self, provider_name: str = "StagingTestNginxAdapter") -> None:
        self._provider = provider_name
        self.applied_weights: list[tuple[str, str, float]] = []

    @property
    def provider_name(self) -> str:
        return self._provider

    def get_capability(self, context: RoutingContext) -> RoutingCapability:
        return RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING

    def validate_preflight(self, context: RoutingContext) -> PreflightValidationResult:
        return PreflightValidationResult(
            is_valid=True,
            capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
            target_workload=context.workload_name,
            canary_workload=context.canary_workload_name,
            namespace=context.namespace,
            cluster=context.cluster,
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
        return self.verify_routing(context, desired_weight)

    def teardown_routing(self, context: RoutingContext) -> RoutingVerificationResult:
        return RoutingVerificationResult(
            status=RoutingVerificationStatus.VERIFIED,
            provider_name=self.provider_name,
            requested_weight=0.0,
            verified_weight=0.0,
            is_approximation=False,
        )


# =============================================================================
# Test Harness & Fixtures
# =============================================================================


@pytest.fixture
def staging_tenant():
    return f"tenant-stage-{uuid4().hex[:8]}"


@pytest.fixture
def staging_env(staging_tenant):
    """
    Sets up a complete staging integration test harness using PostgreSQL persistence,
    isolated work queue, idempotency store, and deterministic execution controllers.
    """
    cluster_repo = PostgresClusterRepository()

    # Register isolated target clusters for this test tenant
    c1 = cluster_repo.register(
        Cluster(
            tenant_id=staging_tenant,
            name="cluster-stage-alpha",
            provider="generic",
            environment="staging",
            region="us-west-2",
            endpoint_ref="context://cluster-stage-alpha",
            credential_ref="vault://secret/k8s/stage-alpha",
            namespace_policy=["jarvis-test", "staging"],
            is_default=True,
            enabled=True,
        )
    )
    c2 = cluster_repo.register(
        Cluster(
            tenant_id=staging_tenant,
            name="cluster-stage-beta",
            provider="generic",
            environment="staging",
            region="us-east-1",
            endpoint_ref="context://cluster-stage-beta",
            credential_ref="vault://secret/k8s/stage-beta",
            namespace_policy=["jarvis-test", "staging"],
            enabled=True,
        )
    )

    rollout_repo = PostgresCanaryRolloutRepository()
    idempotency_store = PostgresIdempotencyStore()
    task_repo = PostgresTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    work_queue = PostgresOperationalWorkQueue()

    routing_registry = RoutingAdapterRegistry()
    routing_adapter = StagingTestRoutingAdapter()
    routing_registry.register(routing_adapter)

    telemetry_adapter = InMemoryTelemetrySourceAdapter()
    telemetry_collector = CanaryTelemetryCollector(source_adapter=telemetry_adapter)
    evaluator = CanaryEvaluator()

    # Governed execution adapter with default-deny safety
    rollback_store = PostgresRollbackStateStore()
    default_deny_executor = KubernetesExecutor(
        rollback_state_store=rollback_store,
        cluster_repository=cluster_repo,
        allow_live_canary_actuation=False,  # Default deny strictly preserved
    )

    exec_controller = ExecutionController(
        executor=default_deny_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    state_machine = RolloutStateMachine()
    single_coordinator = CanaryRolloutCoordinator(
        rollout_repo=rollout_repo,
        state_machine=state_machine,
        execution_controller=exec_controller,
        task_state_machine=tsm,
        queue=work_queue,
        routing_registry=routing_registry,
        telemetry_collector=telemetry_collector,
        evaluator=evaluator,
    )

    approval_service = ApprovalService()
    risk_engine = RiskEngine()
    policy_engine = PolicyEngine()

    mc_coordinator = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=rollout_repo,
        risk_engine=risk_engine,
        policy_engine=policy_engine,
        approval_service=approval_service,
        task_state_machine=tsm,
    )

    metrics = ControlLoopMetrics()
    recon_service = WorkflowReconciliationService(
        idempotency_store=idempotency_store,
        queue=work_queue,
        canary_repo=rollout_repo,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=mc_coordinator,
        approval_service=approval_service,
        metrics_registry=metrics,
    )

    worker = ControlLoopWorker(
        queue=work_queue,
        tenant_id=staging_tenant,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=mc_coordinator,
        reconciliation_service=recon_service,
    )

    return {
        "tenant_id": staging_tenant,
        "cluster_repo": cluster_repo,
        "rollout_repo": rollout_repo,
        "idempotency_store": idempotency_store,
        "task_repo": task_repo,
        "work_queue": work_queue,
        "routing_adapter": routing_adapter,
        "telemetry_adapter": telemetry_adapter,
        "evaluator": evaluator,
        "executor": default_deny_executor,
        "exec_controller": exec_controller,
        "single_coordinator": single_coordinator,
        "mc_coordinator": mc_coordinator,
        "recon_service": recon_service,
        "worker": worker,
        "approval_service": approval_service,
    }


def _drain_staging_queue(queue: PostgresOperationalWorkQueue, tenant_id: str) -> None:
    """Drain background observation events before event dispatch tests."""
    while True:
        ev = queue.claim_next(worker_id="stage-drain-worker", tenant_id=tenant_id)
        if not ev:
            break
        queue.complete(ev.event_id, tenant_id=tenant_id, worker_id="stage-drain-worker")


# =============================================================================
# STEP 3: Complete Lifecycle & Progression Invariant Tests
# =============================================================================


def test_end_to_end_sequential_event_driven_progression_lifecycle(staging_env):
    """
    Validates complete logical lifecycle:
    Child completion
    -> durable completion event in PostgreSQL
    -> ControlLoopWorker event dispatch & validation
    -> WorkflowReconciliationService under distributed lease
    -> MultiClusterCanaryCoordinator wave advancement
    -> Launch next wave child rollout in subsequent cluster.
    """
    env = staging_env
    tenant_id = env["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = env["mc_coordinator"]
    single_coord: CanaryRolloutCoordinator = env["single_coordinator"]
    repo: PostgresCanaryRolloutRepository = env["rollout_repo"]
    queue: PostgresOperationalWorkQueue = env["work_queue"]
    worker: ControlLoopWorker = env["worker"]

    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="payment-gateway",
        target_image="payment-gateway:v2.1.0",
        stable_image="payment-gateway:v2.0.0",
        clusters=["cluster-stage-alpha", "cluster-stage-beta"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        namespace="staging",
        environment="staging",
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL

    # Human approval authorizes actuation
    approved_agg = mc_coord.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="sec-admin",
        tenant_id=tenant_id,
        comment="Approved staging sequential progression lifecycle",
    )
    assert approved_agg.state == MultiClusterRolloutState.PROGRESSING
    assert approved_agg.active_cluster_index == 0
    alpha_status = approved_agg.cluster_statuses["cluster-stage-alpha"]
    assert alpha_status.rollout_id is not None
    assert approved_agg.cluster_statuses["cluster-stage-beta"].rollout_id is None
    _drain_staging_queue(queue, tenant_id)

    # 1. Complete child rollout in cluster-stage-alpha
    alpha_ro = repo.get_rollout(alpha_status.rollout_id, tenant_id)
    alpha_ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(alpha_ro)

    # single_coord.complete_rollout emits CANARY_ROLLOUT_COMPLETED event into work_queue
    completed_alpha = single_coord.complete_rollout(alpha_ro)
    assert completed_alpha.current_state == RolloutState.COMPLETED

    # 2. Verify durable event persistence in PostgreSQL
    pending = queue.list_pending(tenant_id)
    assert len(pending) >= 1
    ev = next(e for e in pending if e.event_type == ControlLoopEventType.CANARY_ROLLOUT_COMPLETED)
    assert ev.payload["plan_id"] == plan.plan_id
    assert ev.payload["rollout_id"] == alpha_ro.rollout_id
    assert ev.payload["plan_fingerprint"] == agg.plan_fingerprint

    # 3. ControlLoopWorker processes event, acquires distributed lease, and progresses plan
    processed = worker.run_once()
    assert processed is True

    # 4. Invariant Verification: Next cluster wave is immediately launched
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, tenant_id)
    assert updated_agg.active_cluster_index == 1
    beta_status = updated_agg.cluster_statuses["cluster-stage-beta"]
    assert beta_status.rollout_id is not None

    beta_ro = repo.get_rollout(beta_status.rollout_id, tenant_id)
    assert beta_ro is not None
    assert beta_ro.cluster == "cluster-stage-beta"
    assert beta_ro.metadata.get("multi_cluster_plan_id") == plan.plan_id
    assert beta_ro.metadata.get("plan_fingerprint") == agg.plan_fingerprint
    assert beta_ro.current_state in (
        RolloutState.CREATED,
        RolloutState.STAGE_OBSERVING,
        RolloutState.STAGE_EVALUATING,
    )


def test_end_to_end_coordinated_lockstep_semantics(staging_env):
    """
    Validates coordinated multi-cluster canary lockstep:
    - All clusters deployed concurrently in wave 0.
    - One cluster completing does not prematurely terminate or advance the aggregate while peers observe.
    - Full completion occurs only when all participating clusters finish promotion.
    """
    env = staging_env
    tenant_id = env["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = env["mc_coordinator"]
    single_coord: CanaryRolloutCoordinator = env["single_coordinator"]
    repo: PostgresCanaryRolloutRepository = env["rollout_repo"]
    queue: PostgresOperationalWorkQueue = env["work_queue"]
    worker: ControlLoopWorker = env["worker"]

    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="auth-service",
        target_image="auth-service:v3.0.0",
        stable_image="auth-service:v2.9.0",
        clusters=["cluster-stage-alpha", "cluster-stage-beta"],
        strategy=MultiClusterProgressionStrategy.COORDINATED,
        namespace="staging",
        environment="staging",
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL

    # Approve coordinated plan
    approved_agg = mc_coord.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="sec-admin",
        tenant_id=tenant_id,
        comment="Approved staging coordinated lifecycle",
    )
    assert approved_agg.state == MultiClusterRolloutState.PROGRESSING
    alpha_id = approved_agg.cluster_statuses["cluster-stage-alpha"].rollout_id
    beta_id = approved_agg.cluster_statuses["cluster-stage-beta"].rollout_id
    assert alpha_id is not None
    assert beta_id is not None
    _drain_staging_queue(queue, tenant_id)

    # 1. Complete cluster-stage-alpha child rollout
    ro_alpha = repo.get_rollout(alpha_id, tenant_id)
    ro_alpha.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro_alpha)
    single_coord.complete_rollout(ro_alpha)

    # Process completion event for alpha
    worker.run_once()

    # Aggregate must remain PROGRESSING because beta is still observing
    agg_after_alpha = mc_coord.get_multi_cluster_rollout(plan.plan_id, tenant_id)
    assert agg_after_alpha.state == MultiClusterRolloutState.PROGRESSING
    assert agg_after_alpha.cluster_statuses["cluster-stage-alpha"].state == RolloutState.COMPLETED
    assert agg_after_alpha.cluster_statuses["cluster-stage-beta"].state != RolloutState.COMPLETED

    # 2. Complete cluster-stage-beta child rollout
    ro_beta = repo.get_rollout(beta_id, tenant_id)
    ro_beta.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro_beta)
    single_coord.complete_rollout(ro_beta)

    # Process completion event for beta
    worker.run_once()

    # Now both clusters are completed -> aggregate is COMPLETED
    final_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, tenant_id)
    assert final_agg.state == MultiClusterRolloutState.COMPLETED
    assert final_agg.updated_at is not None


def test_event_is_not_itself_proof_of_safe_progression(staging_env):
    """
    Epistemic invariant: Arrival of an event is NOT proof of completion.
    If an event arrives for an aggregate whose child rollout in the database
    is not actually completed (e.g. still observing), progression is refused.
    """
    env = staging_env
    tenant_id = env["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = env["mc_coordinator"]
    repo: PostgresCanaryRolloutRepository = env["rollout_repo"]
    queue: PostgresOperationalWorkQueue = env["work_queue"]
    worker: ControlLoopWorker = env["worker"]

    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="unverified-svc",
        target_image="unverified-svc:v1.0",
        stable_image="unverified-svc:v0.9",
        clusters=["cluster-stage-alpha", "cluster-stage-beta"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        namespace="staging",
        environment="staging",
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    approved_agg = mc_coord.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="sec-admin",
        tenant_id=tenant_id,
    )
    alpha_id = approved_agg.cluster_statuses["cluster-stage-alpha"].rollout_id
    _drain_staging_queue(queue, tenant_id)

    # Keep child rollout explicitly in STAGE_OBSERVING (active dwell)
    ro = repo.get_rollout(alpha_id, tenant_id)
    ro.current_state = RolloutState.STAGE_OBSERVING
    repo.save_rollout(ro)

    # Inject an unverified / fraudulent CANARY_ROLLOUT_COMPLETED event
    now = datetime.now(timezone.utc)
    fraudulent_event = ControlLoopEvent(
        event_id=f"ccmp-fraud-{uuid4().hex[:12]}",
        tenant_id=tenant_id,
        event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
        aggregate_id=plan.plan_id,
        priority=EventPriority.HIGH,
        timestamp=now,
        payload={
            "plan_id": plan.plan_id,
            "tenant_id": tenant_id,
            "rollout_id": alpha_id,
            "plan_fingerprint": agg.plan_fingerprint,
            "cluster": "cluster-stage-alpha",
        },
    )
    queue.enqueue(fraudulent_event)

    # Worker processes event
    processed = worker.run_once()
    assert processed is True

    # Invariant: Aggressive progression was BLOCKED because the database shows child is still observing
    checked_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, tenant_id)
    assert checked_agg.active_cluster_index == 0
    assert checked_agg.cluster_statuses["cluster-stage-beta"].rollout_id is None
    assert checked_agg.state == MultiClusterRolloutState.PROGRESSING


def test_stale_and_missing_telemetry_cannot_authorize_stage(staging_env):
    """
    Epistemic invariant: UNKNOWN != SAFE, STALE != FRESH.
    CanaryEvaluator returns INCONCLUSIVE on missing data and PAUSE_COLLECT_MORE on stale data.
    Neither permits progression.
    """
    evaluator: CanaryEvaluator = staging_env["evaluator"]
    now = datetime.now(timezone.utc)
    policy = RolloutPolicyConfig.default_for_environment("tenant-stage", "staging")

    # 1. Missing / unobserved telemetry
    missing_evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-stage",
        workload_name="cart-service",
        canary_workload_name="cart-service-canary",
        namespace="staging",
        cluster="cluster-stage-alpha",
        environment="staging",
        window_start=now - timedelta(minutes=5),
        window_end=now,
        is_missing_data=True,
        baseline_metrics=None,
        canary_metrics=None,
    )
    eval_missing = evaluator.evaluate_stage_evidence(
        rollout_id="ro-missing",
        tenant_id="tenant-stage",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=missing_evidence,
        policy=policy,
    )
    assert eval_missing.decision == StageDecision.INCONCLUSIVE
    assert "UNKNOWN cannot be treated as SAFE" in eval_missing.decision_reason

    # 2. Stale telemetry (sample timestamp older than freshness threshold)
    stale_point = WorkloadMetricPoint(
        workload_name="cart-service",
        is_canary=True,
        request_count=100,
        error_rate_5xx_percent=0.0,
        p95_latency_ms=25.0,
        source_timestamp=now - timedelta(hours=2),
    )
    baseline_point = WorkloadMetricPoint(
        workload_name="cart-service",
        is_canary=False,
        request_count=100,
        error_rate_5xx_percent=0.0,
        p95_latency_ms=25.0,
        source_timestamp=now - timedelta(hours=2),
    )
    stale_evidence = ComparativeTelemetryEvidence(
        tenant_id="tenant-stage",
        workload_name="cart-service",
        canary_workload_name="cart-service-canary",
        namespace="staging",
        cluster="cluster-stage-alpha",
        environment="staging",
        window_start=now - timedelta(hours=2, minutes=5),
        window_end=now - timedelta(hours=2),
        is_fresh=False,  # Explicitly stale
        baseline_metrics=baseline_point,
        canary_metrics=stale_point,
        sample_count=100,
    )
    eval_stale = evaluator.evaluate_stage_evidence(
        rollout_id="ro-stale",
        tenant_id="tenant-stage",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=stale_evidence,
        policy=policy,
    )
    assert eval_stale.decision == StageDecision.INCONCLUSIVE
    assert "STALE" in eval_stale.decision_reason
    assert eval_stale.decision != StageDecision.SAFE_TO_PROGRESS


def test_approval_required_plan_remains_non_actuating_on_event(staging_env):
    """
    Approval gate guard: Plans in AWAITING_APPROVAL refuse progression even if an event arrives.
    Zero child rollouts are created before explicit human authorization.
    """
    env = staging_env
    tenant_id = env["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = env["mc_coordinator"]
    repo: PostgresCanaryRolloutRepository = env["rollout_repo"]
    queue: PostgresOperationalWorkQueue = env["work_queue"]
    worker: ControlLoopWorker = env["worker"]

    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="governed-db-migrator",
        target_image="migrator:v2.0",
        stable_image="migrator:v1.0",
        clusters=["cluster-stage-alpha", "cluster-stage-beta"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        namespace="staging",
        environment="staging",
        metadata={"force_approval": True},
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL
    assert agg.requires_approval is True
    assert agg.approval_id is not None
    _drain_staging_queue(queue, tenant_id)

    # Invariant: Zero child rollouts exist in storage
    assert len(repo.list_rollouts(tenant_id=tenant_id)) == 0

    # Deliver a completion event referencing this unapproved plan
    now = datetime.now(timezone.utc)
    event = ControlLoopEvent(
        event_id=f"ccmp-unapproved-{uuid4().hex[:12]}",
        tenant_id=tenant_id,
        event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
        aggregate_id=plan.plan_id,
        priority=EventPriority.HIGH,
        timestamp=now,
        payload={
            "plan_id": plan.plan_id,
            "tenant_id": tenant_id,
            "rollout_id": "dummy-ro",
            "plan_fingerprint": agg.plan_fingerprint,
        },
    )
    queue.enqueue(event)

    # Worker processes event
    worker.run_once()

    # Invariant: Plan remains AWAITING_APPROVAL, zero child rollouts created
    re_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, tenant_id)
    assert re_agg.state == MultiClusterRolloutState.AWAITING_APPROVAL
    assert len(repo.list_rollouts(tenant_id=tenant_id)) == 0


def test_duplicate_and_delayed_events_are_harmless(staging_env):
    """
    Idempotent deduplication: Multiple identical completion events
    result in exactly one wave transition without spawning duplicate child rollouts.
    """
    env = staging_env
    tenant_id = env["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = env["mc_coordinator"]
    single_coord: CanaryRolloutCoordinator = env["single_coordinator"]
    repo: PostgresCanaryRolloutRepository = env["rollout_repo"]
    queue: PostgresOperationalWorkQueue = env["work_queue"]
    worker: ControlLoopWorker = env["worker"]

    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="billing-worker",
        target_image="billing:v2.0",
        stable_image="billing:v1.0",
        clusters=["cluster-stage-alpha", "cluster-stage-beta"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        namespace="staging",
        environment="staging",
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    approved_agg = mc_coord.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="sec-admin",
        tenant_id=tenant_id,
    )
    alpha_id = approved_agg.cluster_statuses["cluster-stage-alpha"].rollout_id
    _drain_staging_queue(queue, tenant_id)

    # Complete alpha child rollout
    ro = repo.get_rollout(alpha_id, tenant_id)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)
    single_coord.complete_rollout(ro)

    # Inject two duplicate events into the queue
    now = datetime.now(timezone.utc)
    for i in range(2):
        dup_ev = ControlLoopEvent(
            event_id=f"ccmp-dup-{i}-{uuid4().hex[:8]}",
            tenant_id=tenant_id,
            event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
            aggregate_id=plan.plan_id,
            priority=EventPriority.HIGH,
            timestamp=now,
            payload={
                "plan_id": plan.plan_id,
                "tenant_id": tenant_id,
                "rollout_id": alpha_id,
                "plan_fingerprint": agg.plan_fingerprint,
                "cluster": "cluster-stage-alpha",
            },
        )
        queue.enqueue(dup_ev)

    # Process all events in queue
    while worker.run_once():
        pass

    # Verify: Exactly 2 rollouts exist for tenant (1 for alpha, 1 for beta)
    all_rollouts = repo.list_rollouts(tenant_id=tenant_id)
    assert len(all_rollouts) == 2
    clusters_deployed = {r.cluster for r in all_rollouts}
    assert clusters_deployed == {"cluster-stage-alpha", "cluster-stage-beta"}


def test_periodic_reconciliation_recovers_missed_event(staging_env):
    """
    Missed-event recovery: If CANARY_ROLLOUT_COMPLETED is dropped or fails to enqueue,
    WorkflowReconciliationService periodic sweep detects the completed child rollout
    and advances progression safely.
    """
    env = staging_env
    tenant_id = env["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = env["mc_coordinator"]
    repo: PostgresCanaryRolloutRepository = env["rollout_repo"]
    queue: PostgresOperationalWorkQueue = env["work_queue"]
    recon: WorkflowReconciliationService = env["recon_service"]

    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="inventory-svc",
        target_image="inventory:v4.0",
        stable_image="inventory:v3.9",
        clusters=["cluster-stage-alpha", "cluster-stage-beta"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        namespace="staging",
        environment="staging",
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    approved_agg = mc_coord.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="sec-admin",
        tenant_id=tenant_id,
    )
    alpha_id = approved_agg.cluster_statuses["cluster-stage-alpha"].rollout_id
    _drain_staging_queue(queue, tenant_id)

    # Simulate child completion without event enqueue (e.g. queue network blip)
    alpha_ro = repo.get_rollout(alpha_id, tenant_id)
    alpha_ro.current_state = RolloutState.COMPLETED
    repo.save_rollout(alpha_ro)

    # Queue is completely empty
    stats = queue.get_queue_stats(tenant_id)
    assert stats["ready_events"] == 0

    # Periodic reconciliation sweep runs
    records = recon.reconcile_multi_cluster_rollouts(tenant_id=tenant_id)
    assert len(records) >= 1
    rec = next(r for r in records if r.candidate_id == plan.plan_id)
    assert rec.outcome == ReconciliationOutcome.RESUME_SAFE
    assert "advanced to next cluster wave" in rec.action_taken

    # Invariant: Beta wave was launched by the periodic recovery sweep
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, tenant_id)
    assert updated_agg.active_cluster_index == 1
    assert updated_agg.cluster_statuses["cluster-stage-beta"].rollout_id is not None


def test_restart_recovery_preserves_persisted_state(staging_env):
    """
    Crash recovery: Reconstructing coordinator and reconciler from PostgreSQL
    preserves all plan properties, active wave index, cluster statuses, and fingerprints.
    """
    env = staging_env
    tenant_id = env["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = env["mc_coordinator"]
    repo: PostgresCanaryRolloutRepository = env["rollout_repo"]
    queue: PostgresOperationalWorkQueue = env["work_queue"]

    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="stateful-queue",
        target_image="stateful-queue:v1.2",
        stable_image="stateful-queue:v1.1",
        clusters=["cluster-stage-alpha", "cluster-stage-beta"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        namespace="staging",
        environment="staging",
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    approved_agg = mc_coord.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="sec-admin",
        tenant_id=tenant_id,
    )
    alpha_id = approved_agg.cluster_statuses["cluster-stage-alpha"].rollout_id
    _drain_staging_queue(queue, tenant_id)

    # Simulate worker crash and state loss: clear coordinator in-memory cache
    mc_coord._aggregates.clear()
    mc_coord._plans.clear()

    # Reconstruct from persistent store
    reconstructed = mc_coord.reconcile_multi_cluster_rollout(plan.plan_id, tenant_id)
    assert reconstructed is not None
    assert reconstructed.plan_id == plan.plan_id
    assert reconstructed.plan_fingerprint == agg.plan_fingerprint
    assert reconstructed.strategy == MultiClusterProgressionStrategy.SEQUENTIAL
    assert reconstructed.active_cluster_index == 0
    assert reconstructed.cluster_statuses["cluster-stage-alpha"].rollout_id == alpha_id


def test_tenant_isolation_boundary(staging_env):
    """
    Multi-tenant safety: Events and reconciliations for Tenant A cannot mutate,
    read, or trigger actions on plans for Tenant B. Cross-tenant events are dropped.
    """
    env = staging_env
    tenant_a = env["tenant_id"]
    tenant_b = f"tenant-stage-attacker-{uuid4().hex[:6]}"

    mc_coord: MultiClusterCanaryCoordinator = env["mc_coordinator"]
    queue: PostgresOperationalWorkQueue = env["work_queue"]
    worker: ControlLoopWorker = env["worker"]

    plan_a = MultiClusterCanaryPlan(
        tenant_id=tenant_a,
        workload_name="isolated-workload",
        target_image="isolated:v1.0",
        stable_image="isolated:v0.9",
        clusters=["cluster-stage-alpha"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        namespace="staging",
        environment="staging",
    )
    agg_a = mc_coord.create_multi_cluster_rollout(plan_a)
    approved_a = mc_coord.approve_multi_cluster_rollout(
        plan_id=agg_a.plan_id,
        approver_id="sec-admin",
        tenant_id=tenant_a,
    )
    _drain_staging_queue(queue, tenant_a)

    # Attacker tenant submits event with mismatched tenant payload
    now = datetime.now(timezone.utc)
    spoofed_event = ControlLoopEvent(
        event_id=f"ccmp-spoof-{uuid4().hex[:12]}",
        tenant_id=tenant_a,
        event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
        aggregate_id=plan_a.plan_id,
        priority=EventPriority.HIGH,
        timestamp=now,
        payload={
            "plan_id": plan_a.plan_id,
            "tenant_id": tenant_b,  # Mismatched payload tenant
            "rollout_id": approved_a.cluster_statuses["cluster-stage-alpha"].rollout_id,
            "plan_fingerprint": agg_a.plan_fingerprint,
        },
    )
    queue.enqueue(spoofed_event)

    # Worker processes event
    processed = worker.run_once()
    assert processed is True

    # Invariant: Plan A remains intact in wave 0
    unchanged_agg = mc_coord.get_multi_cluster_rollout(plan_a.plan_id, tenant_a)
    assert unchanged_agg.active_cluster_index == 0

    # Cross-tenant query by Tenant B returns None
    assert mc_coord.get_multi_cluster_rollout(plan_a.plan_id, tenant_b) is None


def test_terminal_plan_event_is_safe_noop(staging_env):
    """
    Terminal state guard: Arrival of completion events for already completed
    or aborted plans are safely discarded as no-ops without modifying state.
    """
    env = staging_env
    tenant_id = env["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = env["mc_coordinator"]
    repo: PostgresCanaryRolloutRepository = env["rollout_repo"]
    queue: PostgresOperationalWorkQueue = env["work_queue"]
    worker: ControlLoopWorker = env["worker"]

    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="terminal-workload",
        target_image="term:v1.0",
        stable_image="term:v0.9",
        clusters=["cluster-stage-alpha"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        namespace="staging",
        environment="staging",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    approved_agg = mc_coord.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="sec-admin",
        tenant_id=tenant_id,
    )
    alpha_id = approved_agg.cluster_statuses["cluster-stage-alpha"].rollout_id
    approved_agg.state = MultiClusterRolloutState.COMPLETED
    _drain_staging_queue(queue, tenant_id)

    # Deliver delayed completion event for terminal plan
    now = datetime.now(timezone.utc)
    event = ControlLoopEvent(
        event_id=f"ccmp-term-{uuid4().hex[:12]}",
        tenant_id=tenant_id,
        event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
        aggregate_id=plan.plan_id,
        priority=EventPriority.HIGH,
        timestamp=now,
        payload={
            "plan_id": plan.plan_id,
            "tenant_id": tenant_id,
            "rollout_id": alpha_id,
            "plan_fingerprint": agg.plan_fingerprint,
        },
    )
    queue.enqueue(event)

    # Worker processes event
    processed = worker.run_once()
    assert processed is True

    # Invariant: Aggregate remains COMPLETED, no additional child rollouts
    assert len(repo.list_rollouts(tenant_id=tenant_id)) == 1


# =============================================================================
# STEP 4: External-Action Safety & Race Investigation
# =============================================================================


def test_external_action_fencing_race_and_stale_owner_rejection(staging_env):
    """
    Specifically validates the reported race:
    1. Worker A acquires lease for operation key with fencing token N (e.g. token=1).
    2. Worker A validates lease, then pauses past TTL.
    3. Worker B reclaims the expired lease with monotonic token N+1 (token=2) and commits.
    4. Worker A resumes and attempts to commit result with stale token N.
    5. PostgreSQL conditional row update rejects Worker A with StaleFencingTokenError.
    """
    env = staging_env
    tenant_id = env["tenant_id"]
    store: PostgresIdempotencyStore = env["idempotency_store"]

    op_key = f"mc-lease-race-{uuid4().hex[:8]}"
    worker_a = "worker-a-stalled"
    worker_b = "worker-b-active"

    # 1. Worker A acquires lease
    res_a = store.acquire_lease(
        op_key,
        tenant_id=tenant_id,
        owner_id=worker_a,
        ttl_seconds=1,  # Short TTL for race simulation
        action_type="reconciliation",
        task_id="task-race-1",
    )
    assert res_a.status == LeaseAcquisitionStatus.ACQUIRED
    token_a = res_a.fencing_token
    assert token_a == 1

    # 2. Worker A experiences pause exceeding TTL
    time.sleep(1.1)

    # 3. Worker B reclaims expired lease
    res_b = store.acquire_lease(
        op_key,
        tenant_id=tenant_id,
        owner_id=worker_b,
        ttl_seconds=60,
        action_type="reconciliation",
        task_id="task-race-1",
    )
    assert res_b.status == LeaseAcquisitionStatus.ACQUIRED
    token_b = res_b.fencing_token
    assert token_b > token_a

    # Worker B completes and commits result
    result_b = ExecutionResult(
        task_id="task-race-1",
        action_id="act-race-1",
        status=ExecutionStatus.SUCCEEDED,
        message="Worker B executed safely",
    )
    store.commit_result(
        op_key,
        result_b,
        tenant_id=tenant_id,
        owner_id=worker_b,
        fencing_token=token_b,
    )

    # 4. Worker A resumes and attempts to commit stale result with token_a
    result_a = ExecutionResult(
        task_id="task-race-1",
        action_id="act-race-1",
        status=ExecutionStatus.SUCCEEDED,
        message="Worker A stale write",
    )
    with pytest.raises(StaleFencingTokenError, match="no longer held by owner"):
        store.commit_result(
            op_key,
            result_a,
            tenant_id=tenant_id,
            owner_id=worker_a,
            fencing_token=token_a,
        )

    # Invariant: Stored result remains Worker B's result
    final_lease = store.get_lease(op_key, tenant_id=tenant_id)
    assert final_lease is not None
    assert final_lease.fencing_token == token_b
    assert final_lease.result.message == "Worker B executed safely"


def test_external_action_idempotency_deduplication(staging_env):
    """
    Verifies ExecutionController idempotency enforcement:
    - Retrying identical action returns cached result without invoking executor.
    - Sending conflicting payload with identical idempotency key raises ConflictingIdempotencyPayloadError.
    """
    env = staging_env
    tenant_id = env["tenant_id"]
    controller: ExecutionController = env["exec_controller"]
    task_repo: PostgresTaskRepository = env["task_repo"]

    # Register task for execution in EXECUTING state
    task_id = f"task-idemp-{uuid4().hex[:6]}"
    task = Task(
        task_id=task_id,
        tenant_id=tenant_id,
        user_id=str(uuid4()),
        title="Idempotency Test Task",
        category="deployment",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    action = DeploymentAction(
        action_id=f"act-idemp-{uuid4().hex[:6]}",
        tenant_id=tenant_id,
        task_id=task_id,
        idempotency_key=f"idemp-test-{uuid4().hex[:6]}",
        workload_name="nginx",
        image_repository="nginx",
        image_tag="1.25.3",
        namespace="development",
        cluster="minikube",
        replicas=1,
        requested_by=uuid4(),
    )

    pdec = PolicyDecision(
        decision=PolicyDecisionType.ALLOW,
        reasons=["Policy verified safe for staging test."],
        policy="staging-test-policy",
    )

    req = ExecutionRequest(
        request_id=f"req-1-{uuid4().hex[:6]}",
        task_id=task_id,
        tenant_id=tenant_id,
        action=action,
        policy_decision=pdec,
    )

    # First execution attempt succeeds
    res1 = controller.execute(req)
    assert res1.status == ExecutionStatus.SUCCEEDED

    # Second execution attempt with identical payload: returns cached result without re-executing
    req2 = ExecutionRequest(
        request_id=f"req-2-{uuid4().hex[:6]}",
        task_id=task_id,
        tenant_id=tenant_id,
        action=action,
        policy_decision=pdec,
    )
    res2 = controller.execute(req2)
    assert res2.status == res1.status
    assert res2.message == res1.message

    # Attempt execution with same idempotency key but conflicting payload (different image_tag)
    conflicting_action = action.model_copy(update={"image_tag": "1.26.0"})
    req_conflict = ExecutionRequest(
        request_id=f"req-3-{uuid4().hex[:6]}",
        task_id=task_id,
        tenant_id=tenant_id,
        action=conflicting_action,
        policy_decision=pdec,
    )
    with pytest.raises(ConflictingIdempotencyPayloadError, match="conflicting action payload"):
        controller.execute(req_conflict)


def test_external_action_ambiguous_timeout_and_reconciliation(staging_env):
    """
    Verifies that when a reclaimed lease has fencing_token > 1,
    ExecutionController invokes _reconcile_uncertain_execution before retrying mutation.
    """
    env = staging_env
    tenant_id = env["tenant_id"]
    controller: ExecutionController = env["exec_controller"]
    store: PostgresIdempotencyStore = env["idempotency_store"]
    task_repo: PostgresTaskRepository = env["task_repo"]

    task_id = f"task-ambig-{uuid4().hex[:6]}"
    task = Task(
        task_id=task_id,
        tenant_id=tenant_id,
        user_id=str(uuid4()),
        title="Ambiguous Timeout Task",
        category="deployment",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    idemp_key = f"idemp-ambig-{uuid4().hex[:6]}"
    action = DeploymentAction(
        action_id=f"act-ambig-{uuid4().hex[:6]}",
        tenant_id=tenant_id,
        task_id=task_id,
        idempotency_key=idemp_key,
        workload_name="nginx",
        image_repository="nginx",
        image_tag="1.25.3",
        namespace="development",
        cluster="minikube",
        replicas=1,
        requested_by=uuid4(),
    )

    pdec = PolicyDecision(
        decision=PolicyDecisionType.ALLOW,
        reasons=["Policy verified safe."],
        policy="staging-test-policy",
    )

    req = ExecutionRequest(
        request_id=f"req-ambig-{uuid4().hex[:6]}",
        task_id=task_id,
        tenant_id=tenant_id,
        action=action,
        policy_decision=pdec,
    )

    # Pre-create lease with token 1 that expires
    lookup_key = controller._build_idempotency_key(req)
    store.acquire_lease(
        lookup_key,
        tenant_id=tenant_id,
        owner_id="worker-crashed",
        ttl_seconds=1,
        action_type=action.action_type.value,
        task_id=task_id,
    )
    time.sleep(1.1)  # Expire lease

    # Mock inspect_action_state on executor to simulate infrastructure inspection
    expected_reconciled = ExecutionResult(
        task_id=task_id,
        action_id=action.action_id,
        status=ExecutionStatus.SUCCEEDED,
        message="Reconciled from cluster state: deployment already exists",
    )
    env["executor"].inspect_action_state = MagicMock(return_value=expected_reconciled)

    # Controller executes: reclaims lease with token 2, discovers token > 1,
    # reconciles uncertain state, and commits without re-executing
    res = controller.execute(req)
    assert res.status == ExecutionStatus.SUCCEEDED
    assert "Reconciled from cluster state" in res.message
    env["executor"].inspect_action_state.assert_called_once()


def test_default_deny_live_canary_actuation_strictly_preserved(staging_env):
    """
    Confirms that allow_live_canary_actuation remains False in default configuration,
    and any live mutation is blocked at the KubernetesExecutor boundary.
    """
    executor: KubernetesExecutor = staging_env["executor"]
    assert executor._allow_live_canary_actuation is False

    action = DeployCanaryAction(
        action_id=f"act-deny-{uuid4().hex[:6]}",
        tenant_id=staging_env["tenant_id"],
        task_id="task-deny",
        idempotency_key="idemp-deny",
        workload_name="nginx",
        canary_workload_name="nginx-canary",
        image_repository="nginx",
        image_tag="1.25.3",
        namespace="jarvis-test",
        cluster="minikube",
        replicas=1,
        requested_by=uuid4(),
    )

    result = executor.execute(action)
    assert result.status == ExecutionStatus.FAILED
    assert "Live canary infrastructure actuation is blocked by default-deny safety gate" in result.message
