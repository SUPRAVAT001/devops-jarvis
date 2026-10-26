"""
Unit Tests for Multi-Cluster Background Supervision and Reconciliation.

Verifies:
1. Active multi-cluster rollout discovery.
2. Sequential progression after successful observation.
3. No progression before the required observation period (dwell respected).
4. Coordinated progression when all required clusters are ready.
5. Coordinated no progression when one cluster is still observing.
6. Sequential failure prevents subsequent waves from starting (blast-radius containment).
7. Coordinated failure initiates governed recovery for active peers.
8. Repeated reconciliation does not duplicate actions (idempotency).
9. Interrupted aggregate reconstruction after worker restart.
10. Tenant isolation during discovery and reconciliation.
11. Terminal aggregates are not needlessly reprocessed.
12. Transient repository errors fail safely (fail-closed, no false success).
13. Existing single-cluster reconciliation remains unchanged.
14. Production actuation remains disabled by default.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4
import pytest
from sqlalchemy.exc import OperationalError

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
    InMemoryTelemetrySourceAdapter,
)
from jarvis.control_loop.events import ControlLoopEvent, ControlLoopEventType
from jarvis.control_loop.metrics import ControlLoopMetrics
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.control_loop.reconciliation import WorkflowReconciliationService
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.domain.actions import ConfigureTrafficRoutingAction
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
from jarvis.domain.reconciliation import (
    ReconciliationCandidateType,
    ReconciliationOutcome,
)
from jarvis.execution.postgres_idempotency import (
    LeaseAcquisitionStatus,
    PostgresIdempotencyStore,
)


class MockRoutingAdapter(TrafficRoutingAdapter):
    @property
    def provider_name(self) -> str:
        return "NginxIngressCanaryAdapter"

    def get_capability(self, context: RoutingContext) -> RoutingCapability:
        return RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING

    def validate_preflight(self, context: RoutingContext) -> PreflightValidationResult:
        return PreflightValidationResult(
            is_valid=True,
            capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
            provider_name=self.provider_name,
        )

    def build_routing_action(
        self,
        context: RoutingContext,
        target_weight: float,
        *,
        task_id: str | None = None,
        idempotency_key: str | None = None,
        requested_by: Any = None,
    ) -> ConfigureTrafficRoutingAction:
        return ConfigureTrafficRoutingAction(
            action_id=f"act-{uuid4().hex[:8]}",
            tenant_id=context.tenant_id,
            task_id=task_id or f"tsk-{uuid4().hex[:8]}",
            idempotency_key=idempotency_key or f"idemp-{uuid4().hex[:8]}",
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
        return self.verify_routing(context, desired_weight)

    def teardown_routing(self, context: RoutingContext) -> RoutingVerificationResult:
        return RoutingVerificationResult(
            status=RoutingVerificationStatus.VERIFIED,
            provider_name=self.provider_name,
            requested_weight=0.0,
            verified_weight=0.0,
            is_approximation=False,
        )


class MockClusterRepository:
    def __init__(self, clusters: list[Cluster] | None = None) -> None:
        self.clusters: dict[str, Cluster] = {c.name: c for c in clusters or []}

    def get(self, cluster_id: str, tenant_id: str) -> Cluster | None:
        for c in self.clusters.values():
            if c.cluster_id == cluster_id and c.tenant_id == tenant_id:
                return c
        return None

    def get_by_name(self, name: str, tenant_id: str) -> Cluster | None:
        c = self.clusters.get(name)
        if c and c.tenant_id == tenant_id:
            return c
        return None


@pytest.fixture
def repo():
    return PostgresCanaryRolloutRepository()


@pytest.fixture
def test_tenant():
    return f"tenant-mc-recon-{uuid4().hex[:8]}"


@pytest.fixture
def cluster_repo(test_tenant):
    c1 = Cluster(
        cluster_id=f"c1-{uuid4().hex[:6]}",
        tenant_id=test_tenant,
        name="cluster-west",
        environment="production",
        region="us-west-1",
        endpoint_ref="context://us-west-1",
        credential_ref="vault://secret/k8s/west",
        enabled=True,
    )
    c2 = Cluster(
        cluster_id=f"c2-{uuid4().hex[:6]}",
        tenant_id=test_tenant,
        name="cluster-east",
        environment="production",
        region="us-east-1",
        endpoint_ref="context://us-east-1",
        credential_ref="vault://secret/k8s/east",
        enabled=True,
    )
    return MockClusterRepository([c1, c2])


@pytest.fixture
def coordinator_setup(repo):
    registry = RoutingAdapterRegistry()
    registry.register(MockRoutingAdapter())

    state_machine = RolloutStateMachine()
    telemetry_adapter = InMemoryTelemetrySourceAdapter()
    telemetry_collector = CanaryTelemetryCollector(source_adapter=telemetry_adapter)
    evaluator = CanaryEvaluator()

    single_coordinator = CanaryRolloutCoordinator(
        rollout_repo=repo,
        state_machine=state_machine,
        routing_registry=registry,
        telemetry_collector=telemetry_collector,
        evaluator=evaluator,
    )
    return single_coordinator, state_machine, telemetry_collector, evaluator


@pytest.fixture
def mc_setup(test_tenant, cluster_repo, coordinator_setup, repo):
    single_coordinator, _, _, _ = coordinator_setup
    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )
    store = PostgresIdempotencyStore()
    queue = PostgresOperationalWorkQueue()
    metrics = ControlLoopMetrics()

    recon_svc = WorkflowReconciliationService(
        idempotency_store=store,
        queue=queue,
        canary_repo=repo,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=mc_coord,
        metrics_registry=metrics,
    )
    return mc_coord, single_coordinator, recon_svc, queue


def test_1_active_multi_cluster_rollout_discovery(test_tenant, mc_setup):
    """Active multi-cluster rollouts are discovered while terminal rollouts are ignored."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="api-gateway",
        target_image="api-gateway:v2.0",
        stable_image="api-gateway:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)

    active_plans = mc_coord.discover_active_plans(tenant_id=test_tenant)
    assert len(active_plans) >= 1
    assert any(p[0] == plan.plan_id for p in active_plans)

    # Reconciler discovers and processes it
    records = recon_svc.reconcile_multi_cluster_rollouts(tenant_id=test_tenant)
    assert len(records) >= 1
    assert records[0].candidate_id == plan.plan_id
    assert records[0].candidate_type == ReconciliationCandidateType.MULTI_CLUSTER_ROLLOUT


def test_2_sequential_progression_after_successful_observation(test_tenant, mc_setup, repo):
    """Sequential rollout advances to the next cluster wave once the active cluster completes."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="payment-svc",
        target_image="payment-svc:v2.0",
        stable_image="payment-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.active_cluster_index == 0
    w_status = agg.cluster_statuses["cluster-west"]
    assert w_status.rollout_id is not None

    # Simulate cluster-west completing successfully
    ro = repo.get_rollout(w_status.rollout_id, test_tenant)
    ro.current_state = RolloutState.COMPLETED
    ro.current_stage = RolloutStage.STAGE_4_FULL_PROMOTION
    repo.save_rollout(ro)

    # Periodic reconciliation tick runs
    rec = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec.outcome == ReconciliationOutcome.RESUME_SAFE
    assert "advanced to next cluster wave" in rec.action_taken

    # Verify cluster-east has been launched
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.active_cluster_index == 1
    e_status = updated_agg.cluster_statuses["cluster-east"]
    assert e_status.rollout_id is not None
    assert e_status.state in (RolloutState.CREATED, RolloutState.STAGE_OBSERVING)


def test_3_no_progression_before_required_observation_period(test_tenant, mc_setup, repo):
    """Reconciliation respects observation dwell period and defers action without busy polling."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="order-svc",
        target_image="order-svc:v2.0",
        stable_image="order-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_status = agg.cluster_statuses["cluster-west"]

    # Active cluster is observing
    ro = repo.get_rollout(w_status.rollout_id, test_tenant)
    ro.current_state = RolloutState.STAGE_OBSERVING
    repo.save_rollout(ro)

    rec = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec.outcome == ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY
    assert "actively observing" in rec.action_taken

    # Ensure no advancement occurred
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.active_cluster_index == 0
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is None


def test_4_coordinated_progression_when_all_required_clusters_ready(test_tenant, mc_setup, repo):
    """Coordinated progression advances all clusters in lockstep only when all are eligible."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="checkout-svc",
        target_image="checkout-svc:v2.0",
        stable_image="checkout-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.COORDINATED,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    e_ro_id = agg.cluster_statuses["cluster-east"].rollout_id

    # Mark both as ELIGIBLE_PROGRESSION
    w_ro = repo.get_rollout(w_ro_id, test_tenant)
    w_ro.current_state = RolloutState.ELIGIBLE_PROGRESSION
    repo.save_rollout(w_ro)

    e_ro = repo.get_rollout(e_ro_id, test_tenant)
    e_ro.current_state = RolloutState.ELIGIBLE_PROGRESSION
    repo.save_rollout(e_ro)

    rec = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec.outcome == ReconciliationOutcome.RESUME_SAFE
    assert "advanced in lockstep" in rec.action_taken

    # Both clusters advanced to Stage 2 (25%)
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.cluster_statuses["cluster-west"].current_stage == RolloutStage.STAGE_2_CANARY_25
    assert updated_agg.cluster_statuses["cluster-east"].current_stage == RolloutStage.STAGE_2_CANARY_25


def test_5_coordinated_no_progression_when_one_cluster_still_observing(test_tenant, mc_setup, repo):
    """In coordinated strategy, one eligible cluster waits for peers still observing."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="cart-svc",
        target_image="cart-svc:v2.0",
        stable_image="cart-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.COORDINATED,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    e_ro_id = agg.cluster_statuses["cluster-east"].rollout_id

    # cluster-west is eligible, but cluster-east is still observing
    w_ro = repo.get_rollout(w_ro_id, test_tenant)
    w_ro.current_state = RolloutState.ELIGIBLE_PROGRESSION
    repo.save_rollout(w_ro)

    e_ro = repo.get_rollout(e_ro_id, test_tenant)
    e_ro.current_state = RolloutState.STAGE_OBSERVING
    repo.save_rollout(e_ro)

    rec = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec.outcome == ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY
    assert "respecting observation dwell periods" in rec.action_taken

    # Ensure neither advanced
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.cluster_statuses["cluster-west"].current_stage == RolloutStage.STAGE_1_CANARY_10
    assert updated_agg.cluster_statuses["cluster-east"].current_stage == RolloutStage.STAGE_1_CANARY_10


def test_6_sequential_failure_prevents_subsequent_waves(test_tenant, mc_setup, repo):
    """Sequential failure in active cluster halts rollout and prevents subsequent waves."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="auth-svc",
        target_image="auth-svc:v2.0",
        stable_image="auth-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id

    # Simulate cluster-west failing
    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.ABORTED
    repo.save_rollout(ro)

    rec = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert "halted progression and contained blast radius" in rec.action_taken

    # Aggregate marked PARTIAL_FAILURE_ABORTED and cluster-east is never created
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.state == MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is None


def test_7_coordinated_failure_initiates_governed_recovery_for_active_peers(test_tenant, mc_setup, repo):
    """Coordinated failure in one cluster triggers governed abort and recovery across peers."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="inventory-svc",
        target_image="inventory-svc:v2.0",
        stable_image="inventory-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.COORDINATED,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    e_ro_id = agg.cluster_statuses["cluster-east"].rollout_id

    # Simulate cluster-west aborting due to severe metric degradation
    w_ro = repo.get_rollout(w_ro_id, test_tenant)
    w_ro.current_state = RolloutState.ABORTED
    repo.save_rollout(w_ro)

    rec = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert "triggered coordinated abort" in rec.action_taken

    # Verify cluster-east received abort signal and aggregate halted
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.state == MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED
    assert updated_agg.cluster_statuses["cluster-east"].state in (
        RolloutState.ABORT_INITIATED,
        RolloutState.RECOVERING,
        RolloutState.ABORTED,
    )


def test_8_repeated_reconciliation_does_not_duplicate_actions(test_tenant, mc_setup, repo):
    """Repeated reconciliation cycles on an unchanged aggregate are strictly idempotent."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="search-svc",
        target_image="search-svc:v2.0",
        stable_image="search-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id

    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.STAGE_OBSERVING
    repo.save_rollout(ro)

    rec1 = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    rec2 = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)

    assert rec1.outcome == ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY
    assert rec2.outcome == ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY
    assert mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant).cluster_statuses["cluster-east"].rollout_id is None


def test_9_interrupted_aggregate_reconstruction_after_worker_restart(test_tenant, cluster_repo, coordinator_setup, repo):
    """Aggregate state and plan are reconstructed from persisted child rollouts after worker restart."""
    single_coordinator, _, _, _ = coordinator_setup

    # Coordinator 1 creates rollout
    mc_coord_1 = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )
    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="billing-svc",
        target_image="billing-svc:v2.0",
        stable_image="billing-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg_1 = mc_coord_1.create_multi_cluster_rollout(plan)
    w_ro_id = agg_1.cluster_statuses["cluster-west"].rollout_id

    # Simulate cluster-west completing before worker crash
    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.COMPLETED
    repo.save_rollout(ro)

    # SIMULATE WORKER RESTART: Brand new coordinator and reconciliation service with empty memory
    mc_coord_2 = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )
    assert plan.plan_id not in mc_coord_2._aggregates
    assert plan.plan_id not in mc_coord_2._plans

    recon_svc_2 = WorkflowReconciliationService(
        canary_repo=repo,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=mc_coord_2,
    )

    # Startup reconciliation discovers and reconstructs
    records = recon_svc_2.reconcile_multi_cluster_rollouts(tenant_id=test_tenant)
    assert len(records) >= 1
    assert records[0].candidate_id == plan.plan_id
    assert records[0].outcome == ReconciliationOutcome.RESUME_SAFE

    # Verified: Cluster 2 was created by the restarted worker!
    recovered_agg = mc_coord_2.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert recovered_agg is not None
    assert recovered_agg.cluster_statuses["cluster-east"].rollout_id is not None


def test_10_tenant_isolation_during_discovery_and_reconciliation(cluster_repo, coordinator_setup, repo):
    """Multi-cluster discovery and reconciliation enforce strict tenant isolation boundaries."""
    single_coordinator, _, _, _ = coordinator_setup
    tenant_a = f"tenant-a-{uuid4().hex[:6]}"
    tenant_b = f"tenant-b-{uuid4().hex[:6]}"

    c_a = Cluster(
        cluster_id=f"ca-{uuid4().hex[:6]}",
        tenant_id=tenant_a,
        name="cluster-west",
        environment="production",
        region="us-west-1",
        endpoint_ref="context://us-west-1",
        credential_ref="vault://secret/k8s/west",
        enabled=True,
    )
    cluster_repo_a = MockClusterRepository([c_a])
    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo_a,
        rollout_repo=repo,
    )
    recon_svc = WorkflowReconciliationService(
        canary_repo=repo,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=mc_coord,
    )

    plan_a = MultiClusterCanaryPlan(
        tenant_id=tenant_a,
        workload_name="service-a",
        target_image="service-a:v1",
        stable_image="service-a:v0",
        clusters=["cluster-west"],
        environment="production",
    )
    mc_coord.create_multi_cluster_rollout(plan_a)

    # Tenant B reconciliation cannot see Tenant A plan
    active_b = mc_coord.discover_active_plans(tenant_id=tenant_b)
    assert not any(p[0] == plan_a.plan_id for p in active_b)

    rec_cross = recon_svc.reconcile_multi_cluster_rollout(plan_a.plan_id, tenant_id=tenant_b)
    assert rec_cross.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert "tenant isolation denied access" in rec_cross.action_taken


def test_11_terminal_aggregates_are_not_needlessly_reprocessed(test_tenant, mc_setup, repo):
    """Terminal aggregates return ALREADY_COMPLETED and avoid redundant mutations."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="metrics-svc",
        target_image="metrics-svc:v2.0",
        stable_image="metrics-svc:v1.0",
        clusters=["cluster-west"],
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    ro_id = agg.cluster_statuses["cluster-west"].rollout_id

    ro = repo.get_rollout(ro_id, test_tenant)
    ro.current_state = RolloutState.COMPLETED
    repo.save_rollout(ro)

    # First cycle marks completed
    recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)

    # Second cycle on terminal aggregate
    rec = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec.outcome == ReconciliationOutcome.ALREADY_COMPLETED
    assert "terminal state" in rec.action_taken


def test_12_transient_repository_errors_fail_safely(test_tenant, mc_setup):
    """Transient database errors fail safely with FAILED_INTERVENTION_REQUIRED without declaring success."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup

    mock_coord = MagicMock()
    mock_coord.get_multi_cluster_rollout.side_effect = OperationalError("connection refused", {}, None)

    recon_svc_err = WorkflowReconciliationService(
        multi_cluster_coordinator=mock_coord,
    )

    rec = recon_svc_err.reconcile_multi_cluster_rollout("plan-err", test_tenant)
    assert rec.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert "Transient database error" in rec.action_taken


def test_13_existing_single_cluster_reconciliation_remains_unchanged(test_tenant, coordinator_setup, repo):
    """Standard single-cluster rollout reconciliation continues to operate identically."""
    single_coordinator, _, _, _ = coordinator_setup
    store = PostgresIdempotencyStore()
    queue = PostgresOperationalWorkQueue()

    recon_svc = WorkflowReconciliationService(
        idempotency_store=store,
        queue=queue,
        canary_repo=repo,
        canary_coordinator=single_coordinator,
    )

    ro = single_coordinator.create_rollout(
        tenant_id=test_tenant,
        workload_name="legacy-app",
        target_image="legacy-app:v2",
        stable_image="legacy-app:v1",
        namespace="default",
        cluster="cluster-west",
        environment="production",
    )
    ro.current_state = RolloutState.STAGE_OBSERVING
    repo.save_rollout(ro)

    # 1. When observation event is active in queue, outcome is WAIT_FOR_LEASE_EXPIRY
    rec1 = recon_svc.reconcile_rollout(ro)
    assert rec1.outcome == ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY
    assert "Active observation event already present" in rec1.action_taken

    # 2. When observation event is missing, re-enqueues and outcome is RESUME_SAFE
    from sqlalchemy import text
    from jarvis.db.session import SessionLocal
    with SessionLocal() as session:
        session.execute(text("DELETE FROM control_loop_events WHERE aggregate_id = :agg_id"), {"agg_id": ro.rollout_id})
        session.commit()

    rec2 = recon_svc.reconcile_rollout(ro)
    assert rec2.candidate_type == ReconciliationCandidateType.CANARY_ROLLOUT
    assert rec2.outcome == ReconciliationOutcome.RESUME_SAFE
    assert "Re-enqueued missing CANARY_OBSERVATION_SCHEDULED" in rec2.action_taken


def test_14_production_actuation_disabled_by_default():
    """Live actuation remains disabled by default on the actuator."""
    from jarvis.execution.kubernetes_executor import KubernetesExecutor
    executor = KubernetesExecutor(rollback_state_store=MagicMock())
    assert executor._allow_live_canary_actuation is False


def test_15_worker_periodic_reconciliation_tick_supervises_multi_cluster(test_tenant, cluster_repo, coordinator_setup, repo):
    """ControlLoopWorker.run_reconciliation_tick directly exercises multi-cluster reconciliation."""
    single_coordinator, _, _, _ = coordinator_setup
    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )
    worker = ControlLoopWorker(
        tenant_id=test_tenant,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=mc_coord,
    )
    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="worker-svc",
        target_image="worker-svc:v2.0",
        stable_image="worker-svc:v1.0",
        clusters=["cluster-west"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    ro = repo.get_rollout(ro_id, test_tenant)
    ro.current_state = RolloutState.STAGE_OBSERVING
    repo.save_rollout(ro)

    # Worker executes periodic tick
    summary = worker.run_reconciliation_tick()
    assert summary is not None
    mc_records = [r for r in summary.records if r.candidate_type == ReconciliationCandidateType.MULTI_CLUSTER_ROLLOUT]
    assert len(mc_records) >= 1
    assert mc_records[0].candidate_id == plan.plan_id
    assert mc_records[0].outcome == ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY


def test_16_concurrent_reconciliation_attempts_blocked_by_lease(test_tenant, mc_setup, repo):
    """When a worker holds an active lease, a second concurrent reconciliation attempt defers."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup
    store = recon_svc._idempotency_store

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="concur-svc",
        target_image="concur-svc:v2.0",
        stable_image="concur-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id

    # Simulate Worker 1 acquiring the lease in PostgreSQL
    lease_key = f"mc-plan-recon-{plan.plan_id}"
    lease_res = store.acquire_lease(
        lease_key,
        tenant_id=test_tenant,
        owner_id="worker-1",
        ttl_seconds=60,
        action_type="multi_cluster_reconciliation",
        task_id=plan.plan_id,
    )
    assert lease_res.status == LeaseAcquisitionStatus.ACQUIRED

    # Worker 2 attempts reconciliation while lease is active
    rec2 = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec2.outcome == ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY
    assert "currently held by another active worker" in rec2.action_taken
    assert rec2.details["owner_id"] == "worker-1"

    # Verify no advancement occurred from Worker 2
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.active_cluster_index == 0
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is None


def test_17_independent_worker_store_instances_contending(test_tenant, cluster_repo, coordinator_setup, repo):
    """Two independent worker/store instances contending for the same plan across processes synchronize safely."""
    single_coordinator, _, _, _ = coordinator_setup

    # Worker Process 1 components
    mc_coord_1 = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )
    store_1 = PostgresIdempotencyStore()
    recon_svc_1 = WorkflowReconciliationService(
        idempotency_store=store_1,
        canary_repo=repo,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=mc_coord_1,
    )

    # Worker Process 2 components (simulating independent process connected to same Postgres)
    mc_coord_2 = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )
    store_2 = PostgresIdempotencyStore()
    recon_svc_2 = WorkflowReconciliationService(
        idempotency_store=store_2,
        canary_repo=repo,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=mc_coord_2,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="cross-proc-svc",
        target_image="cross-proc-svc:v2.0",
        stable_image="cross-proc-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord_1.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id

    # Cluster-west completes
    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.COMPLETED
    repo.save_rollout(ro)

    # Worker Process 1 acquires lease
    lease_key = f"mc-plan-recon-{plan.plan_id}"
    lease_res_1 = store_1.acquire_lease(
        lease_key,
        tenant_id=test_tenant,
        owner_id="worker-process-1",
        ttl_seconds=60,
        action_type="multi_cluster_reconciliation",
        task_id=plan.plan_id,
    )
    assert lease_res_1.status == LeaseAcquisitionStatus.ACQUIRED

    # Worker Process 2 attempts reconciliation concurrently
    rec_2 = recon_svc_2.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec_2.outcome == ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY
    assert "currently held by another active worker" in rec_2.action_taken

    # Worker 1 completes progression and releases lease
    store_1.release_lease(
        lease_key,
        tenant_id=test_tenant,
        owner_id="worker-process-1",
        fencing_token=lease_res_1.fencing_token,
    )

    # Worker 2 now succeeds in reconciling the next cycle without error
    rec_2_retry = recon_svc_2.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec_2_retry.outcome == ReconciliationOutcome.RESUME_SAFE


def test_18_lease_acquisition_database_failure_fails_safely(test_tenant, mc_setup):
    """Database failure during lease acquisition fails closed with FAILED_INTERVENTION_REQUIRED."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup

    mock_store = MagicMock()
    mock_store.acquire_lease.side_effect = OperationalError("connection timeout", {}, None)

    recon_svc_err = WorkflowReconciliationService(
        idempotency_store=mock_store,
        multi_cluster_coordinator=mc_coord,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="lease-err-svc",
        target_image="lease-err-svc:v2.0",
        stable_image="lease-err-svc:v1.0",
        clusters=["cluster-west"],
        environment="production",
    )
    mc_coord.create_multi_cluster_rollout(plan)

    rec = recon_svc_err.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert "Transient database error" in rec.action_taken or "Failed to acquire reconciliation lease" in rec.action_taken


def test_19_lease_expiry_and_safe_reacquisition_with_incremented_fencing_token(test_tenant, mc_setup, repo):
    """An expired lease is reclaimed safely by another worker with an incremented fencing token."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup
    store = recon_svc._idempotency_store

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="reclaim-svc",
        target_image="reclaim-svc:v2.0",
        stable_image="reclaim-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    mc_coord.create_multi_cluster_rollout(plan)
    lease_key = f"mc-plan-recon-{plan.plan_id}"

    # Worker 1 acquires lease
    res1 = store.acquire_lease(
        lease_key,
        tenant_id=test_tenant,
        owner_id="worker-crash",
        ttl_seconds=1,
        action_type="multi_cluster_reconciliation",
        task_id=plan.plan_id,
    )
    assert res1.fencing_token == 1

    # Simulate lease expiry in PostgreSQL
    from jarvis.db.session import SessionLocal
    from jarvis.db.models import IdempotencyRecordModel
    from sqlalchemy import update as sql_update

    past = datetime.now(timezone.utc) - timedelta(seconds=10)
    with SessionLocal() as session:
        session.execute(
            sql_update(IdempotencyRecordModel)
            .where(
                IdempotencyRecordModel.tenant_id == test_tenant,
                IdempotencyRecordModel.idempotency_key == lease_key,
            )
            .values(lease_expires_at=past)
        )
        session.commit()

    # Worker 2 acquires the expired lease
    res2 = store.acquire_lease(
        lease_key,
        tenant_id=test_tenant,
        owner_id="worker-reclaim",
        ttl_seconds=60,
        action_type="multi_cluster_reconciliation",
        task_id=plan.plan_id,
    )
    assert res2.status == LeaseAcquisitionStatus.ACQUIRED
    assert res2.fencing_token == 2  # Monotonically incremented!


def test_20_stale_owner_fenced_out_mutation_aborted(test_tenant, mc_setup, repo):
    """A stale worker whose lease was superseded cannot mutate and aborts progression."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup
    store = recon_svc._idempotency_store

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="stale-svc",
        target_image="stale-svc:v2.0",
        stable_image="stale-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id

    # Cluster-west completed
    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.COMPLETED
    repo.save_rollout(ro)

    lease_key = f"mc-plan-recon-{plan.plan_id}"

    # Worker 1 initially holds lease (token 1)
    res1 = store.acquire_lease(
        lease_key,
        tenant_id=test_tenant,
        owner_id="stale-worker-1",
        ttl_seconds=1,
        action_type="multi_cluster_reconciliation",
        task_id=plan.plan_id,
    )

    # Worker 2 supersedes it (reclaims with token 2)
    past = datetime.now(timezone.utc) - timedelta(seconds=10)
    from jarvis.db.session import SessionLocal
    from jarvis.db.models import IdempotencyRecordModel
    from sqlalchemy import update as sql_update

    with SessionLocal() as session:
        session.execute(
            sql_update(IdempotencyRecordModel)
            .where(
                IdempotencyRecordModel.tenant_id == test_tenant,
                IdempotencyRecordModel.idempotency_key == lease_key,
            )
            .values(lease_expires_at=past)
        )
        session.commit()

    res2 = store.acquire_lease(
        lease_key,
        tenant_id=test_tenant,
        owner_id="worker-2",
        ttl_seconds=60,
        action_type="multi_cluster_reconciliation",
        task_id=plan.plan_id,
    )
    assert res2.fencing_token == 2

    # Verify Worker 1 is rejected by _is_reconciliation_lease_valid
    is_valid = recon_svc._is_reconciliation_lease_valid(
        lease_key,
        tenant_id=test_tenant,
        owner_id="stale-worker-1",
        fencing_token=1,
    )
    assert is_valid is False


def test_21_reconciliation_exception_safely_releases_lease(test_tenant, mc_setup, repo):
    """An exception during reconciliation releases the lease so subsequent runs are not blocked."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup
    store = recon_svc._idempotency_store

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="exc-svc",
        target_image="exc-svc:v2.0",
        stable_image="exc-svc:v1.0",
        clusters=["cluster-west"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id

    # Active cluster completed so it tries progress
    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.COMPLETED
    repo.save_rollout(ro)

    # Mock progress_multi_cluster_rollout to raise an exception
    from unittest.mock import patch
    with patch.object(mc_coord, "progress_multi_cluster_rollout", side_effect=RuntimeError("transient cluster failure")):
        rec = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
        assert rec.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED

    # Lease was released in finally: block, so the next cycle can acquire it immediately!
    lease_key = f"mc-plan-recon-{plan.plan_id}"
    recheck_res = store.acquire_lease(
        lease_key,
        tenant_id=test_tenant,
        owner_id="next-reconciler",
        ttl_seconds=60,
        action_type="multi_cluster_reconciliation",
        task_id=plan.plan_id,
    )
    assert recheck_res.status == LeaseAcquisitionStatus.ACQUIRED


def test_22_awaiting_approval_reconciliation_never_actuates(test_tenant, cluster_repo, coordinator_setup, repo):
    """A plan awaiting human approval is never actuated by background reconciliation."""
    from jarvis.approval.repository import InMemoryApprovalRepository
    from jarvis.approval.service import ApprovalService
    from jarvis.risk.engine import RiskEngine

    single_coordinator, _, _, _ = coordinator_setup
    gated_mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
        risk_engine=RiskEngine(),
        approval_service=ApprovalService(repository=InMemoryApprovalRepository()),
    )
    store = PostgresIdempotencyStore()
    queue = PostgresOperationalWorkQueue()
    metrics = ControlLoopMetrics()

    recon_svc = WorkflowReconciliationService(
        idempotency_store=store,
        queue=queue,
        canary_repo=repo,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=gated_mc_coord,
        metrics_registry=metrics,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="gated-svc",
        target_image="gated-svc:v2.0",
        stable_image="gated-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = gated_mc_coord.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL

    # Reconciliation runs
    rec = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec.outcome == ReconciliationOutcome.AWAITING_SUPERVISION
    assert "awaiting governed human approval" in rec.action_taken

    # Ensure zero rollouts were actuated
    updated_agg = gated_mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.state == MultiClusterRolloutState.AWAITING_APPROVAL
    assert updated_agg.cluster_statuses["cluster-west"].rollout_id is None
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is None


def test_23_cross_tenant_reconciliation_denied_lease_isolation(cluster_repo, coordinator_setup, repo):
    """Reconciliation strictly isolates leases and plans across tenants."""
    single_coordinator, _, _, _ = coordinator_setup
    tenant_a = f"tenant-a-{uuid4().hex[:6]}"
    tenant_b = f"tenant-b-{uuid4().hex[:6]}"

    c_a = Cluster(
        cluster_id=f"ca-{uuid4().hex[:6]}",
        tenant_id=tenant_a,
        name="cluster-west",
        environment="production",
        region="us-west-1",
        endpoint_ref="context://us-west-1",
        credential_ref="vault://secret/k8s/west",
        enabled=True,
    )
    cluster_repo_a = MockClusterRepository([c_a])
    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo_a,
        rollout_repo=repo,
    )
    store = PostgresIdempotencyStore()
    recon_svc = WorkflowReconciliationService(
        idempotency_store=store,
        canary_repo=repo,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=mc_coord,
    )

    plan_a = MultiClusterCanaryPlan(
        tenant_id=tenant_a,
        workload_name="service-a",
        target_image="service-a:v1",
        stable_image="service-a:v0",
        clusters=["cluster-west"],
        environment="production",
    )
    mc_coord.create_multi_cluster_rollout(plan_a)

    # Tenant B reconciliation cannot access Tenant A plan
    rec_cross = recon_svc.reconcile_multi_cluster_rollout(plan_a.plan_id, tenant_id=tenant_b)
    assert rec_cross.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert "tenant isolation denied access" in rec_cross.action_taken

    # Tenant A's lease record in Postgres was untouched
    lease_a = store.get_lease(f"mc-plan-recon-{plan_a.plan_id}", tenant_id=tenant_a)
    assert lease_a is None or lease_a.tenant_id == tenant_a


def test_24_terminal_state_commits_lease_and_remains_idempotent(test_tenant, mc_setup, repo):
    """Completing a multi-cluster rollout commits the lease, ensuring terminal idempotency."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup
    store = recon_svc._idempotency_store

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="term-commit-svc",
        target_image="term-commit-svc:v2.0",
        stable_image="term-commit-svc:v1.0",
        clusters=["cluster-west"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    ro_id = agg.cluster_statuses["cluster-west"].rollout_id

    # Active cluster completed
    ro = repo.get_rollout(ro_id, test_tenant)
    ro.current_state = RolloutState.COMPLETED
    repo.save_rollout(ro)

    # First reconciliation cycle completes rollout and commits lease
    rec1 = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec1.outcome == ReconciliationOutcome.ALREADY_COMPLETED
    assert "completed canary rollout successfully" in rec1.action_taken

    # Second reconciliation cycle is strictly idempotent and returns ALREADY_COMPLETED
    rec2 = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec2.outcome == ReconciliationOutcome.ALREADY_COMPLETED
    assert "terminal state" in rec2.action_taken


def test_25_reconcile_leases_filters_multi_cluster_leases(test_tenant, mc_setup):
    """WorkflowReconciliationService.reconcile_leases filters out multi-cluster reconciliation leases."""
    mc_coord, single_coordinator, recon_svc, _ = mc_setup
    store = recon_svc._idempotency_store

    # Insert a multi-cluster lease into PostgresIdempotencyStore
    lease_key = f"mc-plan-recon-plan-test-filter-{uuid4().hex[:6]}"
    res = store.acquire_lease(
        lease_key,
        tenant_id=test_tenant,
        owner_id="worker-test",
        ttl_seconds=60,
        action_type="multi_cluster_reconciliation",
        task_id="plan-test",
    )
    assert res.status == LeaseAcquisitionStatus.ACQUIRED

    # reconcile_leases should ignore it and not include it as EXECUTION_LEASE
    records = recon_svc.reconcile_leases(tenant_id=test_tenant)
    mc_lease_records = [r for r in records if r.candidate_id == lease_key]
    assert len(mc_lease_records) == 0

    # Clean up
    store.release_lease(lease_key, tenant_id=test_tenant, owner_id="worker-test", fencing_token=res.fencing_token)
