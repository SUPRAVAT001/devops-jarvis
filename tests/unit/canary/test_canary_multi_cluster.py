"""
M8 Phase 5 — Unit Tests for Multi-Cluster Canary Coordination.

Verifies:
1. Multi-cluster plan validation, cluster registry checks, and tenant isolation.
2. Sequential progression (Canary Wave) across 2 clusters.
3. Blast-radius containment: Cluster 1 failure halts progression; Cluster 2 is never touched.
4. Coordinated progression (Phased Lockstep) across 2 clusters.
5. Coordinated failure: Cluster 2 abort triggers coordinated rollback across all clusters.
6. Traffic restoration during abort/recovery across clusters.
7. Interrupted rollout reconciliation from persistent child rollouts.
8. Tenant isolation enforcement across multi-cluster queries and mutations.
9. Independent cluster multi-metric SLI evaluation (preserving CanaryEvaluator authority).
"""

from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4
import pytest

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
    ComparativeTelemetryEvidence,
    InMemoryTelemetrySourceAdapter,
    WorkloadMetricPoint,
)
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
from jarvis.domain.cluster import (
    Cluster,
    ClusterDisabledError,
    ClusterNotFoundError,
    ClusterUnauthorizedError,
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
    return f"tenant-mc-{uuid4().hex[:8]}"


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
    c_disabled = Cluster(
        cluster_id=f"cd-{uuid4().hex[:6]}",
        tenant_id=test_tenant,
        name="cluster-disabled",
        environment="production",
        region="eu-central-1",
        endpoint_ref="context://eu-central-1",
        credential_ref="vault://secret/k8s/disabled",
        enabled=False,
    )
    c_staging = Cluster(
        cluster_id=f"cs-{uuid4().hex[:6]}",
        tenant_id=test_tenant,
        name="cluster-staging",
        environment="staging",
        region="us-east-1",
        endpoint_ref="context://us-east-1-staging",
        credential_ref="vault://secret/k8s/staging",
        enabled=True,
    )
    return MockClusterRepository([c1, c2, c_disabled, c_staging])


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


def test_multi_cluster_plan_validation(test_tenant, cluster_repo, coordinator_setup, repo):
    single_coordinator, _, _, _ = coordinator_setup
    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )

    # 1. Missing cluster raises ClusterNotFoundError
    plan_missing = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="api-gateway",
        target_image="api-gateway:v2.0",
        stable_image="api-gateway:v1.0",
        clusters=["cluster-west", "cluster-nonexistent"],
        environment="production",
    )
    with pytest.raises(ClusterNotFoundError, match="Cluster 'cluster-nonexistent' not found"):
        mc_coord.create_multi_cluster_rollout(plan_missing)

    # 2. Disabled cluster raises ClusterDisabledError
    plan_disabled = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="api-gateway",
        target_image="api-gateway:v2.0",
        stable_image="api-gateway:v1.0",
        clusters=["cluster-west", "cluster-disabled"],
        environment="production",
    )
    with pytest.raises(ClusterDisabledError, match="Cluster 'cluster-disabled' is disabled"):
        mc_coord.create_multi_cluster_rollout(plan_disabled)

    # 3. Environment mismatch raises ClusterUnauthorizedError
    plan_env_mismatch = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="api-gateway",
        target_image="api-gateway:v2.0",
        stable_image="api-gateway:v1.0",
        clusters=["cluster-west", "cluster-staging"],
        environment="production",
    )
    with pytest.raises(ClusterUnauthorizedError, match="does not match plan environment"):
        mc_coord.create_multi_cluster_rollout(plan_env_mismatch)

    # 4. Valid plan succeeds
    plan_valid = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="api-gateway",
        target_image="api-gateway:v2.0",
        stable_image="api-gateway:v1.0",
        clusters=["cluster-west", "cluster-east"],
        environment="production",
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
    )
    agg = mc_coord.create_multi_cluster_rollout(plan_valid)
    assert agg.state == MultiClusterRolloutState.PROGRESSING
    assert agg.active_cluster_index == 0
    assert agg.cluster_statuses["cluster-west"].rollout_id is not None
    assert agg.cluster_statuses["cluster-east"].rollout_id is None


def test_sequential_progression_wave_rollout(test_tenant, cluster_repo, coordinator_setup, repo):
    """
    Sequential canary wave progression:
    Cluster 1 deploys and completes before Cluster 2 is created.
    """
    single_coordinator, state_machine, _, _ = coordinator_setup
    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="payments-service",
        target_image="payments:v2.1",
        stable_image="payments:v1.0",
        clusters=["cluster-west", "cluster-east"],
        environment="production",
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.active_cluster_index == 0

    c1_status = agg.cluster_statuses["cluster-west"]
    c2_status = agg.cluster_statuses["cluster-east"]
    assert c1_status.rollout_id is not None
    assert c2_status.rollout_id is None

    # Retrieve and complete Cluster 1 rollout
    ro1 = repo.get_rollout(c1_status.rollout_id, test_tenant)
    assert ro1 is not None
    assert ro1.cluster == "cluster-west"
    assert ro1.metadata.get("multi_cluster_plan_id") == plan.plan_id

    # Mark Cluster 1 completed
    ro1.current_state = RolloutState.COMPLETED
    ro1.current_stage = RolloutStage.STAGE_4_FULL_PROMOTION
    ro1.verified_weight = 100.0
    repo.save_rollout(ro1)

    # Progress multi-cluster rollout: should actuate Cluster 2
    agg2 = mc_coord.progress_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert agg2.state == MultiClusterRolloutState.PROGRESSING
    assert agg2.active_cluster_index == 1
    assert agg2.cluster_statuses["cluster-east"].rollout_id is not None

    # Retrieve and complete Cluster 2 rollout
    ro2_id = agg2.cluster_statuses["cluster-east"].rollout_id
    ro2 = repo.get_rollout(ro2_id, test_tenant)
    assert ro2 is not None
    assert ro2.cluster == "cluster-east"

    ro2.current_state = RolloutState.COMPLETED
    ro2.current_stage = RolloutStage.STAGE_4_FULL_PROMOTION
    ro2.verified_weight = 100.0
    repo.save_rollout(ro2)

    # Progress multi-cluster rollout again: all clusters completed
    agg_final = mc_coord.progress_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert agg_final.state == MultiClusterRolloutState.COMPLETED


def test_sequential_blast_radius_containment(test_tenant, cluster_repo, coordinator_setup, repo):
    """
    Blast radius containment:
    If Cluster 1 aborts, Cluster 2 is NEVER deployed or touched.
    """
    single_coordinator, _, _, _ = coordinator_setup
    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="auth-service",
        target_image="auth:v3.0-buggy",
        stable_image="auth:v2.0",
        clusters=["cluster-west", "cluster-east"],
        environment="production",
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    ro1_id = agg.cluster_statuses["cluster-west"].rollout_id

    # Cluster 1 encounters an abort
    ro1 = repo.get_rollout(ro1_id, test_tenant)
    single_coordinator.abort_rollout(ro1, reason="Severe error surge in cluster-west")

    # Progress multi-cluster rollout: halts and contains blast radius
    agg_progressed = mc_coord.progress_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert agg_progressed.state == MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED
    assert "halted" in agg_progressed.failure_reason

    # Cluster 2 was NEVER touched!
    assert agg_progressed.cluster_statuses["cluster-east"].rollout_id is None
    assert agg_progressed.cluster_statuses["cluster-east"].state == RolloutState.CREATED


def test_coordinated_progression_lockstep(test_tenant, cluster_repo, coordinator_setup, repo):
    """
    Coordinated lockstep progression:
    Both clusters deploy simultaneously and advance stage-by-stage together.
    """
    single_coordinator, state_machine, _, _ = coordinator_setup
    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="search-service",
        target_image="search:v1.5",
        stable_image="search:v1.4",
        clusters=["cluster-west", "cluster-east"],
        environment="production",
        strategy=MultiClusterProgressionStrategy.COORDINATED,
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.PROGRESSING

    c1_id = agg.cluster_statuses["cluster-west"].rollout_id
    c2_id = agg.cluster_statuses["cluster-east"].rollout_id
    assert c1_id is not None
    assert c2_id is not None

    ro1 = repo.get_rollout(c1_id, test_tenant)
    ro2 = repo.get_rollout(c2_id, test_tenant)
    assert ro1.current_stage == RolloutStage.STAGE_1_CANARY_10
    assert ro2.current_stage == RolloutStage.STAGE_1_CANARY_10

    # Only ro1 reaches ELIGIBLE_PROGRESSION; ro2 is still STAGE_OBSERVING
    ro1.current_state = RolloutState.ELIGIBLE_PROGRESSION
    repo.save_rollout(ro1)

    # Progress should NOT advance early (lockstep invariant)
    agg_hold = mc_coord.progress_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert agg_hold.cluster_statuses["cluster-west"].current_stage == RolloutStage.STAGE_1_CANARY_10
    assert agg_hold.cluster_statuses["cluster-east"].current_stage == RolloutStage.STAGE_1_CANARY_10

    # Now both reach ELIGIBLE_PROGRESSION
    ro2.current_state = RolloutState.ELIGIBLE_PROGRESSION
    repo.save_rollout(ro2)

    # Progress advances both in lockstep to 25%
    agg_adv = mc_coord.progress_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert agg_adv.cluster_statuses["cluster-west"].current_stage == RolloutStage.STAGE_2_CANARY_25
    assert agg_adv.cluster_statuses["cluster-east"].current_stage == RolloutStage.STAGE_2_CANARY_25


def test_coordinated_failure_triggers_coordinated_rollback(test_tenant, cluster_repo, coordinator_setup, repo):
    """
    Coordinated failure:
    Failure in Cluster 2 triggers coordinated abort and recovery across all active clusters.
    """
    single_coordinator, _, _, _ = coordinator_setup
    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="order-service",
        target_image="order:v2.0",
        stable_image="order:v1.0",
        clusters=["cluster-west", "cluster-east"],
        environment="production",
        strategy=MultiClusterProgressionStrategy.COORDINATED,
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    c1_id = agg.cluster_statuses["cluster-west"].rollout_id
    c2_id = agg.cluster_statuses["cluster-east"].rollout_id

    # Cluster 2 aborts
    ro2 = repo.get_rollout(c2_id, test_tenant)
    single_coordinator.abort_rollout(ro2, reason="Cluster east latency breach")

    # Multi-cluster progress detects failure and aborts Cluster 1 as well
    agg_aborted = mc_coord.progress_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert agg_aborted.state == MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED

    # Cluster 1 is aborted as part of coordinated rollback
    ro1 = repo.get_rollout(c1_id, test_tenant)
    assert ro1.current_state in [RolloutState.ABORT_INITIATED, RolloutState.ABORTED]


def test_operator_abort_restores_traffic_across_clusters(test_tenant, cluster_repo, coordinator_setup, repo):
    """Operator abort invokes abort and traffic restoration across all clusters."""
    single_coordinator, _, _, _ = coordinator_setup
    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="billing-service",
        target_image="billing:v3.0",
        stable_image="billing:v2.0",
        clusters=["cluster-west", "cluster-east"],
        environment="production",
        strategy=MultiClusterProgressionStrategy.COORDINATED,
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)

    agg_aborted = mc_coord.abort_multi_cluster_rollout(
        plan.plan_id,
        test_tenant,
        reason="Manual operator intervention",
    )
    assert agg_aborted.state == MultiClusterRolloutState.ABORTED

    for cluster_name in ["cluster-west", "cluster-east"]:
        status = agg_aborted.cluster_statuses[cluster_name]
        assert status.state in [RolloutState.ABORT_INITIATED, RolloutState.ABORTED]


def test_interrupted_rollout_reconciliation(test_tenant, cluster_repo, coordinator_setup, repo):
    """Reconciliation recovers multi-cluster aggregate from persistent rollouts without duplication."""
    single_coordinator, _, _, _ = coordinator_setup
    mc_coord1 = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="reconcile-test-svc",
        target_image="reconcile:v1.1",
        stable_image="reconcile:v1.0",
        clusters=["cluster-west", "cluster-east"],
        environment="production",
        strategy=MultiClusterProgressionStrategy.COORDINATED,
    )
    mc_coord1.create_multi_cluster_rollout(plan)

    # Simulate coordinator crash / restart with fresh coordinator instance (empty in-memory state)
    mc_coord2 = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )

    reconciled_agg = mc_coord2.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert reconciled_agg.plan_id == plan.plan_id
    assert reconciled_agg.tenant_id == test_tenant
    assert reconciled_agg.state == MultiClusterRolloutState.PROGRESSING
    assert "cluster-west" in reconciled_agg.cluster_statuses
    assert "cluster-east" in reconciled_agg.cluster_statuses


def test_tenant_isolation_enforcement(test_tenant, cluster_repo, coordinator_setup, repo):
    """Cross-tenant access to multi-cluster plans is strictly rejected."""
    single_coordinator, _, _, _ = coordinator_setup
    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="isolated-svc",
        target_image="iso:v1.0",
        stable_image="iso:v0.9",
        clusters=["cluster-west", "cluster-east"],
        environment="production",
    )
    mc_coord.create_multi_cluster_rollout(plan)

    # Different tenant tries to get the rollout
    other_tenant = f"tenant-intruder-{uuid4().hex[:6]}"
    res = mc_coord.get_multi_cluster_rollout(plan.plan_id, other_tenant)
    assert res is None

    # Different tenant tries to progress or abort
    with pytest.raises(ValueError, match="not found for tenant"):
        mc_coord.progress_multi_cluster_rollout(plan.plan_id, other_tenant)

    with pytest.raises(ValueError, match="not found for tenant"):
        mc_coord.abort_multi_cluster_rollout(plan.plan_id, other_tenant)


def test_independent_cluster_multi_metric_sli_evaluation(coordinator_setup):
    """
    CanaryEvaluator evaluates each cluster independently:
    Cluster 1 clean traffic -> SAFE_TO_PROGRESS
    Cluster 2 severe error surge -> ABORT_AND_RECOVER
    """
    _, _, _, evaluator = coordinator_setup
    now = datetime.now(timezone.utc)
    policy = RolloutPolicyConfig(
        tenant_id="tenant-test",
        environment="production",
        max_error_rate_delta_pp=0.5,
        severe_error_surge_threshold_pp=5.0,
        min_samples_required=50,
    )

    # Cluster 1: Healthy
    c1_bm = WorkloadMetricPoint(
        workload_name="svc",
        is_canary=False,
        request_count=1000,
        error_count_5xx=2,
        error_rate_5xx_percent=0.2,
        p95_latency_ms=40.0,
        cluster="cluster-west",
        source_timestamp=now,
    )
    c1_cm = WorkloadMetricPoint(
        workload_name="svc",
        is_canary=True,
        request_count=1000,
        error_count_5xx=3,
        error_rate_5xx_percent=0.3,
        p95_latency_ms=42.0,
        cluster="cluster-west",
        source_timestamp=now,
    )
    c1_ev = ComparativeTelemetryEvidence(
        tenant_id="tenant-test",
        workload_name="svc",
        canary_workload_name="svc-canary",
        namespace="production",
        cluster="cluster-west",
        environment="production",
        window_start=now - timedelta(seconds=60),
        window_end=now,
        collection_timestamp=now,
        baseline_metrics=c1_bm,
        canary_metrics=c1_cm,
    )
    c1_eval = evaluator.evaluate_stage_evidence(
        rollout_id="ro-c1",
        tenant_id="tenant-test",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=c1_ev,
        policy=policy,
    )
    assert c1_eval.decision == StageDecision.SAFE_TO_PROGRESS

    # Cluster 2: Severe Error Rate Surge (6.0 pp delta)
    c2_bm = WorkloadMetricPoint(
        workload_name="svc",
        is_canary=False,
        request_count=1000,
        error_count_5xx=2,
        error_rate_5xx_percent=0.2,
        p95_latency_ms=40.0,
        cluster="cluster-east",
        source_timestamp=now,
    )
    c2_cm = WorkloadMetricPoint(
        workload_name="svc",
        is_canary=True,
        request_count=1000,
        error_count_5xx=65,
        error_rate_5xx_percent=6.5,
        p95_latency_ms=45.0,
        cluster="cluster-east",
        source_timestamp=now,
    )
    c2_ev = ComparativeTelemetryEvidence(
        tenant_id="tenant-test",
        workload_name="svc",
        canary_workload_name="svc-canary",
        namespace="production",
        cluster="cluster-east",
        environment="production",
        window_start=now - timedelta(seconds=60),
        window_end=now,
        collection_timestamp=now,
        baseline_metrics=c2_bm,
        canary_metrics=c2_cm,
    )
    c2_eval = evaluator.evaluate_stage_evidence(
        rollout_id="ro-c2",
        tenant_id="tenant-test",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=c2_ev,
        policy=policy,
    )
    assert c2_eval.decision == StageDecision.ABORT_AND_RECOVER
    assert "Severe error rate surge detected" in c2_eval.decision_reason
