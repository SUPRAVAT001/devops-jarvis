"""
M8/M9 Multi-Cluster Canary Governance, Risk Assessment, Simulation & Approval Integration Tests.

Validates the 14 mandatory governance safety requirements:
1. Multi-cluster plan is risk-assessed before any child rollout can actuate.
2. A plan requiring approval remains blocked until approval exists.
3. A rejected approval prevents actuation.
4. An expired, invalid, or mismatched approval cannot authorize a different plan.
5. A materially changed plan cannot silently reuse stale approval (fingerprint mismatch).
6. Tenant A cannot read or use Tenant B's approval (strict tenant isolation).
7. Sequential progression cannot dispatch a pending wave before its governance requirements are satisfied.
8. Coordinated progression cannot proceed while required approval remains unresolved.
9. Restart reconstruction preserves governance state.
10. Repeated reconciliation does not create duplicate approval requests or execution actions.
11. Persistence failures fail closed.
12. Existing single-cluster approval behavior remains unchanged.
13. Production actuation remains disabled by default.
14. Existing risk, simulation, and approval authorities are reused rather than bypassed.
"""

from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4
import pytest

from jarvis.approval.service import ApprovalService
from jarvis.approval.repository import InMemoryApprovalRepository
from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.multi_cluster import MultiClusterCanaryCoordinator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.canary.routing import (
    PreflightValidationResult,
    RoutingCapability,
    RoutingContext,
    RoutingVerificationResult,
    RoutingVerificationStatus,
    TrafficRoutingAdapter,
)
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    ClusterTelemetryResolver,
    InMemoryTelemetrySourceAdapter,
)
from jarvis.domain.reconciliation import ReconciliationOutcome
from jarvis.control_loop.reconciliation import WorkflowReconciliationService
from jarvis.domain.actions import ConfigureTrafficRoutingAction, DeploymentAction
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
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
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.risk import RiskAssessment, RiskLevel
from jarvis.domain.task import Task, TaskState
from jarvis.execution.simulation import SimulationResult, SimulationService
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.state_machine import TaskStateMachine


class DummyRoutingAdapter(TrafficRoutingAdapter):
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


class MockClusterRepo:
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
def test_tenant():
    return f"tenant-gov-{uuid4().hex[:8]}"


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
    return MockClusterRepo([c1, c2])


@pytest.fixture
def approval_service():
    return ApprovalService(repository=InMemoryApprovalRepository())


@pytest.fixture
def risk_engine():
    return RiskEngine()


@pytest.fixture
def policy_engine():
    return PolicyEngine()


@pytest.fixture
def simulation_service():
    return SimulationService()


@pytest.fixture
def rollout_repo():
    return PostgresCanaryRolloutRepository()


@pytest.fixture
def single_cluster_coordinator(rollout_repo):
    from jarvis.canary.routing import RoutingAdapterRegistry
    telemetry_adapter = InMemoryTelemetrySourceAdapter()
    collector = CanaryTelemetryCollector(source_adapter=telemetry_adapter)
    routing_registry = RoutingAdapterRegistry()
    routing_registry.register(DummyRoutingAdapter())
    evaluator = CanaryEvaluator()
    return CanaryRolloutCoordinator(
        rollout_repo=rollout_repo,
        telemetry_collector=collector,
        evaluator=evaluator,
        routing_registry=routing_registry,
    )


@pytest.fixture
def mc_coordinator(
    single_cluster_coordinator,
    rollout_repo,
    cluster_repo,
    risk_engine,
    policy_engine,
    approval_service,
    simulation_service,
):
    return MultiClusterCanaryCoordinator(
        coordinator=single_cluster_coordinator,
        rollout_repo=rollout_repo,
        cluster_repository=cluster_repo,
        risk_engine=risk_engine,
        policy_engine=policy_engine,
        approval_service=approval_service,
        simulation_service=simulation_service,
    )


def make_test_plan(tenant_id: str, strategy: MultiClusterProgressionStrategy = MultiClusterProgressionStrategy.SEQUENTIAL):
    return MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="payment-svc",
        target_image="payment-svc:v2.0.0",
        stable_image="payment-svc:v1.0.0",
        clusters=["cluster-west", "cluster-east"],
        namespace="production",
        environment="production",
        strategy=strategy,
        observation_config=ObservationWindowConfig.default_for_environment("production"),
    )


# -----------------------------------------------------------------------------
# 1. Multi-cluster plan is risk-assessed before any child rollout can actuate.
# -----------------------------------------------------------------------------
def test_1_risk_assessed_before_child_rollout_actuates(mc_coordinator, single_cluster_coordinator, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # Must be gated in AWAITING_APPROVAL
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL
    assert agg.requires_approval is True
    assert agg.risk_level.lower() in ("high", "critical")
    assert agg.approval_id is not None
    assert agg.plan_fingerprint is not None

    # Crucial: NO child rollouts may exist in active storage yet
    active_child_rollouts = single_cluster_coordinator._rollout_repo.list_rollouts(tenant_id=test_tenant)
    assert len(active_child_rollouts) == 0, "Child rollout must not be created before approval!"


# -----------------------------------------------------------------------------
# 2. A plan requiring approval remains blocked until approval exists.
# -----------------------------------------------------------------------------
def test_2_plan_requiring_approval_remains_blocked(mc_coordinator, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # Attempting to progress rollout while AWAITING_APPROVAL preserves blocked state
    prog_agg = mc_coordinator.progress_multi_cluster_rollout(agg.plan_id, test_tenant)
    assert prog_agg.state == MultiClusterRolloutState.AWAITING_APPROVAL

    # Re-reading status preserves blocked state
    status_agg = mc_coordinator.get_multi_cluster_rollout(agg.plan_id, test_tenant)
    assert status_agg.state == MultiClusterRolloutState.AWAITING_APPROVAL


# -----------------------------------------------------------------------------
# 3. A rejected approval prevents actuation.
# -----------------------------------------------------------------------------
def test_3_rejected_approval_prevents_actuation(mc_coordinator, single_cluster_coordinator, approval_service, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    rejected_agg = mc_coordinator.reject_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="security-lead",
        tenant_id=test_tenant,
        comment="Security CVE detected in image",
    )

    assert rejected_agg.state == MultiClusterRolloutState.FAILED
    assert rejected_agg.approval_status == ApprovalStatus.REJECTED.value
    assert "Security CVE" in rejected_agg.failure_reason

    # Child rollouts must still not exist
    active_child_rollouts = single_cluster_coordinator._rollout_repo.list_rollouts(tenant_id=test_tenant)
    assert len(active_child_rollouts) == 0

    # Cannot approve after rejection
    with pytest.raises(ValueError, match="not AWAITING_APPROVAL"):
        mc_coordinator.approve_multi_cluster_rollout(agg.plan_id, "admin", test_tenant)


# -----------------------------------------------------------------------------
# 4. An expired, invalid, or mismatched approval cannot authorize a different plan.
# -----------------------------------------------------------------------------
def test_4_expired_or_invalid_approval_cannot_authorize(mc_coordinator, approval_service, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # Manually expire the approval request
    appr = approval_service.get(agg.approval_id, tenant_id=test_tenant)
    appr.expires_at = datetime.now(timezone.utc) - timedelta(minutes=10)

    # Approving must fail closed with expired error
    with pytest.raises(ValueError, match="expired"):
        mc_coordinator.approve_multi_cluster_rollout(agg.plan_id, "approver-1", test_tenant)

    # Invalid plan_id must fail
    with pytest.raises(ValueError, match="not found"):
        mc_coordinator.approve_multi_cluster_rollout("non-existent-plan", "approver-1", test_tenant)


# -----------------------------------------------------------------------------
# 5. A materially changed plan cannot silently reuse stale approval.
# -----------------------------------------------------------------------------
def test_5_materially_changed_plan_fingerprint_mismatch(mc_coordinator, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # Attacker or bug tampers with plan object post-assessment (e.g. injected different image)
    plan.target_image = "malicious-image:latest"

    # Approval must detect material plan change via fingerprint and fail closed
    with pytest.raises(ValueError, match="Material plan change detected"):
        mc_coordinator.approve_multi_cluster_rollout(agg.plan_id, "admin", test_tenant)


# -----------------------------------------------------------------------------
# 6. Tenant A cannot read or use Tenant B's approval (strict tenant isolation).
# -----------------------------------------------------------------------------
def test_6_cross_tenant_isolation(mc_coordinator, test_tenant):
    other_tenant = f"attacker-tenant-{uuid4().hex[:8]}"
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # Other tenant cannot read aggregate
    assert mc_coordinator.get_multi_cluster_rollout(agg.plan_id, other_tenant) is None

    # Other tenant cannot approve aggregate
    with pytest.raises(ValueError, match="not found"):
        mc_coordinator.approve_multi_cluster_rollout(agg.plan_id, "attacker", other_tenant)

    # Other tenant cannot reject aggregate
    with pytest.raises(ValueError, match="not found"):
        mc_coordinator.reject_multi_cluster_rollout(agg.plan_id, "attacker", other_tenant)


# -----------------------------------------------------------------------------
# 7. Sequential progression cannot dispatch pending wave before satisfaction.
# -----------------------------------------------------------------------------
def test_7_sequential_progression_gates_wave_dispatch(mc_coordinator, test_tenant):
    plan = make_test_plan(test_tenant, strategy=MultiClusterProgressionStrategy.SEQUENTIAL)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # Approve to actuate wave 0
    approved_agg = mc_coordinator.approve_multi_cluster_rollout(agg.plan_id, "admin", test_tenant)
    assert approved_agg.state == MultiClusterRolloutState.PROGRESSING
    assert approved_agg.active_cluster_index == 0

    # Wave 0 (cluster-west) is actuated
    assert approved_agg.cluster_statuses["cluster-west"].rollout_id is not None
    # Wave 1 (cluster-east) is NOT yet actuated
    assert approved_agg.cluster_statuses["cluster-east"].rollout_id is None

    # Progress attempt when wave 0 is not yet promoted/complete must NOT dispatch wave 1
    prog_agg = mc_coordinator.progress_multi_cluster_rollout(agg.plan_id, test_tenant)
    assert prog_agg.cluster_statuses["cluster-east"].rollout_id is None


# -----------------------------------------------------------------------------
# 8. Coordinated progression cannot proceed while required approval unresolved.
# -----------------------------------------------------------------------------
def test_8_coordinated_progression_gates_all_clusters(mc_coordinator, test_tenant):
    plan = make_test_plan(test_tenant, strategy=MultiClusterProgressionStrategy.COORDINATED)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # Both clusters must be waiting in AWAITING_APPROVAL without rollouts
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL
    assert agg.cluster_statuses["cluster-west"].rollout_id is None
    assert agg.cluster_statuses["cluster-east"].rollout_id is None

    # Approve: lockstep actuation initiates both clusters
    approved_agg = mc_coordinator.approve_multi_cluster_rollout(agg.plan_id, "admin", test_tenant)
    assert approved_agg.state == MultiClusterRolloutState.PROGRESSING
    assert approved_agg.cluster_statuses["cluster-west"].rollout_id is not None
    assert approved_agg.cluster_statuses["cluster-east"].rollout_id is not None


# -----------------------------------------------------------------------------
# 9. Restart reconstruction preserves governance state.
# -----------------------------------------------------------------------------
def test_9_restart_reconstruction_preserves_governance_state(mc_coordinator, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)
    orig_fingerprint = agg.plan_fingerprint
    orig_approval_id = agg.approval_id

    # Simulate restart by clearing in-memory aggregates & plans
    mc_coordinator._aggregates.clear()

    # Reconcile from storage / ApprovalService
    reconstructed = mc_coordinator.reconcile_multi_cluster_rollout(agg.plan_id, test_tenant)
    assert reconstructed is not None
    assert reconstructed.state == MultiClusterRolloutState.AWAITING_APPROVAL
    assert reconstructed.plan_fingerprint == orig_fingerprint
    assert reconstructed.approval_id == orig_approval_id
    assert reconstructed.requires_approval is True


# -----------------------------------------------------------------------------
# 10. Repeated reconciliation does not create duplicate approvals or actions.
# -----------------------------------------------------------------------------
def test_10_repeated_reconciliation_idempotency(mc_coordinator, approval_service, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    initial_requests = approval_service.list_pending(tenant_id=test_tenant)
    assert len(initial_requests) == 1

    # Reconcile multiple times
    for _ in range(5):
        rec = mc_coordinator.reconcile_multi_cluster_rollout(agg.plan_id, test_tenant)
        assert rec.state == MultiClusterRolloutState.AWAITING_APPROVAL

    # Still exactly 1 approval request
    subsequent_requests = approval_service.list_pending(tenant_id=test_tenant)
    assert len(subsequent_requests) == 1
    assert subsequent_requests[0].approval_id == agg.approval_id


# -----------------------------------------------------------------------------
# 11. Persistence failures fail closed.
# -----------------------------------------------------------------------------
def test_11_persistence_failures_fail_closed(mc_coordinator, approval_service, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # Inject persistence failure into approval_service.get
    with patch.object(approval_service, "get", side_effect=RuntimeError("Database connection lost")):
        with pytest.raises(Exception):
            mc_coordinator.approve_multi_cluster_rollout(agg.plan_id, "admin", test_tenant)

    # State must not have advanced to PROGRESSING
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL


# -----------------------------------------------------------------------------
# 12. Existing single-cluster approval behavior remains unchanged.
# -----------------------------------------------------------------------------
def test_12_single_cluster_approval_behavior_unchanged(single_cluster_coordinator, test_tenant):
    # Single cluster rollout coordinator directly creates rollout without aggregate wrapper
    ro = single_cluster_coordinator.create_rollout(
        tenant_id=test_tenant,
        workload_name="standalone-svc",
        target_image="standalone-svc:v2",
        stable_image="standalone-svc:v1",
        namespace="default",
        cluster="cluster-west",
        environment="staging",
    )
    assert ro.rollout_id is not None
    assert ro.current_state == RolloutState.STAGE_OBSERVING


# -----------------------------------------------------------------------------
# 13. Production actuation remains disabled by default.
# -----------------------------------------------------------------------------
def test_13_production_actuation_disabled_by_default(mc_coordinator):
    from jarvis.execution.kubernetes_executor import KubernetesExecutor
    from jarvis.execution.postgres_rollback_state import PostgresRollbackStateStore

    executor = KubernetesExecutor(rollback_state_store=PostgresRollbackStateStore())
    assert executor._allow_live_canary_actuation is False
    assert mc_coordinator._coordinator._execution_controller is None


# -----------------------------------------------------------------------------
# 14. Existing risk, simulation, and approval authorities are reused rather than bypassed.
# -----------------------------------------------------------------------------
def test_14_authorities_reused_rather_than_bypassed(
    mc_coordinator,
    risk_engine,
    policy_engine,
    simulation_service,
    approval_service,
    test_tenant,
):
    plan = make_test_plan(test_tenant)

    with patch.object(risk_engine, "assess_plan", wraps=risk_engine.assess_plan) as spy_risk, \
         patch.object(policy_engine, "evaluate", wraps=policy_engine.evaluate) as spy_policy, \
         patch.object(simulation_service, "simulate", wraps=simulation_service.simulate) as spy_sim, \
         patch.object(approval_service, "create_request", wraps=approval_service.create_request) as spy_appr:

        agg = mc_coordinator.create_multi_cluster_rollout(plan)

        assert spy_risk.called, "RiskEngine.assess_plan must be called"
        assert spy_policy.called, "PolicyEngine.evaluate must be called"
        assert spy_sim.called, "SimulationService.simulate must be called"
        assert spy_appr.called, "ApprovalService.create_request must be called"
        assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL


# -----------------------------------------------------------------------------
# 15. API approval and rejection endpoints lifecycle and tenant isolation.
# -----------------------------------------------------------------------------
def test_15_api_approval_and_rejection_lifecycle(mc_coordinator, test_tenant):
    from fastapi.testclient import TestClient
    from jarvis.api.app import app
    from jarvis.api.auth import AuthenticatedContext, get_authenticated_context
    from jarvis.api.dependencies import get_multi_cluster_canary_coordinator

    app.dependency_overrides[get_multi_cluster_canary_coordinator] = lambda: mc_coordinator
    app.dependency_overrides[get_authenticated_context] = lambda: AuthenticatedContext(
        tenant_id=test_tenant, user_id="operator-1", roles=["operator"]
    )
    client = TestClient(app)

    try:
        # Create plan via API
        create_payload = {
            "workload_name": "checkout-svc",
            "target_image": "checkout:v2",
            "stable_image": "checkout:v1",
            "clusters": ["cluster-west", "cluster-east"],
            "namespace": "production",
            "environment": "production",
            "strategy": "SEQUENTIAL",
        }
        res_create = client.post("/api/v1/canary/multi-cluster/plans", json=create_payload)
        assert res_create.status_code == 201
        data = res_create.json()
        assert data["state"] == "AWAITING_APPROVAL"
        assert data["requires_approval"] is True
        assert data["plan_fingerprint"] is not None
        plan_id = data["plan_id"]

        # Cross-tenant approval attempt fails closed (409 conflict)
        app.dependency_overrides[get_authenticated_context] = lambda: AuthenticatedContext(
            tenant_id="attacker-tenant", user_id="attacker", roles=["operator"]
        )
        res_cross = client.post(
            f"/api/v1/canary/multi-cluster/plans/{plan_id}/approve",
            json={"approver_id": "attacker", "comment": "malicious approval"},
        )
        assert res_cross.status_code == 409

        # Proper tenant approves
        app.dependency_overrides[get_authenticated_context] = lambda: AuthenticatedContext(
            tenant_id=test_tenant, user_id="operator-1", roles=["operator"]
        )
        res_approve = client.post(
            f"/api/v1/canary/multi-cluster/plans/{plan_id}/approve",
            json={"approver_id": "operator-1", "comment": "Authorized production rollout"},
        )
        assert res_approve.status_code == 200
        approved_data = res_approve.json()
        assert approved_data["state"] == "PROGRESSING"
        assert approved_data["approval_status"] == "approved"
    finally:
        app.dependency_overrides.clear()
