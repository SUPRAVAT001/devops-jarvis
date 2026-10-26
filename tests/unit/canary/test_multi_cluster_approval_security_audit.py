"""
Multi-Cluster Human Approval Contract & Security Audit Test Suite.
DevOps Jarvis — M9 Phase 5 Slice A.

Verifies:
1. Authentication: Missing/invalid tokens fail closed (HTTP 401).
2. Tenant Isolation: Cross-tenant approval and rejection attempts fail closed.
3. Identity Impersonation Protection: Body approver_id mismatching JWT context user_id is rejected (HTTP 403).
4. Legitimate Approval Lifecycle: Valid matching approver transitions aggregate to PROGRESSING and actuates Wave 0.
5. Rejection Safety: Rejection transitions aggregate to FAILED, aborts child clusters, and prevents execution.
6. Plan Binding & Fingerprint: Tampered plan fingerprint fails closed and blocks actuation.
7. Expiration Protection: Expired approval requests fail closed.
8. Idempotency: Duplicate approval requests return HTTP 409 Conflict.
9. Concurrency & Thread-Safety: Concurrent approval attempts synchronize under lock; exactly 1 succeeds.
10. Separation of Duties Reality: Documents that self-approval is currently unrestricted (two-person rule not implemented).
11. Authority Boundaries: Approval authorizes Wave 0 initiation only; CanaryEvaluator retains sole stage advancement authority.
12. Default-Deny Actuation: allow_live_canary_actuation remains strictly False.
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from uuid import uuid4
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.api.auth import (
    AuthenticatedContext,
    get_authenticated_context,
)
from jarvis.api.dependencies import (
    get_multi_cluster_canary_coordinator,
)
from jarvis.approval.repository import InMemoryApprovalRepository
from jarvis.approval.service import ApprovalService
from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.multi_cluster import MultiClusterCanaryCoordinator
from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.canary.routing import (
    PreflightValidationResult,
    RoutingCapability,
    RoutingContext,
    RoutingVerificationResult,
    RoutingVerificationStatus,
    TrafficRoutingAdapter,
    RoutingAdapterRegistry,
)
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    InMemoryTelemetrySourceAdapter,
)
from jarvis.domain.actions import ConfigureTrafficRoutingAction
from jarvis.domain.approval import ApprovalStatus
from jarvis.domain.canary import (
    MultiClusterCanaryPlan,
    MultiClusterProgressionStrategy,
    MultiClusterRolloutState,
    ObservationWindowConfig,
    RolloutStage,
    RolloutState,
)
from jarvis.domain.cluster import Cluster
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.execution.simulation import SimulationService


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
        requested_by: object = None,
    ) -> ConfigureTrafficRoutingAction:
        return ConfigureTrafficRoutingAction(
            action_id=f"act-{uuid4().hex[:8]}",
            tenant_id=context.tenant_id,
            task_id=task_id or f"tsk-{uuid4().hex[:8]}",
            idempotency_key=idempotency_key or f"idemp-{uuid4().hex[:8]}",
            cluster=context.cluster,
            namespace=context.namespace,
            service_name=context.service_name,
            target_weight=target_weight,
            provider=self.provider_name,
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
    return f"tenant-sec-{uuid4().hex[:8]}"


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
def rollout_repo():
    return PostgresCanaryRolloutRepository()


@pytest.fixture
def single_cluster_coordinator(rollout_repo):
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
    approval_service,
):
    return MultiClusterCanaryCoordinator(
        coordinator=single_cluster_coordinator,
        rollout_repo=rollout_repo,
        cluster_repository=cluster_repo,
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=approval_service,
        simulation_service=SimulationService(),
    )


def make_test_plan(tenant_id: str, strategy: MultiClusterProgressionStrategy = MultiClusterProgressionStrategy.SEQUENTIAL, operator_id: str = "requester-bob"):
    return MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="order-processor",
        target_image="order-processor:v2.1.0",
        stable_image="order-processor:v2.0.0",
        clusters=["cluster-west", "cluster-east"],
        namespace="production",
        environment="production",
        strategy=strategy,
        operator_id=operator_id,
        observation_config=ObservationWindowConfig.default_for_environment("production"),
    )


# =============================================================================
# 1. AUTHENTICATION (401 on missing auth)
# =============================================================================

def test_unauthenticated_approval_attempt_rejected_401():
    client = TestClient(app)
    res = client.post(
        "/api/v1/canary/multi-cluster/plans/some-plan/approve",
        json={"approver_id": "operator-1", "comment": "deploy"},
    )
    assert res.status_code == 401


def test_unauthenticated_rejection_attempt_rejected_401():
    client = TestClient(app)
    res = client.post(
        "/api/v1/canary/multi-cluster/plans/some-plan/reject",
        json={"approver_id": "operator-1", "comment": "reject"},
    )
    assert res.status_code == 401


# =============================================================================
# 2. TENANT ISOLATION
# =============================================================================

def test_cross_tenant_approval_attempt_fails_closed(mc_coordinator, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    with pytest.raises(ValueError, match="not found for tenant"):
        mc_coordinator.approve_multi_cluster_rollout(
            plan_id=agg.plan_id,
            approver_id="attacker-operator",
            tenant_id="foreign-tenant-xyz",
        )


def test_cross_tenant_rejection_attempt_fails_closed(mc_coordinator, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    with pytest.raises(ValueError, match="not found for tenant"):
        mc_coordinator.reject_multi_cluster_rollout(
            plan_id=agg.plan_id,
            approver_id="attacker-operator",
            tenant_id="foreign-tenant-xyz",
        )


# =============================================================================
# 3. IDENTITY IMPERSONATION HARDENING (CWE-287 / CWE-290 -> 403 Forbidden)
# =============================================================================

def test_actor_impersonation_mismatch_rejected_403_approve(mc_coordinator, test_tenant):
    client = TestClient(app)
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    app.dependency_overrides[get_multi_cluster_canary_coordinator] = lambda: mc_coordinator
    # Operator is authenticated as 'operator-alice'
    app.dependency_overrides[get_authenticated_context] = lambda: AuthenticatedContext(
        tenant_id=test_tenant, user_id="operator-alice", roles=["operator"]
    )
    try:
        # Operator attempts to claim they are 'ciso-bob'
        res = client.post(
            f"/api/v1/canary/multi-cluster/plans/{agg.plan_id}/approve",
            json={"approver_id": "ciso-bob", "comment": "Forged approval"},
        )
        assert res.status_code == 403
        assert "cannot submit approval on behalf of approver" in res.json()["detail"]
    finally:
        app.dependency_overrides.clear()


def test_actor_impersonation_mismatch_rejected_403_reject(mc_coordinator, test_tenant):
    client = TestClient(app)
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    app.dependency_overrides[get_multi_cluster_canary_coordinator] = lambda: mc_coordinator
    app.dependency_overrides[get_authenticated_context] = lambda: AuthenticatedContext(
        tenant_id=test_tenant, user_id="operator-alice", roles=["operator"]
    )
    try:
        res = client.post(
            f"/api/v1/canary/multi-cluster/plans/{agg.plan_id}/reject",
            json={"approver_id": "ciso-bob", "comment": "Forged rejection"},
        )
        assert res.status_code == 403
        assert "cannot submit rejection on behalf of approver" in res.json()["detail"]
    finally:
        app.dependency_overrides.clear()


# =============================================================================
# 4. LEGITIMATE APPROVAL LIFECYCLE
# =============================================================================

def test_legitimate_approval_matching_identity_succeeds(mc_coordinator, single_cluster_coordinator, test_tenant):
    client = TestClient(app)
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL

    app.dependency_overrides[get_multi_cluster_canary_coordinator] = lambda: mc_coordinator
    app.dependency_overrides[get_authenticated_context] = lambda: AuthenticatedContext(
        tenant_id=test_tenant, user_id="authorized-sre", roles=["operator"]
    )
    try:
        res = client.post(
            f"/api/v1/canary/multi-cluster/plans/{agg.plan_id}/approve",
            json={"approver_id": "authorized-sre", "comment": "Legitimate approval"},
        )
        assert res.status_code == 200
        data = res.json()
        assert data["state"] == "PROGRESSING"
        assert data["approval_status"] == "approved"

        # Verify initial wave (cluster-west) was actuated with authorized-sre attribution
        active_rollouts = single_cluster_coordinator._rollout_repo.list_rollouts(tenant_id=test_tenant)
        assert len(active_rollouts) == 1
        assert active_rollouts[0].metadata["multi_cluster_plan_id"] == plan.plan_id
        assert active_rollouts[0].current_stage == RolloutStage.STAGE_1_CANARY_10
        transitions = single_cluster_coordinator._rollout_repo.list_transitions(active_rollouts[0].rollout_id, tenant_id=test_tenant)
        assert len(transitions) >= 1
        assert transitions[0].operator_id == "authorized-sre"
    finally:
        app.dependency_overrides.clear()


# =============================================================================
# 5. REJECTION SAFETY
# =============================================================================

def test_legitimate_rejection_matching_identity_succeeds_and_halts_execution(mc_coordinator, single_cluster_coordinator, test_tenant):
    client = TestClient(app)
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    app.dependency_overrides[get_multi_cluster_canary_coordinator] = lambda: mc_coordinator
    app.dependency_overrides[get_authenticated_context] = lambda: AuthenticatedContext(
        tenant_id=test_tenant, user_id="approver-charlie", roles=["operator"]
    )
    try:
        res = client.post(
            f"/api/v1/canary/multi-cluster/plans/{agg.plan_id}/reject",
            json={"approver_id": "approver-charlie", "comment": "Production freeze in effect"},
        )
        assert res.status_code == 200
        data = res.json()
        assert data["state"] == "FAILED"
        assert "Production freeze in effect" in data["failure_reason"]

        # Ensure NO child rollouts were ever created
        active_rollouts = single_cluster_coordinator._rollout_repo.list_rollouts(tenant_id=test_tenant)
        assert len(active_rollouts) == 0

        # Attempting progression on rejected plan remains blocked/terminal
        prog = mc_coordinator.progress_multi_cluster_rollout(agg.plan_id, test_tenant)
        assert prog.state == MultiClusterRolloutState.FAILED
    finally:
        app.dependency_overrides.clear()


# =============================================================================
# 6. PLAN BINDING & FINGERPRINT INTEGRITY
# =============================================================================

def test_tampered_plan_fingerprint_mismatch_blocks_approval(mc_coordinator, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # Tamper with stored plan in-flight
    stored_plan = mc_coordinator._plans[agg.plan_id]
    stored_plan.target_image = "evil-tampered-image:latest"

    with pytest.raises(ValueError, match="Material plan change detected"):
        mc_coordinator.approve_multi_cluster_rollout(
            plan_id=agg.plan_id,
            approver_id="approver-1",
            tenant_id=test_tenant,
        )


# =============================================================================
# 7. EXPIRATION PROTECTION
# =============================================================================

def test_expired_approval_request_fails_closed(mc_coordinator, approval_service, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # Fast-forward expiry
    appr = approval_service.get(agg.approval_id, tenant_id=test_tenant)
    appr.expires_at = datetime.now(timezone.utc) - timedelta(minutes=10)
    approval_service._repository.update(appr)

    with pytest.raises(ValueError, match="expired"):
        mc_coordinator.approve_multi_cluster_rollout(
            plan_id=agg.plan_id,
            approver_id="approver-1",
            tenant_id=test_tenant,
        )

    # Aggregate must transition to FAILED
    updated_agg = mc_coordinator.get_multi_cluster_rollout(agg.plan_id, test_tenant)
    assert updated_agg.state == MultiClusterRolloutState.FAILED


# =============================================================================
# 8. IDEMPOTENCY (Duplicate approval rejected)
# =============================================================================

def test_duplicate_approval_idempotency_rejected_with_conflict(mc_coordinator, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # First approval succeeds
    mc_coordinator.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="approver-1",
        tenant_id=test_tenant,
    )

    # Second approval raises ValueError -> HTTP 409
    with pytest.raises(ValueError, match="not AWAITING_APPROVAL"):
        mc_coordinator.approve_multi_cluster_rollout(
            plan_id=agg.plan_id,
            approver_id="approver-1",
            tenant_id=test_tenant,
        )


# =============================================================================
# 9. CONCURRENCY & THREAD SAFETY
# =============================================================================

def test_concurrent_approval_requests_thread_safety(mc_coordinator, single_cluster_coordinator, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    results = []
    errors = []

    def try_approve(i: int):
        try:
            res = mc_coordinator.approve_multi_cluster_rollout(
                plan_id=agg.plan_id,
                approver_id=f"approver-{i}",
                tenant_id=test_tenant,
            )
            results.append(res)
        except Exception as e:
            errors.append(e)

    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(try_approve, i) for i in range(8)]
        for f in futures:
            f.result()

    # Exactly 1 thread must succeed; remaining 7 must be safely rejected
    assert len(results) == 1
    assert len(errors) == 7
    for err in errors:
        assert "not AWAITING_APPROVAL" in str(err)

    # Exactly 1 child rollout created
    rollouts = single_cluster_coordinator._rollout_repo.list_rollouts(tenant_id=test_tenant)
    assert len(rollouts) == 1


# =============================================================================
# 10. SEPARATION OF DUTIES VERIFICATION (Honest assessment: not enforced)
# =============================================================================

def test_separation_of_duties_current_behavior_documented_unrestricted(mc_coordinator, test_tenant):
    """
    SECURITY AUDIT EVIDENCE:
    This test verifies that the system CURRENTLY permits self-approval (the plan
    requester can approve their own plan).
    This establishes empirical proof that a two-person rule is NOT implemented.
    """
    operator_id = "solo-engineer-alice"
    plan = make_test_plan(test_tenant, operator_id=operator_id)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    # Requester approves their own plan
    approved_agg = mc_coordinator.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id=operator_id,
        tenant_id=test_tenant,
    )
    assert approved_agg.state == MultiClusterRolloutState.PROGRESSING
    # Proves self-approval succeeded without error


# =============================================================================
# 11. AUTHORITY BOUNDARIES (Approval does not bypass CanaryEvaluator)
# =============================================================================

def test_approval_decision_does_not_advance_canary_stages(mc_coordinator, single_cluster_coordinator, test_tenant):
    plan = make_test_plan(test_tenant)
    agg = mc_coordinator.create_multi_cluster_rollout(plan)

    mc_coordinator.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="approver-1",
        tenant_id=test_tenant,
    )

    rollout = single_cluster_coordinator._rollout_repo.list_rollouts(tenant_id=test_tenant)[0]
    # Rollout is in STAGE_1_CANARY_10
    assert rollout.current_stage == RolloutStage.STAGE_1_CANARY_10
    assert rollout.verified_weight == 10.0

    # Calling progress without CanaryEvaluator metric eligibility does not advance stage
    mc_coordinator.progress_multi_cluster_rollout(agg.plan_id, test_tenant)
    rollout_after = single_cluster_coordinator._rollout_repo.get_rollout(rollout.rollout_id, test_tenant)
    assert rollout_after.current_stage == RolloutStage.STAGE_1_CANARY_10


# =============================================================================
# 12. DEFAULT-DENY ACTUATION INVARIANT
# =============================================================================

def test_production_live_actuation_disabled_by_default_invariant():
    """
    Verify allow_live_canary_actuation remains strictly False across default executor instances.
    """
    from unittest.mock import MagicMock
    import inspect
    assert inspect.signature(KubernetesExecutor.__init__).parameters['allow_live_canary_actuation'].default is False
    executor = KubernetesExecutor(rollback_state_store=MagicMock())
    assert executor._allow_live_canary_actuation is False
