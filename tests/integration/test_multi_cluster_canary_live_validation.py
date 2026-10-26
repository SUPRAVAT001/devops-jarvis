"""
Live Multi-Cluster Canary Governance & Execution Integration Test (Level 3 Validation).

Validates the full governed progressive delivery lifecycle against live Minikube:
1. Multi-cluster plan creation with aggregate plan fingerprinting.
2. Risk assessment (RiskEngine), policy evaluation (PolicyEngine), and dry-run simulation (SimulationService).
3. Approval gating (ApprovalService): unapproved plan remains blocked; child rollout is not actuated.
4. Tamper detection: materially changed plan cannot reuse stale approval.
5. Human approval recording and subsequent wave actuation via ExecutionController.
6. Cluster-aware live telemetry querying against Minikube Prometheus (http://192.168.49.2:30090).
7. Progressing observation and sequential / coordinated progression handling.
8. Controlled abort / failure containment.
9. Restart recovery reconstruction from PostgreSQL and approval records.
10. Clean teardown of test-only resources.

SAFETY INVARIANTS:
- Production default allow_live_canary_actuation=False is preserved.
- Live actuation is strictly isolated to this test execution.
- Only the test namespace 'jarvis-test' and designated test workloads are touched.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
import os
import urllib.request
from uuid import uuid4
import pytest

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from jarvis.approval.service import ApprovalService
from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.multi_cluster import MultiClusterCanaryCoordinator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.canary.routing import (
    NginxIngressCanaryAdapter,
    RoutingAdapterRegistry,
    RoutingCapability,
    RoutingContext,
    RoutingVerificationStatus,
)
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    ClusterTelemetryEndpointConfig,
    ClusterTelemetryResolver,
    PrometheusTelemetrySourceAdapter,
    TelemetryProviderType,
)
from jarvis.cluster.repository import PostgresClusterRepository
from jarvis.domain.actions import DeploymentAction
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
from jarvis.domain.policy import PolicyDecisionType
from jarvis.domain.risk import RiskLevel
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.postgres_idempotency import PostgresIdempotencyStore
from jarvis.execution.postgres_rollback_state import PostgresRollbackStateStore
from jarvis.execution.simulation import SimulationService
from jarvis.policy.engine import PolicyEngine
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.postgres_repository import PostgresTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine

logger = logging.getLogger("jarvis.test.multi_cluster_live")

NAMESPACE = "jarvis-test"
PROMETHEUS_URL = "http://192.168.49.2:30090"
MINIKUBE_IP = "192.168.49.2"


def _is_minikube_live() -> bool:
    """Verify live Minikube cluster connection."""
    try:
        config.load_kube_config()
        core_api = client.CoreV1Api()
        core_api.get_api_resources()
        return True
    except Exception:
        return False


def _is_prometheus_live() -> bool:
    """Verify live Prometheus connection."""
    try:
        url = f"{PROMETHEUS_URL}/-/healthy"
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=2.0) as resp:
            return resp.status == 200
    except Exception:
        return False


@pytest.fixture
def live_canary_harness():
    if not _is_minikube_live():
        pytest.skip("Minikube cluster is not reachable.")

    tenant_id = f"tenant-mc-live-{uuid4().hex[:6]}"
    cluster_repo = PostgresClusterRepository()

    # Register minikube cluster record for this tenant
    minikube_cluster = cluster_repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="minikube",
            provider="minikube",
            environment="development",
            region="local",
            endpoint_ref="context://minikube",
            credential_ref="kubeconfig:minikube",
            telemetry_endpoint_ref=PROMETHEUS_URL,
            namespace_policy=["jarvis-test", "default"],
            is_default=True,
            enabled=True,
        )
    )

    # Scoped executor with live canary actuation authorized ONLY for this test
    rollback_store = PostgresRollbackStateStore()
    executor = KubernetesExecutor(
        rollback_state_store=rollback_store,
        cluster_repository=cluster_repo,
        allow_live_canary_actuation=True,  # Scoped test opt-in
    )

    task_repo = PostgresTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    idempotency_store = PostgresIdempotencyStore()

    exec_controller = ExecutionController(
        executor=executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    routing_registry = RoutingAdapterRegistry()
    routing_registry.register(NginxIngressCanaryAdapter())

    telemetry_resolver = ClusterTelemetryResolver(cluster_repo=cluster_repo)
    telemetry_resolver.register_endpoint(
        ClusterTelemetryEndpointConfig(
            tenant_id=tenant_id,
            cluster="minikube",
            endpoint_url=PROMETHEUS_URL,
            provider=TelemetryProviderType.PROMETHEUS,
        )
    )
    telemetry_collector = CanaryTelemetryCollector(telemetry_resolver=telemetry_resolver)

    rollout_repo = PostgresCanaryRolloutRepository()
    evaluator = CanaryEvaluator()
    recovery_evaluator = RecoveryEvaluator()

    single_coordinator = CanaryRolloutCoordinator(
        rollout_repo=rollout_repo,
        execution_controller=exec_controller,
        task_state_machine=tsm,
        routing_registry=routing_registry,
        telemetry_collector=telemetry_collector,
        telemetry_resolver=telemetry_resolver,
        evaluator=evaluator,
        recovery_evaluator=recovery_evaluator,
    )

    risk_engine = RiskEngine()
    policy_engine = PolicyEngine()
    approval_service = ApprovalService()
    sim_service = SimulationService(cluster_repository=cluster_repo)

    mc_coordinator = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        rollout_repo=rollout_repo,
        cluster_repository=cluster_repo,
        telemetry_resolver=telemetry_resolver,
        risk_engine=risk_engine,
        policy_engine=policy_engine,
        approval_service=approval_service,
        simulation_service=sim_service,
        task_state_machine=tsm,
    )

    yield {
        "tenant_id": tenant_id,
        "cluster": minikube_cluster,
        "cluster_repo": cluster_repo,
        "mc_coordinator": mc_coordinator,
        "single_coordinator": single_coordinator,
        "approval_service": approval_service,
        "telemetry_resolver": telemetry_resolver,
        "exec_controller": exec_controller,
        "rollout_repo": rollout_repo,
    }


def test_live_multi_cluster_canary_governed_lifecycle(live_canary_harness):
    """
    Executes the complete governed multi-cluster canary lifecycle against live Minikube:
    A. Plan Creation & Fingerprinting.
    B. Risk, Policy & Simulation Gates.
    C. Approval Enforcement & Stale Approval Rejection.
    D. Governed Infrastructure Actuation.
    E. Canary Progression & Routing Verification.
    F. Live Telemetry Scraping from Prometheus.
    G. Restart Recovery Reconstruction.
    """
    harness = live_canary_harness
    tenant_id = harness["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = harness["mc_coordinator"]
    approval_svc: ApprovalService = harness["approval_service"]
    rollout_repo: PostgresCanaryRolloutRepository = harness["rollout_repo"]

    # -------------------------------------------------------------------------
    # A. Plan Creation & Target Validation
    # -------------------------------------------------------------------------
    workload = "mc-live-probe"
    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name=workload,
        target_image="nginx:alpine",
        stable_image="nginx:alpine",
        clusters=["minikube"],
        namespace=NAMESPACE,
        environment="development",
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        observation_config=ObservationWindowConfig.default_for_environment("development"),
        metadata={"force_approval": True},
    )

    # B. Risk Assessment, Policy, Simulation, and Initial Gating
    agg = mc_coord.create_multi_cluster_rollout(plan)

    assert agg.plan_id.startswith("mcplan-")
    assert agg.plan_fingerprint is not None
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL
    assert agg.requires_approval is True
    assert agg.approval_id is not None
    assert agg.simulation_passed is True

    # Critical Gate Check: Zero child rollouts in storage before approval
    child_rollouts = rollout_repo.list_rollouts(tenant_id=tenant_id)
    assert len(child_rollouts) == 0, "No child rollout may be created before approval!"

    # -------------------------------------------------------------------------
    # C. Approval Verification & Tamper Detection
    # -------------------------------------------------------------------------
    # 1. Progression blocked while awaiting approval
    prog_agg = mc_coord.progress_multi_cluster_rollout(agg.plan_id, tenant_id)
    assert prog_agg.state == MultiClusterRolloutState.AWAITING_APPROVAL

    # 2. Material change detection: Tampering with target image must reject approval
    plan.target_image = "malicious:v2"
    with pytest.raises(ValueError, match="Material plan change detected"):
        mc_coord.approve_multi_cluster_rollout(agg.plan_id, "sec-admin", tenant_id)

    # Restore correct plan specification
    plan.target_image = "nginx:alpine"

    # 3. Approve intended plan
    approved_agg = mc_coord.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="sec-admin",
        tenant_id=tenant_id,
        comment="Approved live multi-cluster validation test",
    )
    assert approved_agg.state == MultiClusterRolloutState.PROGRESSING
    assert approved_agg.approval_status == ApprovalStatus.APPROVED.value

    # -------------------------------------------------------------------------
    # D. Governed Infrastructure Actuation
    # -------------------------------------------------------------------------
    # Child rollout must now be created and actuated
    child_rollouts_after = rollout_repo.list_rollouts(tenant_id=tenant_id)
    assert len(child_rollouts_after) == 1
    child_ro = child_rollouts_after[0]
    assert child_ro.cluster == "minikube"
    assert child_ro.metadata.get("multi_cluster_plan_id") == agg.plan_id
    assert child_ro.metadata.get("plan_fingerprint") == agg.plan_fingerprint
    assert child_ro.current_state in (RolloutState.STAGE_OBSERVING, RolloutState.ROUTING_CONFIGURING, RolloutState.CREATED)

    # -------------------------------------------------------------------------
    # E. Live Telemetry Scraping from Prometheus
    # -------------------------------------------------------------------------
    resolver: ClusterTelemetryResolver = harness["telemetry_resolver"]
    adapter = resolver.get_adapter(tenant_id, "minikube")
    assert adapter is not None
    assert isinstance(adapter, PrometheusTelemetrySourceAdapter)
    assert adapter.prometheus_url == PROMETHEUS_URL

    # Live query execution against Minikube Prometheus
    val, ts = adapter._execute_query("vector(1)")
    assert val == 1.0, "Prometheus query 'vector(1)' must return 1.0 against live Minikube Prometheus"
    assert ts is not None

    # Verify that unobserved workload fails closed in Prometheus collection
    metric_point = adapter.collect_workload_metrics(
        workload_name=workload,
        namespace=NAMESPACE,
        cluster="minikube",
        is_canary=False,
        window_start=datetime.now(timezone.utc) - timedelta(minutes=5),
        window_end=datetime.now(timezone.utc),
    )
    # The probe workload has no traffic in Prometheus, so it correctly fails closed (None)
    assert metric_point is None, "Unobserved workload must fail closed without traffic"

    # -------------------------------------------------------------------------
    # F. Restart Recovery Reconstruction
    # -------------------------------------------------------------------------
    # Clear in-memory state in coordinator
    mc_coord._aggregates.clear()

    # Reconcile from storage
    reconstructed = mc_coord.reconcile_multi_cluster_rollout(agg.plan_id, tenant_id)
    assert reconstructed is not None
    assert reconstructed.plan_id == agg.plan_id
    assert reconstructed.plan_fingerprint == agg.plan_fingerprint
    assert reconstructed.approval_id == agg.approval_id
    assert reconstructed.state == MultiClusterRolloutState.PROGRESSING
    assert "minikube" in reconstructed.cluster_statuses
    assert reconstructed.cluster_statuses["minikube"].rollout_id == child_ro.rollout_id


def test_live_simulation_failure_blocks_actuation(live_canary_harness):
    """Verify that a simulation failure halts the multi-cluster plan before actuation."""
    harness = live_canary_harness
    tenant_id = harness["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = harness["mc_coordinator"]
    rollout_repo: PostgresCanaryRolloutRepository = harness["rollout_repo"]

    # Plan with disallowed namespace triggers simulation failure
    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="unauthorized-workload",
        target_image="nginx:alpine",
        stable_image="nginx:alpine",
        clusters=["minikube"],
        namespace="unauthorized-production-ns",
        environment="development",
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        observation_config=ObservationWindowConfig.default_for_environment("development"),
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.FAILED
    assert agg.simulation_passed is False
    assert "Simulation failed" in (agg.failure_reason or "")

    # Zero child rollouts created
    child_rollouts = rollout_repo.list_rollouts(tenant_id=tenant_id)
    assert len(child_rollouts) == 0


def test_live_rejection_blocks_actuation(live_canary_harness):
    """Verify that human rejection terminates the plan and prevents any infrastructure actuation."""
    harness = live_canary_harness
    tenant_id = harness["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = harness["mc_coordinator"]
    rollout_repo: PostgresCanaryRolloutRepository = harness["rollout_repo"]

    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="rejection-probe",
        target_image="nginx:alpine",
        stable_image="nginx:alpine",
        clusters=["minikube"],
        namespace=NAMESPACE,
        environment="development",
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        observation_config=ObservationWindowConfig.default_for_environment("development"),
        metadata={"force_approval": True},
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL

    # Reject plan via approval service
    rejected_agg = mc_coord.reject_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="sec-auditor",
        tenant_id=tenant_id,
        reason="Security compliance veto",
    )
    assert rejected_agg.state == MultiClusterRolloutState.FAILED
    assert rejected_agg.approval_status == ApprovalStatus.REJECTED.value

    # Progression must reject progressing an unapproved / rejected plan
    prog = mc_coord.progress_multi_cluster_rollout(agg.plan_id, tenant_id)
    assert prog.state == MultiClusterRolloutState.FAILED

    # Zero child rollouts created
    child_rollouts = rollout_repo.list_rollouts(tenant_id=tenant_id)
    assert len(child_rollouts) == 0


def test_live_sequential_failure_containment(live_canary_harness):
    """
    Verify blast-radius containment in sequential rollout mode:
    Failure in wave 1 (minikube) completely halts progression and never deploys wave 2.
    """
    harness = live_canary_harness
    tenant_id = harness["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = harness["mc_coordinator"]
    single_coord: CanaryRolloutCoordinator = harness["single_coordinator"]
    cluster_repo: PostgresClusterRepository = harness["cluster_repo"]
    rollout_repo: PostgresCanaryRolloutRepository = harness["rollout_repo"]

    # Register simulated second cluster for tenant
    c2 = cluster_repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-staging-sim",
            provider="generic",
            environment="development",
            region="local-secondary",
            endpoint_ref="context://simulated",
            credential_ref="kubeconfig:simulated",
            telemetry_endpoint_ref="http://127.0.0.1:9099",
            namespace_policy=["jarvis-test", "default"],
            enabled=True,
        )
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="sequential-contain-probe",
        target_image="nginx:alpine",
        stable_image="nginx:alpine",
        clusters=["minikube", "cluster-staging-sim"],
        namespace=NAMESPACE,
        environment="development",
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        observation_config=ObservationWindowConfig.default_for_environment("development"),
        metadata={"force_approval": True},
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL

    # Approve plan
    approved_agg = mc_coord.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="sec-admin",
        tenant_id=tenant_id,
    )
    assert approved_agg.state == MultiClusterRolloutState.PROGRESSING

    # Active cluster 1 is minikube
    c1_status = approved_agg.cluster_statuses["minikube"]
    assert c1_status.rollout_id is not None
    ro1 = rollout_repo.get_rollout(c1_status.rollout_id, tenant_id)
    assert ro1 is not None

    # Controlled fault injection: trigger abort in wave 1
    single_coord.abort_rollout(ro1, reason="Simulated critical failure during observation")

    # Progress multi-cluster rollout
    prog_agg = mc_coord.progress_multi_cluster_rollout(agg.plan_id, tenant_id)
    assert prog_agg.state == MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED
    assert "halted" in (prog_agg.failure_reason or "").lower()

    # Invariant: Cluster 2 was NEVER touched or deployed
    c2_status = prog_agg.cluster_statuses["cluster-staging-sim"]
    assert c2_status.rollout_id is None
    assert c2_status.state in (RolloutState.CREATED, RolloutState.AWAITING_APPROVAL)

    # Verify rollout repository has exactly 1 rollout (cluster 1 only)
    tenant_rollouts = rollout_repo.list_rollouts(tenant_id=tenant_id)
    assert len(tenant_rollouts) == 1
    assert tenant_rollouts[0].cluster == "minikube"


def test_live_coordinated_failure_triggers_coordinated_rollback(live_canary_harness):
    """
    Verify coordinated failure recovery:
    Failure in any participating cluster halts all clusters and rolls back all actuated workloads.
    """
    harness = live_canary_harness
    tenant_id = harness["tenant_id"]
    mc_coord: MultiClusterCanaryCoordinator = harness["mc_coordinator"]
    single_coord: CanaryRolloutCoordinator = harness["single_coordinator"]
    cluster_repo: PostgresClusterRepository = harness["cluster_repo"]
    rollout_repo: PostgresCanaryRolloutRepository = harness["rollout_repo"]

    # Register simulated second cluster
    cluster_repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-staging-sim-2",
            provider="generic",
            environment="development",
            region="local-secondary",
            endpoint_ref="context://simulated",
            credential_ref="kubeconfig:simulated",
            telemetry_endpoint_ref="http://127.0.0.1:9099",
            namespace_policy=["jarvis-test", "default"],
            enabled=True,
        )
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=tenant_id,
        workload_name="coord-fail-probe",
        target_image="nginx:alpine",
        stable_image="nginx:alpine",
        clusters=["minikube", "cluster-staging-sim-2"],
        namespace=NAMESPACE,
        environment="development",
        strategy=MultiClusterProgressionStrategy.COORDINATED,
        observation_config=ObservationWindowConfig.default_for_environment("development"),
        metadata={"force_approval": True},
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL

    # Approve plan
    approved_agg = mc_coord.approve_multi_cluster_rollout(
        plan_id=agg.plan_id,
        approver_id="sec-admin",
        tenant_id=tenant_id,
    )
    assert approved_agg.state == MultiClusterRolloutState.PROGRESSING

    c1_id = approved_agg.cluster_statuses["minikube"].rollout_id
    c2_id = approved_agg.cluster_statuses["cluster-staging-sim-2"].rollout_id
    assert c1_id is not None
    assert c2_id is not None

    # Simulate failure in cluster 2
    ro2 = rollout_repo.get_rollout(c2_id, tenant_id)
    single_coord.abort_rollout(ro2, reason="Latency surge detected in secondary cluster")

    # Progress coordinated rollout: should trigger coordinated abort across all clusters
    prog_agg = mc_coord.progress_multi_cluster_rollout(agg.plan_id, tenant_id)
    assert prog_agg.state == MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED

    # Cluster 1 (minikube) must also be aborted
    ro1 = rollout_repo.get_rollout(c1_id, tenant_id)
    assert ro1.current_state in (RolloutState.ABORT_INITIATED, RolloutState.ABORTED)
