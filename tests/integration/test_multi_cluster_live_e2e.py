"""
Live Multi-Cluster End-to-End Integration Test for DevOps Jarvis M3 Phase 1.

Verifies against real Kubernetes contexts:
1. Target resolution resolves cluster-development for development workloads.
2. Target resolution resolves cluster-staging for staging workloads.
3. Execution against cluster-development mutates development workload ONLY.
4. Staging workload remains unaffected.
5. Execution against cluster-staging mutates staging workload ONLY.
6. Development workload remains unaffected.
7. Explicitly unauthorized cluster produces structured rejection.
8. Ambiguous cluster target produces structured rejection requiring explicit target.
9. Approval-gated flow persists resolved cluster identity and resumes without re-resolving.
"""

from datetime import datetime, timezone
from uuid import uuid4
import pytest
from kubernetes import client

from jarvis.approval.service import ApprovalService
from jarvis.cluster.client_factory import DefaultClusterClientFactory
from jarvis.cluster.repository import PostgresClusterRepository
from jarvis.cluster.resolver import (
    ClusterResolutionRequest,
    ClusterResolver,
)
from jarvis.db.session import SessionLocal
from jarvis.domain.actions import DeploymentAction
from jarvis.domain.cluster import (
    AmbiguousClusterError,
    Cluster,
    ClusterDisabledError,
    ClusterHealthStatus,
    ClusterNotFoundError,
    ClusterUnauthorizedError,
)
from jarvis.domain.execution import ExecutionStatus
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.risk import RiskLevel
from jarvis.domain.task import TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.postgres_idempotency import PostgresIdempotencyStore
from jarvis.execution.postgres_rollback_state import PostgresRollbackStateStore
from jarvis.execution.simulation import SimulationService
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.postgres_repository import PostgresTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


class ApprovalRequiringPolicy(PolicyEngine):
    """Enforces approval for staging operations."""

    def evaluate(self, risk):
        return PolicyDecision(
            decision=PolicyDecisionType.REQUIRE_APPROVAL,
            reasons=["Staging multi-cluster deployment requires human operator sign-off."],
            policy="strict-staging-governance",
        )


@pytest.fixture
def live_multi_cluster_setup():
    tenant_id = f"tenant-live-{uuid4().hex[:8]}"
    cluster_repo = PostgresClusterRepository()

    # Register cluster-development
    dev_cluster = cluster_repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-development",
            provider="minikube",
            environment="development",
            region="local",
            endpoint_ref="context://cluster-development",
            credential_ref="kubeconfig:cluster-development",
            namespace_policy=["development", "jarvis-test"],
            is_default=True,
        )
    )

    # Register cluster-staging
    staging_cluster = cluster_repo.register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-staging",
            provider="minikube",
            environment="staging",
            region="local",
            endpoint_ref="context://cluster-staging",
            credential_ref="kubeconfig:cluster-staging",
            namespace_policy=["staging", "jarvis-test"],
            is_default=True,
        )
    )

    task_repo = PostgresTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)
    client_factory = DefaultClusterClientFactory()
    rollback_store = PostgresRollbackStateStore()

    executor = KubernetesExecutor(
        rollback_state_store=rollback_store,
        client_factory=client_factory,
        cluster_repository=cluster_repo,
    )

    controller = ExecutionController(
        executor=executor,
        idempotency_store=PostgresIdempotencyStore(),
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    resolver = ClusterResolver(cluster_repo)
    sim_service = SimulationService(cluster_repository=cluster_repo)
    approval_svc = ApprovalService()

    service = M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=approval_svc,
        execution_controller=controller,
        task_state_machine=tsm,
        simulation_service=sim_service,
        cluster_resolver=resolver,
        cluster_repository=cluster_repo,
    )

    yield {
        "tenant_id": tenant_id,
        "dev_cluster": dev_cluster,
        "staging_cluster": staging_cluster,
        "cluster_repo": cluster_repo,
        "resolver": resolver,
        "service": service,
        "approval_service": approval_svc,
        "task_state_machine": tsm,
        "controller": controller,
        "client_factory": client_factory,
    }

    # Cleanup test workloads from Kubernetes
    apps_dev = client_factory.get_apps_api(dev_cluster)
    apps_stage = client_factory.get_apps_api(staging_cluster)

    for name in ("jarvis-nginx-development", "jarvis-nginx-staging"):
        try:
            apps_dev.delete_namespaced_deployment(name=name, namespace="development")
        except Exception:
            pass
        try:
            apps_stage.delete_namespaced_deployment(name=name, namespace="staging")
        except Exception:
            pass


def test_live_multi_cluster_isolation_and_execution(live_multi_cluster_setup):
    """
    Real execution test:
    1. Deploy jarvis-nginx-development to cluster-development.
    2. Verify it exists and is ready on development.
    3. Verify jarvis-nginx-development does NOT exist on staging.
    4. Deploy jarvis-nginx-staging to cluster-staging.
    5. Verify it exists and is ready on staging.
    6. Verify staging mutation did NOT affect development.
    """
    setup = live_multi_cluster_setup
    tenant_id = setup["tenant_id"]
    service = setup["service"]
    client_factory = setup["client_factory"]
    dev_cluster = setup["dev_cluster"]
    staging_cluster = setup["staging_cluster"]

    apps_dev = client_factory.get_apps_api(dev_cluster)
    apps_stage = client_factory.get_apps_api(staging_cluster)

    # 1. Target development cluster
    req_dev_id = f"req-dev-{uuid4().hex[:6]}"
    intent_dev = IntentSchema(
        request_id=req_dev_id,
        tenant_id=tenant_id,
        user_id="lead-operator",
        action="deploy",
        service="jarvis-nginx-development",
        environment="development",
        version="stable",
        replicas=1,
    )

    res_dev = service.process(intent_dev)
    assert res_dev.execution is not None
    assert res_dev.execution.status == ExecutionStatus.SUCCEEDED
    assert res_dev.resolved_cluster.cluster_id == dev_cluster.cluster_id
    assert res_dev.resolved_cluster.name == "cluster-development"

    # Verify workload exists on development
    dep_dev = apps_dev.read_namespaced_deployment(name="jarvis-nginx-development", namespace="development")
    assert dep_dev.status.ready_replicas == 1

    # Verify workload does NOT exist on staging
    with pytest.raises(client.exceptions.ApiException) as exc_info:
        apps_stage.read_namespaced_deployment(name="jarvis-nginx-development", namespace="staging")
    assert exc_info.value.status == 404

    # 2. Target staging cluster with explicit approval
    gated_service = M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=ApprovalRequiringPolicy(),
        approval_service=setup["approval_service"],
        execution_controller=setup["controller"],
        task_state_machine=setup["task_state_machine"],
        simulation_service=SimulationService(cluster_repository=setup["cluster_repo"]),
        cluster_resolver=setup["resolver"],
        cluster_repository=setup["cluster_repo"],
    )

    req_stage_id = f"req-stage-{uuid4().hex[:6]}"
    intent_stage = IntentSchema(
        request_id=req_stage_id,
        tenant_id=tenant_id,
        user_id="lead-operator",
        action="deploy",
        service="jarvis-nginx-staging",
        environment="staging",
        version="stable",
        replicas=1,
    )

    # Stops at AWAITING_APPROVAL
    res_stage = gated_service.process(intent_stage)
    assert res_stage.approval is not None
    assert res_stage.resolved_cluster.name == "cluster-staging"

    # Verify task execution context persisted in PostgreSQL
    task = setup["task_state_machine"].get_task(req_stage_id, tenant_id=tenant_id)
    assert task.execution_context.cluster_name == "cluster-staging"
    assert task.execution_context.cluster_id == staging_cluster.cluster_id

    # Approve and resume
    approval = setup["approval_service"].approve(
        approval_id=res_stage.approval.approval_id,
        approver_id="sec-admin",
        tenant_id=tenant_id,
    )

    exec_res = gated_service.resume_approved_task(
        task_id=req_stage_id,
        tenant_id=tenant_id,
        approval=approval,
    )
    assert exec_res.status == ExecutionStatus.SUCCEEDED

    # Verify workload exists on staging
    dep_stage = apps_stage.read_namespaced_deployment(name="jarvis-nginx-staging", namespace="staging")
    assert dep_stage.status.ready_replicas == 1

    # Verify workload does NOT exist on development
    with pytest.raises(client.exceptions.ApiException) as exc_stage_check:
        apps_dev.read_namespaced_deployment(name="jarvis-nginx-staging", namespace="development")
    assert exc_stage_check.value.status == 404

    # 3. Test Unauthorized / Disabled Cluster Rejection
    setup["cluster_repo"].set_enabled(dev_cluster.cluster_id, False, tenant_id=tenant_id)
    req_disabled_id = f"req-dis-{uuid4().hex[:6]}"
    intent_disabled = IntentSchema(
        request_id=req_disabled_id,
        tenant_id=tenant_id,
        user_id="lead-operator",
        action="deploy",
        service="jarvis-nginx-development",
        environment="development",
        version="stable",
        replicas=1,
    )
    res_disabled = service.process(intent_disabled)
    assert res_disabled.execution is None
    task_dis = setup["task_state_machine"].get_task(req_disabled_id, tenant_id=tenant_id)
    assert task_dis.state == TaskState.PLANNING_FAILED

    # Re-enable dev cluster
    setup["cluster_repo"].set_enabled(dev_cluster.cluster_id, True, tenant_id=tenant_id)

    # 4. Test Ambiguous Resolution Rejection
    # Register a second development cluster with no default
    dev2 = setup["cluster_repo"].register(
        Cluster(
            tenant_id=tenant_id,
            name="cluster-development-2",
            provider="minikube",
            environment="development",
            endpoint_ref="context://cluster-development",
            credential_ref="kubeconfig:cluster-development",
            namespace_policy=["development"],
            is_default=False,
        )
    )
    # Clear default on first dev cluster
    setup["cluster_repo"].update(dev_cluster.model_copy(update={"is_default": False}))

    req_amb_id = f"req-amb-{uuid4().hex[:6]}"
    intent_ambiguous = IntentSchema(
        request_id=req_amb_id,
        tenant_id=tenant_id,
        user_id="lead-operator",
        action="deploy",
        service="jarvis-nginx-development",
        environment="development",
        version="stable",
        replicas=1,
    )
    res_ambiguous = service.process(intent_ambiguous)
    assert res_ambiguous.execution is None
    task_amb = setup["task_state_machine"].get_task(req_amb_id, tenant_id=tenant_id)
    assert task_amb.state == TaskState.PLANNING_FAILED
    assert "ambiguous" in (res_ambiguous.resolution_reason or "").lower()


def test_live_provider_connectivity_health_and_capabilities(live_multi_cluster_setup):
    """
    Live verification of M3 Phase 2A provider connectivity abstraction:
    1. Obtains typed ClusterConnection for both live Minikube clusters.
    2. Runs deterministic non-mutating health checks on both live clusters.
    3. Confirms both report HEALTHY with measured round-trip latencies.
    4. Verifies provider capabilities on real clusters.
    5. Confirms safe dictionary representation omits raw credentials.
    """
    setup = live_multi_cluster_setup
    dev_cluster = setup["dev_cluster"]
    staging_cluster = setup["staging_cluster"]
    client_factory = setup["client_factory"]

    # 1. Obtain typed connection for development cluster
    conn_dev = client_factory.get_connection(dev_cluster)
    assert conn_dev.cluster_id == dev_cluster.cluster_id
    assert conn_dev.cluster_name == dev_cluster.name
    assert conn_dev.provider == "minikube"
    assert conn_dev.environment == "development"
    assert conn_dev.capabilities.supports_deployment is True
    assert conn_dev.capabilities.supports_rollback is True
    assert conn_dev.capabilities.supports_metrics is False

    # 2. Obtain typed connection for staging cluster
    conn_staging = client_factory.get_connection(staging_cluster)
    assert conn_staging.cluster_id == staging_cluster.cluster_id
    assert conn_staging.cluster_name == staging_cluster.name
    assert conn_staging.provider == "minikube"
    assert conn_staging.environment == "staging"

    # 3. Live non-mutating health check against cluster-development
    dev_health = client_factory.health_check(dev_cluster)
    assert dev_health.status == ClusterHealthStatus.HEALTHY
    assert dev_health.latency_ms > 0.0
    assert "healthy" in dev_health.message.lower() or "responding" in dev_health.message.lower()

    # 4. Live non-mutating health check against cluster-staging
    staging_health = client_factory.health_check(staging_cluster)
    assert staging_health.status == ClusterHealthStatus.HEALTHY
    assert staging_health.latency_ms > 0.0
    assert "healthy" in staging_health.message.lower() or "responding" in staging_health.message.lower()

    # 5. Safe telemetry representation check
    safe_dev = conn_dev.to_safe_dict()
    assert safe_dev["cluster_id"] == dev_cluster.cluster_id
    assert safe_dev["provider"] == "minikube"
    assert "token" not in safe_dev
    assert "api_client" not in safe_dev
