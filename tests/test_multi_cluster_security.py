"""
Multi-Cluster Security Invariant Test Suite for DevOps Jarvis M3 Phase 1.

Explicitly tests and verifies:
1. Cross-tenant cluster access rejected.
2. Disabled cluster rejected.
3. Unauthorized environment rejected.
4. Unauthorized namespace rejected.
5. Ambiguous cluster resolution rejected.
6. Arbitrary cluster endpoint rejected.
7. Arbitrary credential reference rejected.
8. User cannot inject kubeconfig path.
9. User cannot inject Kubernetes API URL.
10. LLM output cannot directly select credentials.
11. Simulation cluster must equal execution cluster.
12. Cluster A request cannot mutate cluster B.
13. Cluster identity survives approval pause/resume.
14. Cluster identity survives process restart.
15. Idempotency remains target-aware.
16. No shell/kubectl backdoor introduced.
17. No force-cluster query parameter exists.
"""

from unittest.mock import MagicMock
from uuid import uuid4
import pytest
from fastapi.testclient import TestClient
import jwt

from jarvis.api.app import app
from jarvis.approval.service import ApprovalService
from jarvis.cluster.client_factory import DefaultClusterClientFactory
from jarvis.cluster.repository import InMemoryClusterRepository
from jarvis.cluster.resolver import (
    ClusterResolutionRequest,
    ClusterResolver,
)
from jarvis.domain.actions import ActionType, DeploymentAction, RollbackAction
from jarvis.domain.approval import ApprovalStatus
from jarvis.domain.cluster import (
    AmbiguousClusterError,
    Cluster,
    ClusterDisabledError,
    ClusterNotFoundError,
    ClusterUnauthorizedError,
    InvalidClusterConfigurationError,
)
from jarvis.domain.execution import (
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
)
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.risk import RiskLevel
from jarvis.domain.task import ExecutionContext, Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.rollback_state import InMemoryRollbackStateStore
from jarvis.execution.simulation import SimulationService
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


@pytest.fixture(autouse=True)
def setup_jwt_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


class ApprovalRequiringPolicyEngine(PolicyEngine):
    def evaluate(self, risk):
        return PolicyDecision(
            decision=PolicyDecisionType.REQUIRE_APPROVAL,
            reasons=["High-risk change management policy requires operator approval."],
            policy="strict-change-management",
        )


def make_token(tenant_id: str = "tenant-sec", user_id: str = "user-sec") -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id},
        SECRET,
        algorithm="HS256",
    )


def make_action(
    *,
    tenant_id: str = "tenant-sec",
    cluster: str = "cluster-dev",
    namespace: str = "development",
    task_id: str = "task-sec-1",
    idempotency_key: str = "idem-sec-1",
) -> DeploymentAction:
    return DeploymentAction(
        action_id=f"{task_id}:deploy",
        action_type=ActionType.DEPLOY_WORKLOAD,
        tenant_id=tenant_id,
        task_id=task_id,
        schema_version="1.0",
        idempotency_key=idempotency_key,
        cluster=cluster,
        namespace=namespace,
        workload_name="nginx",
        image_repository="nginx",
        image_tag="1.25.0",
        replicas=1,
        strategy="ROLLING",
        requested_by=uuid4(),
    )


# ------------------------------------------------------------------------------
# Invariant 1: Cross-tenant cluster access rejected
# ------------------------------------------------------------------------------
def test_invariant_1_cross_tenant_cluster_access_rejected():
    repo = InMemoryClusterRepository()
    cluster_a = repo.register(
        Cluster(
            tenant_id="tenant-victim",
            name="victim-prod-cluster",
            environment="production",
            endpoint_ref="local://prod",
            credential_ref="kubeconfig:prod",
        )
    )

    resolver = ClusterResolver(repo)
    # Attacker tenant tries to resolve victim's cluster
    with pytest.raises(ClusterNotFoundError):
        resolver.resolve(
            ClusterResolutionRequest(
                tenant_id="tenant-attacker",
                environment="production",
                explicit_cluster_id=cluster_a.cluster_id,
            )
        )

    with pytest.raises(ClusterNotFoundError):
        resolver.resolve(
            ClusterResolutionRequest(
                tenant_id="tenant-attacker",
                environment="production",
                explicit_cluster_name="victim-prod-cluster",
            )
        )


# ------------------------------------------------------------------------------
# Invariant 2: Disabled cluster rejected
# ------------------------------------------------------------------------------
def test_invariant_2_disabled_cluster_rejected():
    repo = InMemoryClusterRepository()
    disabled_cluster = repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="cluster-offline",
            environment="development",
            endpoint_ref="local://offline",
            credential_ref="kubeconfig:offline",
            enabled=False,
        )
    )

    resolver = ClusterResolver(repo)
    with pytest.raises(ClusterDisabledError, match="disabled"):
        resolver.resolve(
            ClusterResolutionRequest(
                tenant_id="tenant-sec",
                environment="development",
                explicit_cluster_id=disabled_cluster.cluster_id,
            )
        )


# ------------------------------------------------------------------------------
# Invariant 3: Unauthorized environment rejected
# ------------------------------------------------------------------------------
def test_invariant_3_unauthorized_environment_rejected():
    repo = InMemoryClusterRepository()
    dev_cluster = repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="cluster-dev",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="kubeconfig:dev",
        )
    )

    resolver = ClusterResolver(repo)
    # Attempting to target production on a development cluster
    with pytest.raises(ClusterUnauthorizedError, match="does not match requested environment"):
        resolver.resolve(
            ClusterResolutionRequest(
                tenant_id="tenant-sec",
                environment="production",
                explicit_cluster_id=dev_cluster.cluster_id,
            )
        )


# ------------------------------------------------------------------------------
# Invariant 4: Unauthorized namespace rejected
# ------------------------------------------------------------------------------
def test_invariant_4_unauthorized_namespace_rejected():
    repo = InMemoryClusterRepository()
    cluster = repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="cluster-restricted",
            environment="development",
            endpoint_ref="local://restricted",
            credential_ref="kubeconfig:restricted",
            namespace_policy=["dev-app", "dev-test"],
        )
    )

    resolver = ClusterResolver(repo)
    with pytest.raises(ClusterUnauthorizedError, match="Namespace 'kube-system' is not permitted"):
        resolver.resolve(
            ClusterResolutionRequest(
                tenant_id="tenant-sec",
                environment="development",
                explicit_cluster_id=cluster.cluster_id,
                namespace="kube-system",
            )
        )


# ------------------------------------------------------------------------------
# Invariant 5: Ambiguous cluster resolution rejected
# ------------------------------------------------------------------------------
def test_invariant_5_ambiguous_cluster_resolution_rejected():
    repo = InMemoryClusterRepository()
    repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="dev-cluster-east",
            environment="development",
            endpoint_ref="local://east",
            credential_ref="kubeconfig:east",
            is_default=False,
        )
    )
    repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="dev-cluster-west",
            environment="development",
            endpoint_ref="local://west",
            credential_ref="kubeconfig:west",
            is_default=False,
        )
    )

    resolver = ClusterResolver(repo)
    with pytest.raises(AmbiguousClusterError, match="Ambiguous cluster resolution"):
        resolver.resolve(
            ClusterResolutionRequest(
                tenant_id="tenant-sec",
                environment="development",
            )
        )


# ------------------------------------------------------------------------------
# Invariant 6: Arbitrary cluster endpoint rejected
# ------------------------------------------------------------------------------
def test_invariant_6_arbitrary_cluster_endpoint_rejected():
    with pytest.raises(ValueError, match="prohibited characters"):
        Cluster(
            tenant_id="tenant-sec",
            name="bad-endpoint-1",
            environment="development",
            endpoint_ref="https://evil.internal.corp/k8s; touch /tmp/pwned",
            credential_ref="kubeconfig:dev",
        )


# ------------------------------------------------------------------------------
# Invariant 7: Arbitrary credential reference rejected
# ------------------------------------------------------------------------------
def test_invariant_7_arbitrary_credential_reference_rejected():
    with pytest.raises(ValueError, match="Raw credentials or kubeconfig content cannot be stored"):
        Cluster(
            tenant_id="tenant-sec",
            name="bad-creds-1",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQ...",
        )


# ------------------------------------------------------------------------------
# Invariant 8: User cannot inject kubeconfig path
# ------------------------------------------------------------------------------
def test_invariant_8_user_cannot_inject_kubeconfig_path():
    with pytest.raises(ValueError, match="Direct filesystem path"):
        Cluster(
            tenant_id="tenant-sec",
            name="bad-kubeconfig-path",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="/home/attacker/.kube/config",
        )


# ------------------------------------------------------------------------------
# Invariant 9: User cannot inject Kubernetes API URL
# ------------------------------------------------------------------------------
def test_invariant_9_user_cannot_inject_kubernetes_api_url():
    with pytest.raises(ValueError):
        Cluster(
            tenant_id="tenant-sec",
            name="injected-url",
            environment="development",
            endpoint_ref="http://169.254.169.254/latest/meta-data/",
            credential_ref="kubeconfig:dev",
        )


# ------------------------------------------------------------------------------
# Invariant 10: LLM output cannot directly select credentials
# ------------------------------------------------------------------------------
def test_invariant_10_llm_cannot_select_credentials():
    # LLM outputs IntentSchema only. IntentSchema has NO credential fields.
    intent = IntentSchema(
        request_id="req-llm-1",
        tenant_id="tenant-sec",
        user_id="user-1",
        action="deploy",
        service="nginx",
        environment="development",
        version="1.0.0",
    )
    assert not hasattr(intent, "credential_ref")
    assert not hasattr(intent, "kubeconfig")
    assert not hasattr(intent, "token")


# ------------------------------------------------------------------------------
# Invariant 11: Simulation cluster must equal execution cluster
# ------------------------------------------------------------------------------
def test_invariant_11_simulation_cluster_must_equal_execution_cluster():
    repo = InMemoryClusterRepository()
    cluster_a = repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="cluster-a",
            environment="development",
            endpoint_ref="local://a",
            credential_ref="kubeconfig:a",
        )
    )
    cluster_b = repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="cluster-b",
            environment="development",
            endpoint_ref="local://b",
            credential_ref="kubeconfig:b",
        )
    )

    sim_service = SimulationService(cluster_repository=repo)
    task_repo = InMemoryTaskRepository()
    task_repo.create(
        Task(task_id="task-sim-1", tenant_id="tenant-sec", user_id="user-1", state=TaskState.EXECUTING)
    )
    fake_executor = MagicMock()
    fake_executor.execute.return_value = ExecutionResult(
        task_id="task-sim-1", action_id="act-1", status=ExecutionStatus.SUCCEEDED, message="ok"
    )

    controller = ExecutionController(
        executor=fake_executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=task_repo,
        cluster_repository=repo,
    )

    action = make_action(tenant_id="tenant-sec", cluster="cluster-a", task_id="task-sim-1")

    # Simulate against cluster A
    sim_res = sim_service.simulate(action, cluster=cluster_a)
    assert sim_res.passed is True

    # If execution targets cluster B with action specifying cluster A, controller rejects!
    req = ExecutionRequest(
        task_id="task-sim-1",
        tenant_id="tenant-sec",
        action=action,
        policy_decision=PolicyDecision(decision=PolicyDecisionType.ALLOW, reasons=["Allowed by test policy."], policy="allow"),
    )
    with pytest.raises(PermissionError, match="does not match authorized target cluster"):
        controller.execute(req, cluster=cluster_b)


# ------------------------------------------------------------------------------
# Invariant 12: Cluster A request cannot mutate cluster B
# ------------------------------------------------------------------------------
def test_invariant_12_cluster_a_request_cannot_mutate_cluster_b():
    factory = DefaultClusterClientFactory()
    cluster_a_apps = MagicMock()
    cluster_b_apps = MagicMock()

    factory.register_test_client("cluster-a", apps_api=cluster_a_apps)
    factory.register_test_client("cluster-b", apps_api=cluster_b_apps)

    repo = InMemoryClusterRepository()
    c_a = repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="cluster-a",
            environment="development",
            endpoint_ref="local://a",
            credential_ref="kubeconfig:a",
        )
    )
    c_b = repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="cluster-b",
            environment="development",
            endpoint_ref="local://b",
            credential_ref="kubeconfig:b",
        )
    )

    executor = KubernetesExecutor(
        rollback_state_store=InMemoryRollbackStateStore(),
        client_factory=factory,
        cluster_repository=repo,
    )

    ready_dep = MagicMock()
    ready_dep.spec.replicas = 1
    ready_dep.status.ready_replicas = 1
    cluster_a_apps.read_namespaced_deployment.return_value = ready_dep

    action_a = make_action(tenant_id="tenant-sec", cluster="cluster-a", task_id="task-12a")
    executor.execute(action_a, cluster=c_a)

    # Cluster A apps API received call
    assert cluster_a_apps.patch_namespaced_deployment.called or cluster_a_apps.create_namespaced_deployment.called
    # Cluster B apps API MUST NOT have been called!
    assert not cluster_b_apps.patch_namespaced_deployment.called
    assert not cluster_b_apps.create_namespaced_deployment.called


# ------------------------------------------------------------------------------
# Invariant 13: Cluster identity survives approval pause/resume
# ------------------------------------------------------------------------------
def test_invariant_13_cluster_identity_survives_approval_pause_resume():
    repo = InMemoryClusterRepository()
    cluster_stage = repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="cluster-stage-01",
            environment="staging",
            endpoint_ref="local://stage",
            credential_ref="kubeconfig:stage",
            is_default=True,
        )
    )

    task_repo = InMemoryTaskRepository()
    tsm = TaskStateMachine(repository=task_repo)

    fake_executor = MagicMock()
    fake_executor.execute.return_value = ExecutionResult(
        task_id="req-stage-1", action_id="act-1", status=ExecutionStatus.SUCCEEDED, message="deployed"
    )

    controller = ExecutionController(
        executor=fake_executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=task_repo,
        cluster_repository=repo,
    )

    approval_service = ApprovalService()

    service = M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=ApprovalRequiringPolicyEngine(),
        approval_service=approval_service,
        execution_controller=controller,
        task_state_machine=tsm,
        simulation_service=SimulationService(cluster_repository=repo),
        cluster_resolver=ClusterResolver(repo),
        cluster_repository=repo,
    )

    intent = IntentSchema(
        request_id="req-stage-1",
        tenant_id="tenant-sec",
        user_id="operator",
        action="deploy",
        service="nginx",
        environment="staging",
        version="1.25.0",
    )

    # Process: stops at AWAITING_APPROVAL because ApprovalRequiringPolicyEngine requires approval
    res = service.process(intent)
    assert res.approval is not None

    task = tsm.get_task("req-stage-1", tenant_id="tenant-sec")
    assert task.state == TaskState.AWAITING_APPROVAL
    assert task.execution_context.cluster_name == "cluster-stage-01"
    assert task.execution_context.cluster_id == cluster_stage.cluster_id

    # Human approves
    approval = approval_service.approve(
        approval_id=res.approval.approval_id,
        approver_id="security-lead",
        tenant_id="tenant-sec",
    )

    # Resume approved task
    exec_res = service.resume_approved_task(
        task_id="req-stage-1",
        tenant_id="tenant-sec",
        approval=approval,
    )
    assert exec_res.status == ExecutionStatus.SUCCEEDED

    # Verify controller executed against cluster-stage-01
    call_args = fake_executor.execute.call_args
    passed_action = call_args[0][0]
    passed_cluster = call_args[1].get("cluster")
    assert passed_action.cluster == "cluster-stage-01"
    assert passed_cluster.cluster_id == cluster_stage.cluster_id


# ------------------------------------------------------------------------------
# Invariant 14: Cluster identity survives process restart
# ------------------------------------------------------------------------------
def test_invariant_14_cluster_identity_survives_process_restart():
    # Simulate process restart by reloading task from repository into a new service instance
    repo = InMemoryClusterRepository()
    cluster = repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="cluster-persisted",
            environment="staging",
            endpoint_ref="local://persisted",
            credential_ref="kubeconfig:persisted",
        )
    )

    task_repo = InMemoryTaskRepository()
    action = make_action(
        tenant_id="tenant-sec",
        cluster="cluster-persisted",
        namespace="staging",
        task_id="task-restart-1",
    )

    task = Task(
        task_id="task-restart-1",
        tenant_id="tenant-sec",
        user_id="user-1",
        state=TaskState.AWAITING_APPROVAL,
        execution_context=ExecutionContext(
            actions=[action],
            rollback_plan=[],
            policy_decision=PolicyDecision(decision=PolicyDecisionType.REQUIRE_APPROVAL, reasons=["Awaiting operator approval."], policy="test"),
            cluster_id=cluster.cluster_id,
            cluster_name=cluster.name,
        ),
    )
    task_repo.create(task)

    # New service instance simulating restart
    tsm_restarted = TaskStateMachine(repository=task_repo)
    fake_executor = MagicMock()
    fake_executor.execute.return_value = ExecutionResult(
        task_id="task-restart-1", action_id="act-1", status=ExecutionStatus.SUCCEEDED, message="ok"
    )
    controller_restarted = ExecutionController(
        executor=fake_executor,
        idempotency_store=InMemoryIdempotencyStore(),
        task_repository=task_repo,
        cluster_repository=repo,
    )

    service_restarted = M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        execution_controller=controller_restarted,
        task_state_machine=tsm_restarted,
        simulation_service=SimulationService(cluster_repository=repo),
        cluster_resolver=ClusterResolver(repo),
        cluster_repository=repo,
    )

    exec_res = service_restarted.resume_approved_task(task_id="task-restart-1", tenant_id="tenant-sec")
    assert exec_res.status == ExecutionStatus.SUCCEEDED
    assert fake_executor.execute.call_args[1]["cluster"].name == "cluster-persisted"


# ------------------------------------------------------------------------------
# Invariant 15: Idempotency remains target-aware
# ------------------------------------------------------------------------------
def test_invariant_15_idempotency_remains_target_aware():
    repo = InMemoryClusterRepository()
    c_a = repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="cluster-alpha",
            environment="development",
            endpoint_ref="local://a",
            credential_ref="kubeconfig:a",
        )
    )
    c_b = repo.register(
        Cluster(
            tenant_id="tenant-sec",
            name="cluster-beta",
            environment="development",
            endpoint_ref="local://b",
            credential_ref="kubeconfig:b",
        )
    )

    task_repo = InMemoryTaskRepository()
    task_repo.create(Task(task_id="task-idem", tenant_id="tenant-sec", user_id="u", state=TaskState.EXECUTING))

    executor = MagicMock()
    executor.execute.side_effect = [
        ExecutionResult(task_id="task-idem", action_id="act-1", status=ExecutionStatus.SUCCEEDED, message="Executed on A"),
        ExecutionResult(task_id="task-idem", action_id="act-2", status=ExecutionStatus.SUCCEEDED, message="Executed on B"),
    ]

    idempotency_store = InMemoryIdempotencyStore()
    controller = ExecutionController(
        executor=executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=repo,
    )

    action_a = make_action(tenant_id="tenant-sec", cluster="cluster-alpha", task_id="task-idem", idempotency_key="same-key")
    action_b = make_action(tenant_id="tenant-sec", cluster="cluster-beta", task_id="task-idem", idempotency_key="same-key")

    req_a = ExecutionRequest(
        task_id="task-idem",
        tenant_id="tenant-sec",
        action=action_a,
        policy_decision=PolicyDecision(decision=PolicyDecisionType.ALLOW, reasons=["Allowed by test policy."], policy="allow"),
    )
    req_b = ExecutionRequest(
        task_id="task-idem",
        tenant_id="tenant-sec",
        action=action_b,
        policy_decision=PolicyDecision(decision=PolicyDecisionType.ALLOW, reasons=["Allowed by test policy."], policy="allow"),
    )

    res_a = controller.execute(req_a, cluster=c_a)
    assert res_a.message == "Executed on A"

    # Action targeting Cluster B must NOT return cached result from Cluster A despite sharing the same base key!
    res_b = controller.execute(req_b, cluster=c_b)
    assert res_b.message == "Executed on B"
    assert executor.execute.call_count == 2


# ------------------------------------------------------------------------------
# Invariant 16: No shell/kubectl backdoor introduced
# ------------------------------------------------------------------------------
def test_invariant_16_no_shell_kubectl_backdoor():
    import ast
    import inspect
    import jarvis.execution.kubernetes_executor as k8s_mod

    tree = ast.parse(inspect.getsource(k8s_mod))
    imported = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.append(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.module:
                imported.append(node.module)

    assert "subprocess" not in imported
    assert "os.system" not in inspect.getsource(k8s_mod)


# ------------------------------------------------------------------------------
# Invariant 17: No force-cluster query parameter exists
# ------------------------------------------------------------------------------
def test_invariant_17_no_force_cluster_parameter():
    test_client = TestClient(app)
    token = make_token(tenant_id="tenant-sec")
    headers = {"Authorization": f"Bearer {token}"}

    # Query with force_cluster parameter
    res = test_client.get("/api/v1/clusters?force_cluster=arbitrary-root-cluster", headers=headers)
    assert res.status_code == 200
    # Response contains only clusters scoped to tenant-sec, never bypassing tenant boundary
    for item in res.json()["items"]:
        assert item["tenant_id"] == "tenant-sec"
