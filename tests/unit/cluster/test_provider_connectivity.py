"""
Unit and Security Tests for Provider-Neutral Cloud Cluster Connectivity Foundation (M3 Phase 2A).

Verifies:
1. Provider abstraction & protocol compliance.
2. Provider registry & fail-closed dispatch.
3. Credential provider & opaque reference resolution.
4. Minikube provider adapter behavior.
5. Client factory delegation to providers.
6. Structured non-mutating health checking.
7. Capability discovery & execution controller enforcement.
8. Security invariants:
   - Raw credentials, private keys, and raw kubeconfig rejected.
   - Arbitrary filesystem paths and directory traversal rejected.
   - No shell execution or kubectl invocations in provider code.
   - Provider cannot bypass ExecutionController or PolicyEngine.
   - Cross-tenant cluster isolation preserved.
   - Credential material never leaked in API representations.
9. Deterministic failure handling and fail-closed behavior.
"""

import inspect
from unittest.mock import MagicMock, patch
import pytest
from kubernetes import client
from kubernetes.client.exceptions import ApiException

from jarvis.cluster.client_factory import (
    ClusterClientFactory,
    DefaultClusterClientFactory,
)
from jarvis.cluster.connection import (
    ClusterConnection,
    ClusterConnectionStatus,
    ClusterHealthCheckResult,
    ProviderCapabilities,
)
from jarvis.cluster.credentials import (
    CredentialMaterial,
    CredentialProviderRegistry,
    InvalidCredentialReferenceError,
    KubeconfigCredentialProvider,
    UnsupportedCredentialSchemeError,
    get_default_credential_registry,
)
from jarvis.cluster.provider import (
    ClusterAuthenticationError,
    ClusterConnectionError,
    ClusterProvider,
    ClusterProviderRegistry,
    MinikubeClusterProvider,
    UnsupportedClusterProviderError,
    get_default_provider_registry,
)
from jarvis.cluster.repository import InMemoryClusterRepository
from jarvis.domain.actions import ActionType, DeploymentAction, RollbackAction
from jarvis.domain.cluster import (
    Cluster,
    ClusterHealthStatus,
    InvalidClusterConfigurationError,
)
from jarvis.domain.execution import ExecutionRequest, ExecutionResult, ExecutionStatus
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.tasks.repository import InMemoryTaskRepository


# =========================================================================
# CAPABILITY 1 & 3: PROVIDER ABSTRACTION & MINIKUBE ADAPTER
# =========================================================================


def test_minikube_provider_implements_cluster_provider_protocol():
    """Verify MinikubeClusterProvider conforms to the ClusterProvider protocol."""
    provider = MinikubeClusterProvider("minikube")
    assert isinstance(provider, ClusterProvider)
    assert provider.provider_type == "minikube"
    assert provider.capabilities.supports_deployment is True
    assert provider.capabilities.supports_rollback is True
    assert provider.capabilities.supports_scale is True
    assert provider.capabilities.supports_logs is True
    assert provider.capabilities.supports_metrics is False
    assert provider.capabilities.supports_namespace_operations is True


def test_minikube_provider_validation_accepts_valid_cluster():
    """Verify MinikubeClusterProvider validates a valid local cluster."""
    provider = MinikubeClusterProvider("minikube")
    cluster = Cluster(
        cluster_id="c-dev",
        tenant_id="tenant-alpha",
        name="cluster-development",
        provider="minikube",
        environment="development",
        endpoint_ref="local://development",
        credential_ref="kubeconfig:cluster-development",
    )
    # Should not raise
    provider.validate_cluster(cluster)


def test_minikube_provider_validation_rejects_incompatible_provider():
    """Verify MinikubeClusterProvider rejects a cluster with a mismatched provider."""
    provider = MinikubeClusterProvider("minikube")
    cluster = Cluster(
        cluster_id="c-eks",
        tenant_id="tenant-alpha",
        name="eks-production",
        provider="aws-eks",
        environment="production",
        endpoint_ref="context://eks-prod",
        credential_ref="kubeconfig:eks-prod",
    )
    with pytest.raises(UnsupportedClusterProviderError, match="incompatible with MinikubeClusterProvider"):
        provider.validate_cluster(cluster)


def test_minikube_provider_connection_metadata_is_safe():
    """Verify get_connection_metadata returns only safe, non-sensitive metadata."""
    provider = MinikubeClusterProvider("minikube")
    cluster = Cluster(
        cluster_id="c-dev",
        tenant_id="tenant-alpha",
        name="cluster-development",
        provider="minikube",
        environment="development",
        region="us-east-1-local",
        endpoint_ref="local://development",
        credential_ref="kubeconfig:cluster-development",
    )
    metadata = provider.get_connection_metadata(cluster)
    assert metadata["cluster_id"] == "c-dev"
    assert metadata["cluster_name"] == "cluster-development"
    assert metadata["provider"] == "minikube"
    assert metadata["environment"] == "development"
    assert metadata["region"] == "us-east-1-local"
    # Never leak credential_ref
    assert "credential_ref" not in metadata


def test_minikube_provider_creates_typed_connection():
    """Verify MinikubeClusterProvider creates a typed ClusterConnection."""
    provider = MinikubeClusterProvider("minikube")
    cluster = Cluster(
        cluster_id="c-dev",
        tenant_id="tenant-alpha",
        name="cluster-development",
        provider="minikube",
        environment="development",
        endpoint_ref="local://development",
        credential_ref="mock:test-context",
    )
    with patch("kubernetes.config.new_client_from_config") as mock_new_client:
        mock_api_c = MagicMock(spec=client.ApiClient)
        mock_new_client.return_value = mock_api_c

        conn = provider.create_connection(cluster)
        assert isinstance(conn, ClusterConnection)
        assert conn.cluster_id == "c-dev"
        assert conn.cluster_name == "cluster-development"
        assert conn.provider == "minikube"
        assert conn.environment == "development"
        assert conn.connection_status == ClusterConnectionStatus.CONNECTED
        assert conn.api_client is mock_api_c
        assert isinstance(conn.apps_api, client.AppsV1Api)
        assert isinstance(conn.core_api, client.CoreV1Api)
        assert conn.capabilities.supports_deployment is True


# =========================================================================
# CAPABILITY 2: CREDENTIAL ABSTRACTION & REGISTRY
# =========================================================================


def test_kubeconfig_credential_provider_resolves_valid_reference():
    """Verify KubeconfigCredentialProvider resolves standard references."""
    provider = KubeconfigCredentialProvider("kubeconfig")
    material = provider.resolve("kubeconfig:cluster-development")
    assert material.scheme == "kubeconfig"
    assert material.context_name == "cluster-development"


@pytest.mark.parametrize(
    "invalid_ref",
    [
        "",
        "   ",
        "/etc/kubernetes/admin.conf",
        "\\windows\\secrets\\k8s.conf",
        "../../etc/shadow",
        "kubeconfig:/root/kubeconfig",
        "kubeconfig:context; rm -rf /",
        "kubeconfig:context\ninjection",
        "no-scheme-separator",
        "kubeconfig:",
    ],
)
def test_kubeconfig_credential_provider_rejects_invalid_references(invalid_ref):
    """Verify KubeconfigCredentialProvider rejects path traversal and malformed inputs."""
    provider = KubeconfigCredentialProvider("kubeconfig")
    with pytest.raises(InvalidCredentialReferenceError):
        provider.resolve(invalid_ref)


@pytest.mark.parametrize(
    "raw_secret",
    [
        "kubeconfig:apiVersion: v1\nclusters:",
        "kubeconfig:kind: Config\nusers:",
        "kubeconfig:-----BEGIN RSA PRIVATE KEY-----",
        "kubeconfig:bearer my-secret-token",
        "kubeconfig:token: secret-jwt-token",
        "kubeconfig:client-key-data: dGVzdA==",
    ],
)
def test_kubeconfig_credential_provider_rejects_raw_secrets(raw_secret):
    """Verify raw certificates, private keys, and tokens are rejected."""
    provider = KubeconfigCredentialProvider("kubeconfig")
    with pytest.raises(InvalidCredentialReferenceError, match="Raw credentials or certificate material rejected"):
        provider.resolve(raw_secret)


def test_credential_provider_registry_fail_closed_on_unsupported_scheme():
    """Verify registry raises UnsupportedCredentialSchemeError for unregistered schemes."""
    registry = CredentialProviderRegistry()
    with pytest.raises(UnsupportedCredentialSchemeError, match="No credential provider registered for scheme 'aws-irsa'"):
        registry.resolve("aws-irsa:arn:aws:iam::123456789012:role/jarvis-role")


def test_credential_material_blocks_raw_secrets_in_metadata():
    """Verify CredentialMaterial rejects private keys or tokens in metadata dict."""
    with pytest.raises(InvalidCredentialReferenceError, match="Forbidden secret material detected"):
        CredentialMaterial(
            scheme="custom",
            context_name="ctx",
            metadata={"secret_token": "bearer eyJhbGciOi..."},
        )


# =========================================================================
# CAPABILITY 4: CLIENT FACTORY DELEGATION
# =========================================================================


def test_client_factory_delegates_to_provider_registry():
    """Verify DefaultClusterClientFactory delegates connection creation to provider adapter."""
    mock_provider = MagicMock(spec=ClusterProvider)
    mock_connection = MagicMock(spec=ClusterConnection)
    mock_connection.api_client = MagicMock(spec=client.ApiClient)
    mock_connection.apps_api = MagicMock(spec=client.AppsV1Api)
    mock_connection.core_api = MagicMock(spec=client.CoreV1Api)
    mock_connection.capabilities = ProviderCapabilities(supports_deployment=True)
    mock_provider.create_connection.return_value = mock_connection
    mock_provider.capabilities = mock_connection.capabilities

    registry = ClusterProviderRegistry()
    registry.register("minikube", mock_provider)

    factory = DefaultClusterClientFactory(provider_registry=registry)
    cluster = Cluster(
        cluster_id="c-test",
        tenant_id="tenant-alpha",
        name="test-cluster",
        provider="minikube",
        environment="development",
        endpoint_ref="local://dev",
        credential_ref="kubeconfig:dev-ctx",
    )

    api_c = factory.get_api_client(cluster)
    apps_v1 = factory.get_apps_api(cluster)
    core_v1 = factory.get_core_api(cluster)

    assert api_c is mock_connection.api_client
    assert apps_v1 is mock_connection.apps_api
    assert core_v1 is mock_connection.core_api
    mock_provider.create_connection.assert_called_with(cluster)


def test_client_factory_test_overrides_bypass_provider():
    """Verify registered test clients take precedence without calling real provider."""
    mock_api = MagicMock(spec=client.ApiClient)
    mock_apps = MagicMock(spec=client.AppsV1Api)
    mock_core = MagicMock(spec=client.CoreV1Api)

    factory = DefaultClusterClientFactory()
    factory.register_test_client(
        "override-cluster",
        api_client=mock_api,
        apps_api=mock_apps,
        core_api=mock_core,
    )

    cluster = Cluster(
        cluster_id="override-cluster",
        tenant_id="tenant-alpha",
        name="override-cluster-name",
        provider="minikube",
        environment="development",
        endpoint_ref="local://dev",
        credential_ref="mock:test",
    )

    assert factory.get_api_client(cluster) is mock_api
    assert factory.get_apps_api(cluster) is mock_apps
    assert factory.get_core_api(cluster) is mock_core


# =========================================================================
# CAPABILITY 5: CLUSTER CONNECTIVITY CONTEXT
# =========================================================================


def test_cluster_connection_safe_dict_and_repr():
    """Verify ClusterConnection safe representation excludes raw objects and secrets."""
    conn = ClusterConnection(
        cluster_id="c-123",
        cluster_name="staging-cluster",
        provider="minikube",
        environment="staging",
        connection_status=ClusterConnectionStatus.CONNECTED,
        api_client=MagicMock(spec=client.ApiClient),
        apps_api=MagicMock(spec=client.AppsV1Api),
        core_api=MagicMock(spec=client.CoreV1Api),
        capabilities=ProviderCapabilities(supports_deployment=True, supports_rollback=True),
    )

    safe_dict = conn.to_safe_dict()
    assert safe_dict["cluster_id"] == "c-123"
    assert safe_dict["cluster_name"] == "staging-cluster"
    assert safe_dict["provider"] == "minikube"
    assert safe_dict["connection_status"] == "CONNECTED"
    assert "api_client" not in safe_dict
    assert "apps_api" not in safe_dict
    assert "core_api" not in safe_dict

    repr_str = repr(conn)
    assert "c-123" in repr_str
    assert "staging-cluster" in repr_str
    assert "CONNECTED" in repr_str
    assert "token" not in repr_str.lower()
    assert "password" not in repr_str.lower()


# =========================================================================
# CAPABILITY 6: HEALTH CHECKING (NON-MUTATING)
# =========================================================================


def test_minikube_health_check_returns_healthy():
    """Verify health check returns HEALTHY and latency when API server responds."""
    provider = MinikubeClusterProvider("minikube")
    cluster = Cluster(
        cluster_id="c-dev",
        tenant_id="tenant-alpha",
        name="cluster-development",
        provider="minikube",
        environment="development",
        endpoint_ref="local://development",
        credential_ref="kubeconfig:cluster-development",
    )

    with patch("kubernetes.config.new_client_from_config") as mock_new_client, \
         patch("kubernetes.client.VersionApi") as mock_version_api_cls:
        mock_version_api = MagicMock()
        mock_version_api_cls.return_value = mock_version_api

        result = provider.health_check(cluster)
        assert isinstance(result, ClusterHealthCheckResult)
        assert result.status == ClusterHealthStatus.HEALTHY
        assert result.latency_ms >= 0.0
        assert "healthy" in result.message.lower()
        mock_version_api.get_code.assert_called_once()


def test_minikube_health_check_returns_unhealthy_on_api_error():
    """Verify health check returns UNHEALTHY when API server is unreachable."""
    provider = MinikubeClusterProvider("minikube")
    cluster = Cluster(
        cluster_id="c-dev",
        tenant_id="tenant-alpha",
        name="cluster-development",
        provider="minikube",
        environment="development",
        endpoint_ref="local://development",
        credential_ref="kubeconfig:cluster-development",
    )

    with patch("kubernetes.config.new_client_from_config") as mock_new_client, \
         patch("kubernetes.client.VersionApi") as mock_version_api_cls:
        mock_version_api = MagicMock()
        mock_version_api.get_code.side_effect = ApiException(status=503, reason="Service Unavailable")
        mock_version_api_cls.return_value = mock_version_api

        result = provider.health_check(cluster)
        assert isinstance(result, ClusterHealthCheckResult)
        assert result.status == ClusterHealthStatus.UNHEALTHY
        assert "unreachable" in result.message.lower() or "503" in result.message


# =========================================================================
# CAPABILITY 7: CAPABILITY DISCOVERY & EXECUTION CONTROLLER
# =========================================================================


def test_execution_controller_blocks_action_when_capability_disabled():
    """Verify ExecutionController blocks deployment when cluster provider lacks capability."""
    mock_executor = MagicMock()
    idempotency_store = InMemoryIdempotencyStore()
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    task = Task(
        task_id="task-cap-1",
        tenant_id="tenant-alpha",
        user_id="user-alpha",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    # Register cluster with a custom client factory that disables deployment
    cluster = Cluster(
        cluster_id="c-read-only",
        tenant_id="tenant-alpha",
        name="read-only-cluster",
        provider="minikube",
        environment="development",
        endpoint_ref="local://dev",
        credential_ref="kubeconfig:dev",
    )
    cluster_repo.register(cluster)

    custom_factory = DefaultClusterClientFactory()
    custom_factory.register_test_client(
        cluster.cluster_id,
        capabilities=ProviderCapabilities(
            supports_deployment=False,
            supports_rollback=True,
        ),
    )

    controller = ExecutionController(
        executor=mock_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
        client_factory=custom_factory,
    )

    action = DeploymentAction(
        action_id="act-cap-1",
        tenant_id="tenant-alpha",
        task_id="task-cap-1",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="task-cap-1:act-cap-1",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="read-only-cluster",
        namespace="development",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    request = ExecutionRequest(
        request_id="req-cap-1",
        tenant_id="tenant-alpha",
        task_id="task-cap-1",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            risk_tier="LOW",
            reasons=["Allowed"],
            policy="test-policy",
        ),
    )

    with pytest.raises(PermissionError, match="does not support action"):
        controller.execute(request, cluster=cluster)


def test_execution_controller_fails_closed_on_unsupported_provider():
    """Verify ExecutionController fails closed when cluster uses an unregistered provider."""
    mock_executor = MagicMock()
    idempotency_store = InMemoryIdempotencyStore()
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    task = Task(
        task_id="task-unsupported-1",
        tenant_id="tenant-alpha",
        user_id="user-alpha",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    cluster = Cluster.model_construct(
        cluster_id="c-unknown",
        tenant_id="tenant-alpha",
        name="future-quantum-cluster",
        provider="quantum-cloud",
        environment="development",
        endpoint_ref="local://dev",
        credential_ref="mock:dev",
        namespace_policy=["development"],
        enabled=True,
        health_status=ClusterHealthStatus.HEALTHY,
    )
    cluster_repo.register(cluster)

    controller = ExecutionController(
        executor=mock_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    action = DeploymentAction(
        action_id="act-unsupported-1",
        tenant_id="tenant-alpha",
        task_id="task-unsupported-1",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="task-unsupported-1:act-unsupported-1",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="future-quantum-cluster",
        namespace="development",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    request = ExecutionRequest(
        request_id="req-unsupported-1",
        tenant_id="tenant-alpha",
        task_id="task-unsupported-1",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            risk_tier="LOW",
            reasons=["Allowed"],
            policy="test-policy",
        ),
    )

    with pytest.raises(PermissionError, match="uses unsupported provider 'quantum-cloud'"):
        controller.execute(request, cluster=cluster)


# =========================================================================
# CAPABILITY 9: SECURITY INVARIANTS
# =========================================================================


def test_security_provider_modules_contain_no_shell_or_kubectl():
    """Verify that provider and credential modules do not import or call subprocess/os.system/kubectl."""
    import ast
    import jarvis.cluster.connection as conn_mod
    import jarvis.cluster.credentials as cred_mod
    import jarvis.cluster.provider as prov_mod
    import jarvis.cluster.client_factory as fact_mod

    modules_to_inspect = [conn_mod, cred_mod, prov_mod, fact_mod]

    for mod in modules_to_inspect:
        source = inspect.getsource(mod)
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name not in ("subprocess", "shutil"), f"Forbidden import '{alias.name}' in {mod.__name__}"
            elif isinstance(node, ast.ImportFrom):
                assert node.module not in ("subprocess", "shutil"), f"Forbidden import from '{node.module}' in {mod.__name__}"
            elif isinstance(node, ast.Attribute):
                assert node.attr not in ("system", "popen"), f"Forbidden os.{node.attr} in {mod.__name__}"
            elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                # Ensure no string literal invokes kubectl commands
                assert not node.value.strip().startswith("kubectl "), f"Forbidden kubectl command in {mod.__name__}: {node.value}"


def test_security_raw_credential_injection_rejected_by_domain_model():
    """Verify Cluster domain model rejects raw secret payloads in credential_ref."""
    with pytest.raises(ValueError, match="Raw credentials or kubeconfig content cannot be stored"):
        Cluster(
            cluster_id="c-bad-sec",
            tenant_id="tenant-alpha",
            name="bad-secret-cluster",
            provider="minikube",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="apiVersion: v1\nkind: Config\nusers: [{token: secret}]",
        )


def test_security_private_key_rejected_by_domain_model():
    """Verify Cluster domain model rejects RSA private key material."""
    with pytest.raises(ValueError, match="Raw credentials or kubeconfig content cannot be stored"):
        Cluster(
            cluster_id="c-bad-key",
            tenant_id="tenant-alpha",
            name="bad-key-cluster",
            provider="minikube",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="-----BEGIN RSA PRIVATE KEY-----MIIEowIBAAKCAQEA0...",
        )


def test_security_direct_filesystem_path_rejected_by_domain_model():
    """Verify Cluster domain model rejects direct filesystem paths."""
    with pytest.raises(ValueError, match="Direct filesystem path"):
        Cluster(
            cluster_id="c-bad-path",
            tenant_id="tenant-alpha",
            name="bad-path-cluster",
            provider="minikube",
            environment="development",
            endpoint_ref="local://dev",
            credential_ref="/etc/kubernetes/pki/ca.key",
        )


def test_security_cross_tenant_cluster_isolation_preserved():
    """Verify cross-tenant cluster requests are rejected by ExecutionController."""
    mock_executor = MagicMock()
    idempotency_store = InMemoryIdempotencyStore()
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    # Tenant alpha task
    task = Task(
        task_id="task-tenant-a",
        tenant_id="tenant-alpha",
        user_id="user-alpha",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    # Tenant beta cluster
    cluster_beta = Cluster(
        cluster_id="c-beta",
        tenant_id="tenant-beta",
        name="cluster-development",
        provider="minikube",
        environment="development",
        endpoint_ref="local://dev",
        credential_ref="kubeconfig:dev",
    )
    cluster_repo.register(cluster_beta)

    controller = ExecutionController(
        executor=mock_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    action = DeploymentAction(
        action_id="act-cross-1",
        tenant_id="tenant-alpha",
        task_id="task-tenant-a",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="task-tenant-a:act-cross-1",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="cluster-development",
        namespace="development",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    request = ExecutionRequest(
        request_id="req-cross-1",
        tenant_id="tenant-alpha",
        task_id="task-tenant-a",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            risk_tier="LOW",
            reasons=["Allowed"],
            policy="test-policy",
        ),
    )

    # When resolving cluster belonging to tenant-beta for tenant-alpha, must raise PermissionError
    with pytest.raises(PermissionError, match="Cross-tenant cluster access denied"):
        controller.execute(request, cluster=cluster_beta)


def test_security_provider_cannot_bypass_policy_engine():
    """Verify ExecutionController rejects execution denied by policy even with valid provider."""
    mock_executor = MagicMock()
    idempotency_store = InMemoryIdempotencyStore()
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    task = Task(
        task_id="task-pol-1",
        tenant_id="tenant-alpha",
        user_id="user-alpha",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    cluster = Cluster(
        cluster_id="c-valid",
        tenant_id="tenant-alpha",
        name="cluster-development",
        provider="minikube",
        environment="development",
        endpoint_ref="local://dev",
        credential_ref="mock:dev",
    )
    cluster_repo.register(cluster)

    controller = ExecutionController(
        executor=mock_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    action = DeploymentAction(
        action_id="act-pol-1",
        tenant_id="tenant-alpha",
        task_id="task-pol-1",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="task-pol-1:act-pol-1",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="cluster-development",
        namespace="development",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    request = ExecutionRequest(
        request_id="req-pol-1",
        tenant_id="tenant-alpha",
        task_id="task-pol-1",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.DENY,
            risk_tier="HIGH",
            reasons=["Blocked by organizational policy"],
            policy="test-policy",
        ),
    )

    with pytest.raises(PermissionError, match="Execution denied by policy"):
        controller.execute(request, cluster=cluster)

    # Executor must never have been called
    mock_executor.execute.assert_not_called()


# =========================================================================
# CAPABILITY 10: DETERMINISTIC FAILURES (FAIL CLOSED)
# =========================================================================


def test_fail_closed_on_unsupported_provider():
    """Verify registry raises UnsupportedClusterProviderError and does not fall back."""
    registry = ClusterProviderRegistry()
    with pytest.raises(UnsupportedClusterProviderError, match="Unsupported cluster provider 'aws-eks'"):
        registry.get("aws-eks")


def test_fail_closed_on_invalid_credential_reference():
    """Verify resolving an invalid reference immediately raises InvalidCredentialReferenceError."""
    registry = CredentialProviderRegistry()
    with pytest.raises(InvalidCredentialReferenceError):
        registry.resolve("kubeconfig:../escaped/context")
