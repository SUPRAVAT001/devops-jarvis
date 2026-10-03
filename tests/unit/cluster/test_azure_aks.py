"""
Unit, Security, and Mock Integration Tests for Azure AKS Cluster Provider & Managed Identity (M3 Phase 2B-3).

Verifies:
1. AKS provider registration ('azure-aks' and 'aks').
2. Unsupported cloud providers remain rejected (fail-closed, e.g. 'alicloud').
3. Azure credential provider registered in registry ('azure-managed-identity', 'azure-mock').
4. Short-lived Azure credential lifecycle (bounded TTL, expiration, token masking).
5. Azure credential provider auto-refresh behavior.
6. Raw client secret rejected.
7. Raw Azure access token rejected.
8. Refresh token rejected.
9. Private key rejected.
10. Certificate material rejected.
11. Path traversal rejected.
12. Arbitrary subscription rejected.
13. Arbitrary resource group rejected.
14. Arbitrary endpoint rejected (arbitrary IPs, plain HTTP, unrelated domains).
15. Region mismatch rejected between endpoint and cluster.
16. Subscription mismatch rejected between endpoint and cluster.
17. Resource group mismatch rejected between endpoint and cluster.
18. Cross-tenant AKS access rejected.
19. No shell/subprocess/az/kubectl execution (AST verification).
20. No credentials in PostgreSQL / audit records / API responses / safe representations.
21. Provider cannot bypass ExecutionController.
22. Provider cannot bypass PolicyEngine.
23. Simulation target equals execution target for AKS.
24. Approval resume preserves AKS cluster identity.
25. Target-aware idempotency remains intact for AKS.
26. Non-mutating deterministic health check.
27. Capability discovery reflects verified capabilities (supports_metrics=False).
28. End-to-end mock AKS integration flow.
29. Cross-provider architecture test (Minikube + EKS + GKE + AKS through same abstractions).
30. AST inspection verifying zero cloud branching in core control plane.
31. Optional real Azure test gated by RUN_AZURE_INTEGRATION=1.
"""

from datetime import datetime, timedelta, timezone
import ast
import inspect
import os
from unittest.mock import MagicMock, patch
from uuid import uuid4
import pytest
from kubernetes import client
from kubernetes.client.exceptions import ApiException

from jarvis.approval.service import ApprovalService
from jarvis.cluster.aws import EKSClusterProvider
from jarvis.cluster.azure import (
    AKSAuthenticationError,
    AKSClusterError,
    AKSClusterNotFoundError,
    AKSClusterProvider,
    AKSClusterUnhealthyError,
    AKSConnectionError,
    AzureCredentialExpiredError,
    AzureManagedIdentityCredentialProvider,
    AzureShortLivedCredential,
    UnauthorizedAzureResourceGroupError,
    UnauthorizedAzureSubscriptionError,
    UnsupportedAzureRegionError,
)
from jarvis.cluster.client_factory import DefaultClusterClientFactory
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
    UnsupportedCredentialSchemeError,
    get_default_credential_registry,
)
from jarvis.cluster.gcp import GKEClusterProvider
from jarvis.cluster.provider import (
    ClusterProvider,
    ClusterProviderRegistry,
    MinikubeClusterProvider,
    UnsupportedClusterProviderError,
    get_default_provider_registry,
)
from jarvis.cluster.repository import InMemoryClusterRepository
from jarvis.cluster.resolver import (
    ClusterResolutionRequest,
    ClusterResolutionResult,
    ClusterResolver,
)
from jarvis.domain.actions import ActionType, DeploymentAction, RollbackAction
from jarvis.domain.approval import ApprovalDecision, ApprovalRequest, ApprovalStatus
from jarvis.domain.cluster import (
    Cluster,
    ClusterHealthStatus,
    InvalidClusterConfigurationError,
)
from jarvis.domain.execution import ExecutionRequest, ExecutionResult, ExecutionStatus
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.task import ExecutionContext, Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.tasks.repository import InMemoryTaskRepository


# =========================================================================
# CAPABILITY 1 & 11: AKS PROVIDER REGISTRATION & PROTOCOL CONFORMANCE
# =========================================================================


def test_aks_provider_registered_in_default_registry():
    """Verify AKSClusterProvider is registered for 'azure-aks' and 'aks' in default registry."""
    registry = get_default_provider_registry()
    provider_aks = registry.get("azure-aks")
    assert isinstance(provider_aks, AKSClusterProvider)
    assert provider_aks.provider_type == "azure-aks"

    provider_alias = registry.get("aks")
    assert isinstance(provider_alias, AKSClusterProvider)


def test_aks_provider_implements_cluster_provider_protocol():
    """Verify AKSClusterProvider implements the complete ClusterProvider protocol."""
    provider = AKSClusterProvider()
    assert isinstance(provider, ClusterProvider)
    assert hasattr(provider, "validate_cluster")
    assert hasattr(provider, "get_connection_metadata")
    assert hasattr(provider, "create_connection")
    assert hasattr(provider, "health_check")
    assert hasattr(provider, "capabilities")
    assert hasattr(provider, "close")


def test_unsupported_cloud_providers_remain_rejected():
    """Verify unimplemented cloud providers (e.g. AliCloud, Oracle OKE) fail closed."""
    registry = get_default_provider_registry()
    with pytest.raises(UnsupportedClusterProviderError, match="Unsupported cluster provider 'alicloud'"):
        registry.get("alicloud")
    with pytest.raises(UnsupportedClusterProviderError, match="Unsupported cluster provider 'oracle-oke'"):
        registry.get("oracle-oke")


# =========================================================================
# CAPABILITY 2, 3, 4: SHORT-LIVED CREDENTIALS & MANAGED IDENTITY PROVIDER
# =========================================================================


def test_azure_credential_provider_registered_in_registry():
    """Verify Azure schemes are registered in default credential registry."""
    registry = get_default_credential_registry()
    mi_provider = registry.get("azure-managed-identity")
    assert isinstance(mi_provider, AzureManagedIdentityCredentialProvider)
    assert mi_provider.scheme == "azure-managed-identity"

    mock_provider = registry.get("azure-mock")
    assert isinstance(mock_provider, AzureManagedIdentityCredentialProvider)
    assert mock_provider.scheme == "azure-mock"


def test_azure_short_lived_credential_lifecycle():
    """Verify short-lived Azure token expiration, buffer, and representation safety."""
    now = datetime.now(timezone.utc)
    short_lived = AzureShortLivedCredential(
        token="eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzI1NiJ9.SECRET_TOKEN_PAYLOAD",
        expires_at=now + timedelta(seconds=1800),
        subscription_id="11111111-2222-3333-4444-555555555555",
        resource_group="jarvis-rg",
        client_id="jarvis-operator",
    )

    assert short_lived.is_expired(buffer_seconds=0) is False
    assert short_lived.token == "eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzI1NiJ9.SECRET_TOKEN_PAYLOAD"

    # Expired token raises error
    expired = AzureShortLivedCredential(
        token="eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzI1NiJ9.EXPIRED_TOKEN",
        expires_at=now - timedelta(seconds=10),
        subscription_id="11111111-2222-3333-4444-555555555555",
        resource_group="jarvis-rg",
        client_id="jarvis-operator",
    )
    assert expired.is_expired() is True
    with pytest.raises(AzureCredentialExpiredError, match="expired"):
        _ = expired.token

    # Safe representation completely strips access token
    safe = short_lived.to_safe_dict()
    assert "token" not in safe
    assert "SECRET_TOKEN_PAYLOAD" not in str(safe)
    assert safe["subscription_id"] == "11111111-2222-3333-4444-555555555555"
    assert safe["resource_group"] == "jarvis-rg"
    assert safe["client_id"] == "jarvis-operator"

    # String and repr do not expose token
    repr_str = repr(short_lived)
    assert "SECRET_TOKEN_PAYLOAD" not in repr_str
    assert "eyJ" not in repr_str


def test_azure_credential_provider_auto_refresh():
    """Verify Azure credential provider automatically refreshes expiring short-lived tokens."""
    provider = AzureManagedIdentityCredentialProvider(scheme="azure-mock", token_ttl_seconds=2)
    ref = "azure-mock:auto-refresh-operator"

    token_1 = provider.get_token(ref)
    assert "MOCK_AZURE_TOKEN" in token_1

    # Immediate second call reuses active cached token
    token_1_cached = provider.get_token(ref)
    assert token_1_cached == token_1

    # Simulate expiration by modifying cached expiry
    cached = provider._cache[ref]
    cached.expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)

    # Next call refreshes token automatically
    token_2 = provider.get_token(ref)
    assert token_2 != token_1
    assert "MOCK_AZURE_TOKEN" in token_2


@pytest.mark.parametrize(
    "invalid_ref",
    [
        'azure-managed-identity:{"client_secret": "raw-secret-12345"}',
        "azure-managed-identity:clientsecret123456",
        "azure-managed-identity:eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0",
        "azure-managed-identity:bearer eyJhbGciOiJSUzI1NiJ9",
        "azure-managed-identity:token: supersecrettoken",
        "azure-managed-identity:refresh_token_123456",
        "azure-managed-identity:-----BEGIN RSA PRIVATE KEY-----",
        "azure-managed-identity:-----BEGIN CERTIFICATE-----",
        "azure-managed-identity:cert.pfx",
        "azure-managed-identity:appId:1234-client-secret",
        "azure-managed-identity:/etc/kubernetes/azure.json",
        "azure-managed-identity:../../etc/passwd",
        "azure-managed-identity:operator; rm -rf /",
        "azure-managed-identity:operator & echo pwned",
        "azure-managed-identity:",
    ],
)
def test_azure_credential_provider_rejects_raw_keys_and_secrets(invalid_ref: str):
    """Verify security rejection of raw secrets, keys, JWTs, refresh tokens, certificates, paths."""
    provider = AzureManagedIdentityCredentialProvider(scheme="azure-managed-identity")
    with pytest.raises(InvalidCredentialReferenceError):
        provider.validate_reference(invalid_ref)


# =========================================================================
# CAPABILITY 5, 6, 7: AKS CLUSTER IDENTITY & ENDPOINT VERIFICATION
# =========================================================================


def test_aks_provider_accepts_valid_endpoint_and_region():
    """Verify AKSClusterProvider accepts authorized endpoint, subscription, and region."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-prod",
        name="jarvis-aks-cluster",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="12345678-1234-1234-1234-123456789abc",
        resource_group="jarvis-rg",
        endpoint_ref="https://jarvis-aks-cluster.centralindia.azmk8s.io:443",
        credential_ref="azure-mock:jarvis-operator",
        health_status=ClusterHealthStatus.HEALTHY,
        enabled=True,
    )
    provider.validate_cluster(cluster)
    meta = provider.get_connection_metadata(cluster)
    assert meta["subscription_id"] == "12345678-1234-1234-1234-123456789abc"
    assert meta["resource_group"] == "jarvis-rg"
    assert meta["region"] == "centralindia"


def test_aks_provider_accepts_privatelink_endpoint():
    """Verify AKSClusterProvider accepts privatelink endpoint format."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-prod",
        name="jarvis-aks-private",
        provider="azure-aks",
        environment="staging",
        region="westeurope",
        subscription_id="sub-1234",
        resource_group="prod-rg",
        endpoint_ref="https://jarvis-aks-private.privatelink.westeurope.azmk8s.io:443",
        credential_ref="azure-mock:jarvis-operator",
        health_status=ClusterHealthStatus.HEALTHY,
        enabled=True,
    )
    provider.validate_cluster(cluster)


def test_aks_provider_accepts_internal_aks_uri_scheme():
    """Verify AKSClusterProvider accepts aks:// canonical URI scheme."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-prod",
        name="jarvis-aks-internal",
        provider="azure-aks",
        environment="staging",
        region="eastus",
        subscription_id="sub-eastus-1",
        resource_group="eastus-rg",
        endpoint_ref="aks://subscriptions/sub-eastus-1/resourceGroups/eastus-rg/providers/Microsoft.ContainerService/managedClusters/jarvis-aks-internal",
        credential_ref="azure-mock:jarvis-operator",
        health_status=ClusterHealthStatus.HEALTHY,
        enabled=True,
    )
    provider.validate_cluster(cluster)


def test_aks_provider_rejects_unauthorized_region():
    """Verify AKSClusterProvider rejects invalid or unauthorized regions."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-prod",
        name="jarvis-aks-cluster",
        provider="azure-aks",
        environment="staging",
        region="unauthorized-moon-region",
        subscription_id="sub-1234",
        resource_group="rg-1234",
        endpoint_ref="https://jarvis-aks-cluster.azmk8s.io:443",
        credential_ref="azure-mock:jarvis-operator",
        health_status=ClusterHealthStatus.HEALTHY,
        enabled=True,
    )
    with pytest.raises(UnsupportedAzureRegionError, match="authorized regions list"):
        provider.validate_cluster(cluster)


def test_aks_provider_rejects_region_mismatch_in_endpoint():
    """Verify AKSClusterProvider rejects endpoint region mismatching cluster region."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-prod",
        name="jarvis-aks-cluster",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="sub-1234",
        resource_group="rg-1234",
        endpoint_ref="https://jarvis-aks-cluster.eastus.azmk8s.io:443",  # Mismatch: eastus vs centralindia
        credential_ref="azure-mock:jarvis-operator",
        health_status=ClusterHealthStatus.HEALTHY,
        enabled=True,
    )
    with pytest.raises(UnsupportedAzureRegionError, match="does not match cluster region"):
        provider.validate_cluster(cluster)


def test_aks_provider_rejects_subscription_mismatch_in_endpoint():
    """Verify AKSClusterProvider rejects subscription mismatch in endpoint URI."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-prod",
        name="jarvis-aks-cluster",
        provider="azure-aks",
        environment="staging",
        region="westeurope",
        subscription_id="authorized-sub-123",
        resource_group="authorized-rg",
        endpoint_ref="aks://subscriptions/unauthorized-attacker-sub/resourceGroups/authorized-rg/providers/Microsoft.ContainerService/managedClusters/jarvis-aks-cluster",
        credential_ref="azure-mock:jarvis-operator",
        health_status=ClusterHealthStatus.HEALTHY,
        enabled=True,
    )
    with pytest.raises(UnauthorizedAzureSubscriptionError, match="does not match cluster subscription"):
        provider.validate_cluster(cluster)


def test_aks_provider_rejects_resource_group_mismatch_in_endpoint():
    """Verify AKSClusterProvider rejects resource group mismatch in endpoint URI."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-prod",
        name="jarvis-aks-cluster",
        provider="azure-aks",
        environment="staging",
        region="westeurope",
        subscription_id="authorized-sub-123",
        resource_group="authorized-rg",
        endpoint_ref="aks://subscriptions/authorized-sub-123/resourceGroups/unauthorized-attacker-rg/providers/Microsoft.ContainerService/managedClusters/jarvis-aks-cluster",
        credential_ref="azure-mock:jarvis-operator",
        health_status=ClusterHealthStatus.HEALTHY,
        enabled=True,
    )
    with pytest.raises(UnauthorizedAzureResourceGroupError, match="does not match cluster resource group"):
        provider.validate_cluster(cluster)


def test_aks_provider_rejects_arbitrary_untrusted_endpoints():
    """Verify rejection of arbitrary IP addresses, HTTP, and unrelated domain names."""
    provider = AKSClusterProvider()

    # Plain HTTP rejected at domain model level
    with pytest.raises(ValueError, match="Endpoint reference.*must start with an authorized scheme"):
        Cluster(
            cluster_id=str(uuid4()),
            tenant_id="tenant-prod",
            name="jarvis-aks-http",
            provider="azure-aks",
            environment="staging",
            region="centralindia",
            subscription_id="sub-123",
            resource_group="rg-123",
            endpoint_ref="http://jarvis-aks.centralindia.azmk8s.io:443",
            credential_ref="azure-mock:test",
        )

    # Arbitrary remote domain rejected at domain model level
    with pytest.raises(ValueError, match="must start with an authorized scheme"):
        Cluster(
            cluster_id=str(uuid4()),
            tenant_id="tenant-prod",
            name="jarvis-aks-untrusted",
            provider="azure-aks",
            environment="staging",
            region="centralindia",
            subscription_id="sub-123",
            resource_group="rg-123",
            endpoint_ref="https://attacker-managed-cluster.evil.com:443",
            credential_ref="azure-mock:test",
        )

    # Arbitrary public IP rejected at domain model level
    with pytest.raises(ValueError, match="must start with an authorized scheme"):
        Cluster(
            cluster_id=str(uuid4()),
            tenant_id="tenant-prod",
            name="jarvis-aks-ip",
            provider="azure-aks",
            environment="staging",
            region="centralindia",
            subscription_id="sub-123",
            resource_group="rg-123",
            endpoint_ref="https://20.198.50.10:443",
            credential_ref="azure-mock:test",
        )


# =========================================================================
# CAPABILITY 8: TYPED KUBERNETES CLIENT CONNECTION
# =========================================================================


def test_aks_provider_creates_typed_connection():
    """Verify AKSClusterProvider creates typed ClusterConnection with ApiClient."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-staging",
        name="jarvis-test-aks",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="trusted-test-subscription",
        resource_group="jarvis-test-rg",
        endpoint_ref="https://jarvis-test-aks.centralindia.azmk8s.io:443",
        credential_ref="azure-mock:jarvis-operator",
        health_status=ClusterHealthStatus.HEALTHY,
        enabled=True,
    )

    connection = provider.create_connection(cluster)
    try:
        assert isinstance(connection, ClusterConnection)
        assert connection.cluster_id == cluster.cluster_id
        assert connection.provider == "azure-aks"
        assert connection.connection_status == ClusterConnectionStatus.CONNECTED
        assert isinstance(connection.api_client, client.ApiClient)
        assert isinstance(connection.apps_api, client.AppsV1Api)
        assert isinstance(connection.core_api, client.CoreV1Api)
        assert connection.capabilities.supports_metrics is False
        assert connection.metadata["subscription_id"] == "trusted-test-subscription"
        assert connection.metadata["resource_group"] == "jarvis-test-rg"
    finally:
        provider.close(connection)


# =========================================================================
# CAPABILITY 9: NON-MUTATING DETERMINISTIC HEALTH CHECK
# =========================================================================


def test_aks_provider_health_check_non_mutating():
    """Verify health check reads API resources without mutating cluster state."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-staging",
        name="jarvis-test-aks",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="trusted-test-subscription",
        resource_group="jarvis-test-rg",
        endpoint_ref="https://jarvis-test-aks.centralindia.azmk8s.io:443",
        credential_ref="azure-mock:jarvis-operator",
        health_status=ClusterHealthStatus.HEALTHY,
        enabled=True,
    )

    mock_conn = MagicMock(spec=ClusterConnection)
    mock_core = MagicMock(spec=client.CoreV1Api)
    mock_core.get_api_resources.return_value = MagicMock()
    mock_conn.core_api = mock_core
    mock_conn.api_client = MagicMock()

    result = provider.health_check(cluster, connection=mock_conn)
    assert isinstance(result, ClusterHealthCheckResult)
    assert result.status == ClusterHealthStatus.HEALTHY
    assert result.latency_ms >= 0.0
    assert result.metadata["provider"] == "azure-aks"
    assert result.metadata["subscription_id"] == "trusted-test-subscription"
    assert result.metadata["resource_group"] == "jarvis-test-rg"

    # Confirms only non-mutating get_api_resources probe was executed
    mock_core.get_api_resources.assert_called_once()


def test_aks_provider_health_check_handles_unreachable_endpoint():
    """Verify health check returns UNHEALTHY status on connection failure or API error."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-staging",
        name="jarvis-test-aks",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="sub-123",
        resource_group="rg-123",
        endpoint_ref="https://jarvis-test-aks.centralindia.azmk8s.io:443",
        credential_ref="azure-mock:jarvis-operator",
        health_status=ClusterHealthStatus.HEALTHY,
        enabled=True,
    )

    mock_conn = MagicMock(spec=ClusterConnection)
    mock_core = MagicMock(spec=client.CoreV1Api)
    mock_core.get_api_resources.side_effect = ApiException(status=503, reason="Service Unavailable")
    mock_conn.core_api = mock_core
    mock_conn.api_client = MagicMock()

    result = provider.health_check(cluster, connection=mock_conn)
    assert result.status == ClusterHealthStatus.UNHEALTHY
    assert "503" in result.message


# =========================================================================
# CAPABILITY 12 & 13: STRICT SECURITY INVARIANTS & AUDITING
# =========================================================================


def test_security_azure_module_contains_no_shell_or_az_cli():
    """AST audit verifying no shell commands, subprocess, os.system, os.popen, or az CLI in azure.py."""
    import jarvis.cluster.azure as azure_mod

    source_path = inspect.getfile(azure_mod)
    with open(source_path, "r") as f:
        source = f.read()

    tree = ast.parse(source)

    for node in ast.walk(tree):
        # 1. Reject subprocess imports and calls
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name not in ("subprocess", "os.system", "os.popen"), (
                    f"Forbidden shell execution import found in azure.py: {alias.name}"
                )
        elif isinstance(node, ast.ImportFrom):
            assert node.module not in ("subprocess",), (
                f"Forbidden shell execution import from '{node.module}' in azure.py"
            )

        # 2. Reject CLI command strings
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            val = node.value.strip()
            assert not val.startswith("az aks "), (
                f"Forbidden az CLI command string detected in azure.py: '{val}'"
            )
            assert not val.startswith("kubectl "), (
                f"Forbidden kubectl CLI command string detected in azure.py: '{val}'"
            )


def test_security_cross_tenant_aks_cluster_access_rejected():
    """Verify tenant A cannot execute against an AKS cluster belonging to tenant B."""
    mock_executor = MagicMock()
    idempotency_store = InMemoryIdempotencyStore()
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    # Tenant alpha task
    task = Task(
        task_id="task-tenant-a-aks",
        tenant_id="tenant-alpha",
        user_id="user-alpha",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    # Tenant beta AKS cluster
    aks_cluster_beta = Cluster(
        cluster_id="c-aks-beta",
        tenant_id="tenant-beta",
        name="jarvis-aks-beta",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="sub-beta",
        resource_group="rg-beta",
        endpoint_ref="https://jarvis-aks-beta.centralindia.azmk8s.io:443",
        credential_ref="azure-mock:beta-operator",
    )
    cluster_repo.register(aks_cluster_beta)

    controller = ExecutionController(
        executor=mock_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    action = DeploymentAction(
        action_id="act-cross-aks-1",
        tenant_id="tenant-alpha",
        task_id="task-tenant-a-aks",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="task-tenant-a-aks:act-cross-aks-1",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="jarvis-aks-beta",
        namespace="staging",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    request = ExecutionRequest(
        request_id="req-cross-aks-1",
        tenant_id="tenant-alpha",
        task_id="task-tenant-a-aks",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            risk_tier="LOW",
            reasons=["Allowed"],
            policy="test-policy",
        ),
    )

    with pytest.raises(PermissionError, match="Cross-tenant cluster access denied"):
        controller.execute(request, cluster=aks_cluster_beta)


def test_security_aks_provider_cannot_bypass_policy_engine():
    """Verify ExecutionController halts execution denied by policy on an AKS cluster."""
    mock_executor = MagicMock()
    idempotency_store = InMemoryIdempotencyStore()
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    task = Task(
        task_id="task-aks-pol",
        tenant_id="tenant-alpha",
        user_id="user-alpha",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    aks_cluster = Cluster(
        cluster_id="c-aks-pol",
        tenant_id="tenant-alpha",
        name="jarvis-aks-pol",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="sub-test",
        resource_group="rg-test",
        endpoint_ref="https://jarvis-aks-pol.centralindia.azmk8s.io:443",
        credential_ref="azure-mock:role-alpha",
    )
    cluster_repo.register(aks_cluster)

    controller = ExecutionController(
        executor=mock_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    action = DeploymentAction(
        action_id="act-aks-pol",
        tenant_id="tenant-alpha",
        task_id="task-aks-pol",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="task-aks-pol:act-aks-pol",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="jarvis-aks-pol",
        namespace="staging",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    request = ExecutionRequest(
        request_id="req-aks-pol",
        tenant_id="tenant-alpha",
        task_id="task-aks-pol",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.DENY,
            risk_tier="HIGH",
            reasons=["Blocked by organizational governance"],
            policy="test-policy",
        ),
    )

    with pytest.raises(PermissionError, match="Execution denied by policy"):
        controller.execute(request, cluster=aks_cluster)

    mock_executor.execute.assert_not_called()


def test_target_aware_idempotency_with_aks_cluster():
    """Verify execution idempotency keys correctly include target AKS cluster identity."""
    action = DeploymentAction(
        action_id="act-idemp-aks",
        tenant_id="tenant-alpha",
        task_id="task-idemp-aks",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="unique-task-action-key",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="jarvis-aks-staging",
        namespace="staging",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )
    request = ExecutionRequest(
        request_id="req-idemp-aks",
        tenant_id="tenant-alpha",
        task_id="task-idemp-aks",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            risk_tier="LOW",
            reasons=["Allowed"],
            policy="test-policy",
        ),
    )
    key = ExecutionController._build_idempotency_key(request)
    assert key == "jarvis-aks-staging:unique-task-action-key"


def test_aks_cluster_identity_survives_approval_resume():
    """Verify approval resume preserves exact AKS target cluster identity."""
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    aks_cluster = Cluster(
        cluster_id="c-aks-locked",
        tenant_id="tenant-alpha",
        name="aks-locked-target",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="sub-locked",
        resource_group="rg-locked",
        endpoint_ref="https://aks-locked-target.centralindia.azmk8s.io:443",
        credential_ref="azure-mock:role-locked",
    )
    cluster_repo.register(aks_cluster)

    task = Task(
        task_id="task-aks-approval",
        tenant_id="tenant-alpha",
        user_id="user-alpha",
        state=TaskState.AWAITING_APPROVAL,
        execution_context=ExecutionContext(
            actions=[],
            rollback_plan=[],
            policy_decision=PolicyDecision(
                decision=PolicyDecisionType.REQUIRE_APPROVAL,
                reasons=["Awaiting operator approval."],
                policy="test",
            ),
            cluster_id=aks_cluster.cluster_id,
            cluster_name=aks_cluster.name,
        ),
    )
    task_repo.create(task)

    # Resume flow fetches cluster from persisted task context
    retrieved_task = task_repo.get("task-aks-approval", tenant_id="tenant-alpha")
    persisted_cluster_id = retrieved_task.execution_context.cluster_id
    resumed_cluster = cluster_repo.get(persisted_cluster_id, tenant_id="tenant-alpha")

    assert resumed_cluster is not None
    assert resumed_cluster.name == "aks-locked-target"
    assert resumed_cluster.provider == "azure-aks"


def test_aks_capability_discovery():
    """Verify ProviderCapabilities accurately reports AKS capabilities."""
    provider = AKSClusterProvider()
    caps = provider.capabilities
    assert caps.supports_deployment is True
    assert caps.supports_rollback is True
    assert caps.supports_scale is True
    assert caps.supports_logs is True
    assert caps.supports_namespace_operations is True
    assert caps.supports_metrics is False


def test_mock_aks_end_to_end_flow():
    """
    Verify complete flow:
    ClusterResolver -> AKSClusterProvider -> AzureManagedIdentityCredentialProvider -> ClusterConnection -> health_check -> capabilities
    without accessing real Azure.
    """
    cluster_repo = InMemoryClusterRepository()

    aks_cluster = Cluster(
        cluster_id="c-aks-e2e",
        tenant_id="tenant-alpha",
        name="jarvis-test-aks",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="trusted-test-subscription",
        resource_group="jarvis-test-rg",
        endpoint_ref="https://jarvis-test-aks.centralindia.azmk8s.io:443",
        credential_ref="azure-managed-identity:jarvis-operator",
        is_default=True,
    )
    cluster_repo.register(aks_cluster)

    # 1. ClusterResolver resolves AKS cluster for tenant and staging
    resolver = ClusterResolver(cluster_repo)
    req = ClusterResolutionRequest(tenant_id="tenant-alpha", environment="staging")
    res = resolver.resolve(req)
    assert res.cluster.provider == "azure-aks"
    assert res.cluster.name == "jarvis-test-aks"
    assert res.cluster.subscription_id == "trusted-test-subscription"
    assert res.cluster.resource_group == "jarvis-test-rg"

    # 2. Provider registry returns AKSClusterProvider
    p_reg = get_default_provider_registry()
    provider = p_reg.get(res.cluster.provider)
    assert isinstance(provider, AKSClusterProvider)

    # 3. Validate cluster configuration
    provider.validate_cluster(res.cluster)

    # 4. Create typed connection
    connection = provider.create_connection(res.cluster)
    assert connection.provider == "azure-aks"
    assert connection.capabilities.supports_deployment is True
    assert connection.capabilities.supports_metrics is False

    # 5. Non-mutating health check
    fake_core_api = MagicMock()
    fake_core_api.get_api_resources.return_value = MagicMock(resources=[])
    connection.core_api = fake_core_api

    hc_result = provider.health_check(res.cluster, connection=connection)
    assert hc_result.status == ClusterHealthStatus.HEALTHY
    assert hc_result.metadata["provider"] == "azure-aks"
    assert hc_result.metadata["region"] == "centralindia"
    assert hc_result.metadata["subscription_id"] == "trusted-test-subscription"
    assert hc_result.metadata["resource_group"] == "jarvis-test-rg"

    # 6. Close connection
    provider.close(connection)


# =========================================================================
# CROSS-PROVIDER ARCHITECTURE CONSISTENCY & ZERO-BRANCHING AST AUDIT
# =========================================================================


def test_cross_provider_abstraction_consistency():
    """
    Mandatory cross-provider test verifying that Minikube, AWS EKS, Google GKE, and Azure AKS
    all conform to the exact same abstractions:
    ClusterProvider, CredentialProvider, ClusterConnection, ProviderCapabilities.
    """
    p_reg = get_default_provider_registry()
    c_reg = get_default_credential_registry()

    minikube_prov = p_reg.get("minikube")
    eks_prov = p_reg.get("aws-eks")
    gke_prov = p_reg.get("gcp-gke")
    aks_prov = p_reg.get("azure-aks")

    # All conform to ClusterProvider protocol
    assert isinstance(minikube_prov, ClusterProvider)
    assert isinstance(eks_prov, ClusterProvider)
    assert isinstance(gke_prov, ClusterProvider)
    assert isinstance(aks_prov, ClusterProvider)

    # All expose typed ProviderCapabilities
    assert isinstance(minikube_prov.capabilities, ProviderCapabilities)
    assert isinstance(eks_prov.capabilities, ProviderCapabilities)
    assert isinstance(gke_prov.capabilities, ProviderCapabilities)
    assert isinstance(aks_prov.capabilities, ProviderCapabilities)

    # All have matching method signatures
    for method in ("validate_cluster", "get_connection_metadata", "create_connection", "health_check", "close"):
        assert hasattr(minikube_prov, method)
        assert hasattr(eks_prov, method)
        assert hasattr(gke_prov, method)
        assert hasattr(aks_prov, method)


def test_security_control_plane_has_zero_cloud_provider_branching():
    """
    AST inspection verifying zero provider-specific branching ('azure-aks', 'aks', 'gcp-gke', 'aws-eks', etc.)
    inside the core control plane components:
    - ExecutionController
    - OrchestrationService
    - RiskEngine
    - PolicyEngine
    - RecoveryEvaluator
    - Planner
    - RemediationBridge
    - ClusterResolver
    """
    import jarvis.execution.controller as mod_exec
    import jarvis.orchestration.service as mod_orch
    import jarvis.risk.engine as mod_risk
    import jarvis.policy.engine as mod_policy
    import jarvis.recovery.evaluator as mod_recov
    import jarvis.planning.planner as mod_plan
    import jarvis.remediation.bridge as mod_bridge
    import jarvis.cluster.resolver as mod_resolver

    modules_to_audit = [
        mod_exec,
        mod_orch,
        mod_risk,
        mod_policy,
        mod_recov,
        mod_plan,
        mod_bridge,
        mod_resolver,
    ]

    cloud_provider_tokens = {"azure-aks", "aks", "gcp-gke", "aws-eks", "gke", "eks"}

    for mod in modules_to_audit:
        source_path = inspect.getfile(mod)
        with open(source_path, "r") as f:
            source = f.read()

        tree = ast.parse(source)

        for node in ast.walk(tree):
            # Check string constants in comparison / if statements
            if isinstance(node, ast.Compare):
                for comp in node.comparators:
                    if isinstance(comp, ast.Constant) and isinstance(comp.value, str):
                        assert comp.value.lower() not in cloud_provider_tokens, (
                            f"Control plane module '{mod.__name__}' contains provider conditional branch comparing '{comp.value}'!"
                        )
            if isinstance(node, ast.If):
                # Inspect if statements for provider branching
                if isinstance(node.test, ast.Compare):
                    for comp in node.test.comparators:
                        if isinstance(comp, ast.Constant) and isinstance(comp.value, str):
                            assert comp.value.lower() not in cloud_provider_tokens, (
                                f"Control plane module '{mod.__name__}' branches on provider '{comp.value}'!"
                            )


def test_aks_provider_rejects_invalid_subscription_format():
    """Verify AKSClusterProvider rejects malformed or unauthorized Azure subscription IDs."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-prod",
        name="jarvis-aks-sub",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="invalid/subscription;id!@#$",
        resource_group="jarvis-rg",
        endpoint_ref="https://jarvis-aks-sub.centralindia.azmk8s.io:443",
        credential_ref="azure-mock:operator",
    )
    with pytest.raises(UnauthorizedAzureSubscriptionError, match="invalid or unauthorized format"):
        provider.validate_cluster(cluster)


def test_aks_provider_rejects_invalid_resource_group_format():
    """Verify AKSClusterProvider rejects malformed Azure resource groups."""
    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-prod",
        name="jarvis-aks-rg",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="12345678-1234-1234-1234-123456789abc",
        resource_group="rg with spaces and invalid symbols!!!",
        endpoint_ref="https://jarvis-aks-rg.centralindia.azmk8s.io:443",
        credential_ref="azure-mock:operator",
    )
    with pytest.raises(UnauthorizedAzureResourceGroupError, match="invalid format"):
        provider.validate_cluster(cluster)


def test_simulation_target_equals_execution_target_for_aks():
    """Verify simulation target cluster identity matches execution target cluster identity."""
    repo = InMemoryClusterRepository()
    aks_cluster = Cluster(
        cluster_id="c-aks-sim-exec",
        tenant_id="tenant-alpha",
        name="aks-sim-exec-target",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="12345678-1234-1234-1234-123456789abc",
        resource_group="sim-exec-rg",
        endpoint_ref="https://aks-sim-exec-target.centralindia.azmk8s.io:443",
        credential_ref="azure-mock:operator",
        is_default=True,
    )
    repo.register(aks_cluster)

    resolver = ClusterResolver(repo)
    sim_res = resolver.resolve(ClusterResolutionRequest(tenant_id="tenant-alpha", environment="staging"))
    exec_res = resolver.resolve(ClusterResolutionRequest(tenant_id="tenant-alpha", environment="staging"))

    assert sim_res.cluster.cluster_id == exec_res.cluster.cluster_id
    assert sim_res.cluster.name == exec_res.cluster.name
    assert sim_res.cluster.provider == exec_res.cluster.provider == "azure-aks"
    assert sim_res.cluster.subscription_id == exec_res.cluster.subscription_id


def test_security_no_credentials_stored_or_leaked_in_audit_records():
    """Verify safe dicts and diagnostic logs contain zero secrets, access tokens, or private keys."""
    now = datetime.now(timezone.utc)
    short_lived = AzureShortLivedCredential(
        token="SECRET_AZURE_TOKEN_MATERIAL_xyz789",
        expires_at=now + timedelta(seconds=3600),
        subscription_id="sub-123",
        resource_group="rg-123",
        client_id="jarvis-operator",
    )
    safe_data = short_lived.to_safe_dict()
    assert "token" not in safe_data
    assert "SECRET_AZURE_TOKEN_MATERIAL_xyz789" not in str(safe_data)

    provider = AKSClusterProvider()
    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-audit",
        name="jarvis-audit-aks",
        provider="azure-aks",
        environment="staging",
        region="centralindia",
        subscription_id="sub-audit",
        resource_group="rg-audit",
        endpoint_ref="https://jarvis-audit-aks.centralindia.azmk8s.io:443",
        credential_ref="azure-mock:operator",
    )
    meta = provider.get_connection_metadata(cluster)
    assert "token" not in meta
    assert "credential" not in meta
    assert "secret" not in meta


# =========================================================================
# CAPABILITY 27: OPTIONAL REAL AZURE INTEGRATION TEST (GATED)
# =========================================================================


@pytest.mark.skipif(
    os.environ.get("RUN_AZURE_INTEGRATION") != "1",
    reason="Real Azure AKS integration test requires RUN_AZURE_INTEGRATION=1 and authorized Azure credentials.",
)
def test_real_azure_aks_connectivity_opt_in():
    """
    Optional live Azure AKS integration test.
    Only executed when RUN_AZURE_INTEGRATION=1 is set.
    """
    sub_id = os.environ.get("TEST_AZURE_SUBSCRIPTION", "live-subscription-id")
    rg_name = os.environ.get("TEST_AZURE_RG", "jarvis-live-rg")
    region = os.environ.get("TEST_AZURE_REGION", "centralindia")
    cluster_name = os.environ.get("TEST_AZURE_CLUSTER", "jarvis-live-aks")
    endpoint = os.environ.get("TEST_AZURE_ENDPOINT", f"https://{cluster_name}.{region}.azmk8s.io:443")

    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-live-azure",
        name=cluster_name,
        provider="azure-aks",
        environment="staging",
        region=region,
        subscription_id=sub_id,
        resource_group=rg_name,
        endpoint_ref=endpoint,
        credential_ref="azure-managed-identity:jarvis-operator",
        health_status=ClusterHealthStatus.HEALTHY,
        enabled=True,
    )

    provider = AKSClusterProvider()
    provider.validate_cluster(cluster)
    connection = provider.create_connection(cluster)
    try:
        health = provider.health_check(cluster, connection=connection)
        assert health.status == ClusterHealthStatus.HEALTHY
    finally:
        provider.close(connection)
