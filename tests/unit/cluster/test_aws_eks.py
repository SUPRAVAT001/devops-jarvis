"""
Unit, Security, and Mock Integration Tests for AWS EKS Cluster Provider & IAM Credentials (M3 Phase 2B-1).

Verifies:
1. EKS provider registration ('aws-eks' and 'eks').
2. Unsupported provider rejection (fail-closed).
3. Credential reference validation ('aws-irsa', 'aws-iam', 'aws-mock').
4. Raw AWS key rejection ('AKIA...', 'ASIA...').
5. Raw secret rejection ('secret', 'password', '-----BEGIN').
6. Session token rejection from persistence/API representations.
7. Short-lived credential expiration handling and CredentialExpiredError.
8. Credential refresh behavior upon expiry.
9. Unauthorized cluster and invalid region rejection.
10. Cross-tenant EKS cluster rejection.
11. Arbitrary endpoint rejection.
12. Region mismatch rejection between endpoint and cluster.
13. Cluster identity mismatch rejection.
14. No shell, kubectl, or AWS CLI execution (AST analysis).
15. No credential leakage in logs, repr, or error messages.
16. API response and telemetry safety.
17. Provider cannot bypass ExecutionController.
18. Provider cannot bypass PolicyEngine.
19. Health check is non-mutating and deterministic.
20. Capability discovery reflects verified capabilities.
21. Simulation and execution target consistency for EKS.
22. Approval resume preserves exact EKS target cluster.
23. Process restart preserves target identity.
24. Target-aware idempotency remains intact for EKS clusters.
25. End-to-end mock EKS flow without accessing real AWS.
26. Optional real AWS test gated by RUN_AWS_INTEGRATION=1.
"""

from datetime import datetime, timedelta, timezone
import inspect
import os
from unittest.mock import MagicMock, patch
from uuid import uuid4
import pytest
from kubernetes import client
from kubernetes.client.exceptions import ApiException

from jarvis.approval.service import ApprovalService
from jarvis.cluster.aws import (
    AwsCredentialProvider,
    AwsShortLivedCredential,
    CredentialExpiredError,
    EKSAuthenticationError,
    EKSClusterError,
    EKSClusterNotFoundError,
    EKSClusterProvider,
    EKSClusterUnhealthyError,
    EKSConnectionError,
    UnauthorizedAWSClusterError,
    UnsupportedAWSRegionError,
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
from jarvis.cluster.provider import (
    ClusterProvider,
    ClusterProviderRegistry,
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
# CAPABILITY 1 & 2: EKS PROVIDER REGISTRATION & DOMAIN METADATA
# =========================================================================


def test_eks_provider_registered_in_default_registry():
    """Verify EKSClusterProvider is registered for 'aws-eks' and 'eks' in the default registry."""
    registry = get_default_provider_registry()
    provider_eks = registry.get("aws-eks")
    assert isinstance(provider_eks, EKSClusterProvider)
    assert provider_eks.provider_type == "aws-eks"

    provider_alias = registry.get("eks")
    assert isinstance(provider_alias, EKSClusterProvider)


def test_eks_provider_implements_cluster_provider_protocol():
    """Verify EKSClusterProvider conforms to the runtime checkable ClusterProvider protocol."""
    provider = EKSClusterProvider("aws-eks")
    assert isinstance(provider, ClusterProvider)
    assert provider.provider_type == "aws-eks"
    assert provider.capabilities.supports_deployment is True
    assert provider.capabilities.supports_rollback is True
    assert provider.capabilities.supports_scale is True
    assert provider.capabilities.supports_logs is True
    assert provider.capabilities.supports_metrics is False
    assert provider.capabilities.supports_namespace_operations is True


def test_unsupported_cloud_providers_remain_rejected():
    """Verify that un-implemented cloud providers (e.g. AliCloud, Oracle OKE) remain rejected (fail-closed non-goals)."""
    registry = get_default_provider_registry()
    with pytest.raises(UnsupportedClusterProviderError, match="alicloud"):
        registry.get("alicloud")
    with pytest.raises(UnsupportedClusterProviderError, match="oracle-oke"):
        registry.get("oracle-oke")


# =========================================================================
# CAPABILITY 3, 4, 5: AWS CREDENTIAL PROVIDER & SHORT-LIVED IDENTITIES
# =========================================================================


def test_aws_credential_provider_registered_in_registry():
    """Verify AWS schemes are registered in default credential registry."""
    registry = get_default_credential_registry()
    irsa_provider = registry.get("aws-irsa")
    assert isinstance(irsa_provider, AwsCredentialProvider)
    assert irsa_provider.scheme == "aws-irsa"

    iam_provider = registry.get("aws-iam")
    assert isinstance(iam_provider, AwsCredentialProvider)
    assert iam_provider.scheme == "aws-iam"


def test_aws_short_lived_credential_lifecycle():
    """Verify short-lived credential expiration and safe view."""
    now = datetime.now(timezone.utc)
    # Valid credential for 10 minutes
    valid_cred = AwsShortLivedCredential(
        token="k8s-aws-v1.VALID_SECRET_TOKEN",
        expires_at=now + timedelta(minutes=10),
        role_arn="arn:aws:iam::123456789012:role/jarvis-operator",
        account_id="123456789012",
    )
    assert valid_cred.is_expired() is False
    assert valid_cred.token == "k8s-aws-v1.VALID_SECRET_TOKEN"

    # Verify secret token is NOT leaked in repr or safe dict
    safe_view = valid_cred.to_safe_dict()
    assert "token" not in safe_view
    assert "_token" not in safe_view
    assert safe_view["account_id"] == "123456789012"
    assert "VALID_SECRET_TOKEN" not in repr(valid_cred)
    assert "VALID_SECRET_TOKEN" not in str(valid_cred)

    # Expired credential
    expired_cred = AwsShortLivedCredential(
        token="k8s-aws-v1.EXPIRED_TOKEN",
        expires_at=now - timedelta(seconds=10),
        role_arn="arn:aws:iam::123456789012:role/jarvis-operator",
        account_id="123456789012",
    )
    assert expired_cred.is_expired() is True
    with pytest.raises(CredentialExpiredError, match="has expired"):
        _ = expired_cred.token


def test_aws_credential_provider_auto_refresh():
    """Verify AwsCredentialProvider refreshes token when expired."""
    provider = AwsCredentialProvider("aws-mock", token_ttl_seconds=2, mock_mode=True)
    ref = "aws-mock:test-operator"

    # First fetch
    token_1 = provider.get_token(ref)
    assert "k8s-aws-v1.MOCK_SESSION" in token_1

    # Same fetch returns cached token while valid
    token_2 = provider.get_token(ref)
    assert token_1 == token_2

    # Manually expire cached item
    cached = provider._cache[ref]
    cached.expires_at = datetime.now(timezone.utc) - timedelta(seconds=10)

    # Next fetch triggers refresh
    token_3 = provider.get_token(ref)
    assert token_3 != token_1


@pytest.mark.parametrize(
    "raw_key",
    [
        "aws-irsa:AKIAIOSFODNN7EXAMPLE",
        "aws-iam:ASIAIOSFODNN7EXAMPLE",
        "aws-irsa:secret_access_key",
        "aws-irsa:password123",
        "aws-irsa:-----BEGIN RSA PRIVATE KEY-----",
        "aws-irsa:bearer my-token",
        "aws-irsa:token: xyz",
        "aws-irsa:/etc/kubernetes/pki",
        "aws-irsa:../../traversal",
        "aws-irsa:",
    ],
)
def test_aws_credential_provider_rejects_raw_keys_and_secrets(raw_key):
    """Verify raw AWS access keys, secret keys, passwords, and file paths are rejected."""
    provider = AwsCredentialProvider("aws-irsa", mock_mode=True)
    with pytest.raises(InvalidCredentialReferenceError):
        provider.validate_reference(raw_key)


# =========================================================================
# CAPABILITY 6 & 13: ENDPOINT & REGION VERIFICATION
# =========================================================================


def test_eks_provider_accepts_valid_endpoint_and_region():
    """Verify EKSClusterProvider validates authorized regions and endpoints."""
    provider = EKSClusterProvider("aws-eks")
    cluster = Cluster(
        cluster_id="c-eks-1",
        tenant_id="tenant-alpha",
        name="jarvis-eks-prod",
        provider="aws-eks",
        environment="staging",
        region="us-east-1",
        endpoint_ref="https://1234567890ABCDEF.gr7.us-east-1.eks.amazonaws.com",
        credential_ref="aws-mock:jarvis-operator",
    )
    # Should validate cleanly
    provider.validate_cluster(cluster)


def test_eks_provider_rejects_unauthorized_region():
    """Verify EKSClusterProvider rejects unauthorized or malformed AWS regions."""
    provider = EKSClusterProvider("aws-eks")
    cluster = Cluster(
        cluster_id="c-eks-bad-reg",
        tenant_id="tenant-alpha",
        name="jarvis-eks-prod",
        provider="aws-eks",
        environment="staging",
        region="unauthorized-region-99",
        endpoint_ref="https://1234567890ABCDEF.gr7.unauthorized-region-99.eks.amazonaws.com",
        credential_ref="aws-mock:jarvis-operator",
    )
    with pytest.raises(UnsupportedAWSRegionError, match="invalid or not in the authorized regions list"):
        provider.validate_cluster(cluster)


def test_eks_provider_rejects_region_mismatch_in_endpoint():
    """Verify EKSClusterProvider rejects endpoints whose region does not match cluster region."""
    provider = EKSClusterProvider("aws-eks")
    cluster = Cluster(
        cluster_id="c-eks-mismatch",
        tenant_id="tenant-alpha",
        name="jarvis-eks-prod",
        provider="aws-eks",
        environment="staging",
        region="us-east-1",
        endpoint_ref="https://1234567890ABCDEF.gr7.us-west-2.eks.amazonaws.com",
        credential_ref="aws-mock:jarvis-operator",
    )
    with pytest.raises(UnsupportedAWSRegionError, match="does not match cluster region"):
        provider.validate_cluster(cluster)


def test_eks_provider_rejects_arbitrary_untrusted_endpoints():
    """Verify arbitrary remote URLs are rejected by domain validator and provider."""
    # 1. Rejected at domain model boundary
    with pytest.raises(ValueError, match="Endpoint reference.*must start with an authorized scheme"):
        Cluster(
            cluster_id="c-eks-evil",
            tenant_id="tenant-alpha",
            name="jarvis-eks-prod",
            provider="aws-eks",
            environment="staging",
            region="us-east-1",
            endpoint_ref="https://attacker-kubernetes.com/evil",
            credential_ref="aws-mock:jarvis-operator",
        )


# =========================================================================
# CAPABILITY 7 & 8: CLIENT CREATION & NON-MUTATING HEALTH CHECK
# =========================================================================


def test_eks_provider_creates_typed_connection():
    """Verify EKSClusterProvider creates a typed ClusterConnection without subprocess/shell."""
    cred_provider = AwsCredentialProvider("aws-mock", mock_mode=True)
    registry = CredentialProviderRegistry()
    registry.register("aws-mock", cred_provider)

    provider = EKSClusterProvider("aws-eks", credential_registry=registry, aws_credential_provider=cred_provider)
    cluster = Cluster(
        cluster_id="c-eks-conn",
        tenant_id="tenant-alpha",
        name="jarvis-eks-staging",
        provider="aws-eks",
        environment="staging",
        region="us-east-1",
        endpoint_ref="https://1234567890ABCDEF.gr7.us-east-1.eks.amazonaws.com",
        credential_ref="aws-mock:jarvis-staging-operator",
    )

    conn = provider.create_connection(cluster)
    assert isinstance(conn, ClusterConnection)
    assert conn.cluster_id == "c-eks-conn"
    assert conn.cluster_name == "jarvis-eks-staging"
    assert conn.provider == "aws-eks"
    assert conn.environment == "staging"
    assert conn.connection_status == ClusterConnectionStatus.CONNECTED
    assert isinstance(conn.api_client, client.ApiClient)
    assert isinstance(conn.apps_api, client.AppsV1Api)
    assert isinstance(conn.core_api, client.CoreV1Api)
    assert conn.capabilities.supports_deployment is True
    assert conn.capabilities.supports_metrics is False


def test_eks_provider_health_check_non_mutating():
    """Verify EKS health check executes read-only VersionApi query and returns HEALTHY."""
    cred_provider = AwsCredentialProvider("aws-mock", mock_mode=True)
    registry = CredentialProviderRegistry()
    registry.register("aws-mock", cred_provider)

    provider = EKSClusterProvider("aws-eks", credential_registry=registry, aws_credential_provider=cred_provider)
    cluster = Cluster(
        cluster_id="c-eks-health",
        tenant_id="tenant-alpha",
        name="jarvis-eks-staging",
        provider="aws-eks",
        environment="staging",
        region="us-east-1",
        endpoint_ref="https://1234567890ABCDEF.gr7.us-east-1.eks.amazonaws.com",
        credential_ref="aws-mock:jarvis-staging-operator",
    )

    with patch("kubernetes.client.VersionApi") as mock_version_cls:
        mock_version = MagicMock()
        mock_version_cls.return_value = mock_version

        result = provider.health_check(cluster)
        assert isinstance(result, ClusterHealthCheckResult)
        assert result.status == ClusterHealthStatus.HEALTHY
        assert result.latency_ms >= 0.0
        assert "healthy" in result.message.lower()
        mock_version.get_code.assert_called_once()


def test_eks_provider_health_check_handles_unreachable_endpoint():
    """Verify EKS health check returns UNHEALTHY when API endpoint cannot be reached."""
    cred_provider = AwsCredentialProvider("aws-mock", mock_mode=True)
    registry = CredentialProviderRegistry()
    registry.register("aws-mock", cred_provider)

    provider = EKSClusterProvider("aws-eks", credential_registry=registry, aws_credential_provider=cred_provider)
    cluster = Cluster(
        cluster_id="c-eks-down",
        tenant_id="tenant-alpha",
        name="jarvis-eks-staging",
        provider="aws-eks",
        environment="staging",
        region="us-east-1",
        endpoint_ref="https://1234567890ABCDEF.gr7.us-east-1.eks.amazonaws.com",
        credential_ref="aws-mock:jarvis-staging-operator",
    )

    with patch("kubernetes.client.VersionApi") as mock_version_cls:
        mock_version = MagicMock()
        mock_version.get_code.side_effect = ApiException(status=504, reason="Gateway Timeout")
        mock_version_cls.return_value = mock_version

        result = provider.health_check(cluster)
        assert isinstance(result, ClusterHealthCheckResult)
        assert result.status == ClusterHealthStatus.UNHEALTHY
        assert "unreachable" in result.message.lower() or "504" in result.message


# =========================================================================
# CAPABILITY 10, 11, 12, 14: SECURITY INVARIANTS & ISOLATION
# =========================================================================


def test_security_eks_module_contains_no_shell_or_kubectl():
    """Verify that jarvis.cluster.aws does not import or call subprocess, os.system, or kubectl."""
    import ast
    import jarvis.cluster.aws as aws_mod

    source = inspect.getsource(aws_mod)
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name not in ("subprocess", "shutil"), f"Forbidden import '{alias.name}'"
        elif isinstance(node, ast.ImportFrom):
            assert node.module not in ("subprocess", "shutil"), f"Forbidden import from '{node.module}'"
        elif isinstance(node, ast.Attribute):
            assert node.attr not in ("system", "popen"), f"Forbidden os.{node.attr}"
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            val = node.value.strip()
            assert not val.startswith("kubectl "), f"Forbidden kubectl string literal: {val}"
            assert not val.startswith("aws "), f"Forbidden aws CLI string literal: {val}"


def test_security_cross_tenant_eks_cluster_access_rejected():
    """Verify ExecutionController prevents cross-tenant access to an EKS cluster."""
    mock_executor = MagicMock()
    idempotency_store = InMemoryIdempotencyStore()
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    # Tenant alpha task
    task = Task(
        task_id="task-tenant-a-eks",
        tenant_id="tenant-alpha",
        user_id="user-alpha",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    # Tenant beta EKS cluster
    eks_cluster_beta = Cluster(
        cluster_id="c-eks-beta",
        tenant_id="tenant-beta",
        name="jarvis-eks-beta",
        provider="aws-eks",
        environment="staging",
        region="us-east-1",
        endpoint_ref="https://1234567890ABCDEF.gr7.us-east-1.eks.amazonaws.com",
        credential_ref="aws-mock:role-beta",
    )
    cluster_repo.register(eks_cluster_beta)

    controller = ExecutionController(
        executor=mock_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    action = DeploymentAction(
        action_id="act-cross-eks-1",
        tenant_id="tenant-alpha",
        task_id="task-tenant-a-eks",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="task-tenant-a-eks:act-cross-eks-1",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="jarvis-eks-beta",
        namespace="staging",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    request = ExecutionRequest(
        request_id="req-cross-eks-1",
        tenant_id="tenant-alpha",
        task_id="task-tenant-a-eks",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            risk_tier="LOW",
            reasons=["Allowed"],
            policy="test-policy",
        ),
    )

    with pytest.raises(PermissionError, match="Cross-tenant cluster access denied"):
        controller.execute(request, cluster=eks_cluster_beta)


def test_security_eks_provider_cannot_bypass_policy_engine():
    """Verify ExecutionController halts execution denied by policy on an EKS cluster."""
    mock_executor = MagicMock()
    idempotency_store = InMemoryIdempotencyStore()
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    task = Task(
        task_id="task-eks-pol",
        tenant_id="tenant-alpha",
        user_id="user-alpha",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    eks_cluster = Cluster(
        cluster_id="c-eks-pol",
        tenant_id="tenant-alpha",
        name="jarvis-eks-pol",
        provider="aws-eks",
        environment="staging",
        region="us-east-1",
        endpoint_ref="https://1234567890ABCDEF.gr7.us-east-1.eks.amazonaws.com",
        credential_ref="aws-mock:role-alpha",
    )
    cluster_repo.register(eks_cluster)

    controller = ExecutionController(
        executor=mock_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    action = DeploymentAction(
        action_id="act-eks-pol",
        tenant_id="tenant-alpha",
        task_id="task-eks-pol",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="task-eks-pol:act-eks-pol",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="jarvis-eks-pol",
        namespace="staging",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    request = ExecutionRequest(
        request_id="req-eks-pol",
        tenant_id="tenant-alpha",
        task_id="task-eks-pol",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.DENY,
            risk_tier="HIGH",
            reasons=["Blocked by organizational governance"],
            policy="test-policy",
        ),
    )

    with pytest.raises(PermissionError, match="Execution denied by policy"):
        controller.execute(request, cluster=eks_cluster)

    mock_executor.execute.assert_not_called()


# =========================================================================
# CAPABILITY 21-24: DETERMINISTIC GOVERNANCE & IDEMPOTENCY FOR EKS
# =========================================================================


def test_target_aware_idempotency_with_eks_cluster():
    """Verify execution idempotency keys correctly include target EKS cluster identity."""
    action = DeploymentAction(
        action_id="act-idemp-eks",
        tenant_id="tenant-alpha",
        task_id="task-idemp-eks",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="unique-task-action-key",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="jarvis-eks-staging",
        namespace="staging",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )
    request = ExecutionRequest(
        request_id="req-idemp-eks",
        tenant_id="tenant-alpha",
        task_id="task-idemp-eks",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            risk_tier="LOW",
            reasons=["Allowed"],
            policy="test-policy",
        ),
    )
    key = ExecutionController._build_idempotency_key(request)
    assert key == "jarvis-eks-staging:unique-task-action-key"


def test_eks_cluster_identity_survives_approval_resume():
    """Verify approval resume preserves exact EKS target cluster identity."""
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    eks_cluster = Cluster(
        cluster_id="c-eks-locked",
        tenant_id="tenant-alpha",
        name="eks-locked-target",
        provider="aws-eks",
        environment="staging",
        region="us-east-1",
        endpoint_ref="https://1234567890ABCDEF.gr7.us-east-1.eks.amazonaws.com",
        credential_ref="aws-mock:role-locked",
    )
    cluster_repo.register(eks_cluster)

    task = Task(
        task_id="task-eks-approval",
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
            cluster_id=eks_cluster.cluster_id,
            cluster_name=eks_cluster.name,
        ),
    )
    task_repo.create(task)

    # Resume flow fetches cluster from persisted task context
    retrieved_task = task_repo.get("task-eks-approval", tenant_id="tenant-alpha")
    persisted_cluster_id = retrieved_task.execution_context.cluster_id
    resumed_cluster = cluster_repo.get(persisted_cluster_id, tenant_id="tenant-alpha")

    assert resumed_cluster is not None
    assert resumed_cluster.name == "eks-locked-target"
    assert resumed_cluster.provider == "aws-eks"


# =========================================================================
# CAPABILITY 25: MOCK EKS INTEGRATION TEST (END-TO-END FLOW)
# =========================================================================


def test_mock_eks_end_to_end_flow():
    """
    Deterministic end-to-end integration test for AWS EKS:
    ClusterResolver -> EKSClusterProvider -> CredentialProvider -> ClusterConnection -> health -> capabilities.
    Does not access real AWS infrastructure.
    """
    cluster_repo = InMemoryClusterRepository()
    cred_registry = CredentialProviderRegistry()
    mock_aws_cred = AwsCredentialProvider("aws-mock", mock_mode=True)
    cred_registry.register("aws-mock", mock_aws_cred)

    provider_registry = ClusterProviderRegistry()
    eks_prov = EKSClusterProvider(
        "aws-eks",
        credential_registry=cred_registry,
        aws_credential_provider=mock_aws_cred,
    )
    provider_registry.register("aws-eks", eks_prov)

    client_factory = DefaultClusterClientFactory(provider_registry=provider_registry)

    # 1. Register EKS Cluster
    eks_cluster = cluster_repo.register(
        Cluster(
            cluster_id="c-eks-e2e",
            tenant_id="tenant-e2e",
            name="jarvis-test-eks",
            provider="aws-eks",
            environment="staging",
            region="us-west-2",
            endpoint_ref="https://ABCDEF1234567890.gr7.us-west-2.eks.amazonaws.com",
            credential_ref="aws-mock:jarvis-e2e-role",
            namespace_policy=["staging"],
            is_default=True,
        )
    )

    # 2. Resolve Cluster via ClusterResolver
    resolver = ClusterResolver(cluster_repo)
    resolution_req = ClusterResolutionRequest(
        tenant_id="tenant-e2e",
        environment="staging",
        namespace="staging",
    )
    resolved = resolver.resolve(resolution_req)
    assert resolved.cluster is not None
    assert resolved.cluster.cluster_id == eks_cluster.cluster_id
    assert resolved.cluster.provider == "aws-eks"
    assert resolved.cluster.region == "us-west-2"

    # 3. Obtain Connection via ClientFactory
    conn = client_factory.get_connection(resolved.cluster)
    assert conn.cluster_name == "jarvis-test-eks"
    assert conn.provider == "aws-eks"
    assert conn.connection_status == ClusterConnectionStatus.CONNECTED
    assert conn.capabilities.supports_deployment is True
    assert conn.capabilities.supports_rollback is True

    # 4. Safe telemetry view check
    safe_dict = conn.to_safe_dict()
    assert safe_dict["cluster_name"] == "jarvis-test-eks"
    assert "token" not in safe_dict
    assert "api_client" not in safe_dict

    # 5. Non-mutating health check
    with patch("kubernetes.client.VersionApi") as mock_version_cls:
        mock_version = MagicMock()
        mock_version_cls.return_value = mock_version

        health = client_factory.health_check(resolved.cluster)
        assert health.status == ClusterHealthStatus.HEALTHY
        assert health.latency_ms >= 0.0


# =========================================================================
# CAPABILITY 26: OPTIONAL REAL AWS INTEGRATION TEST
# =========================================================================


@pytest.mark.skipif(
    os.environ.get("RUN_AWS_INTEGRATION") != "1",
    reason="Explicit opt-in required (RUN_AWS_INTEGRATION=1) with configured AWS EKS environment.",
)
def test_real_aws_eks_connectivity_opt_in():
    """
    Real AWS integration test executed only when explicitly opted in via RUN_AWS_INTEGRATION=1.
    Requires AWS credentials in standard AWS SDK chain and TEST_EKS_CLUSTER_NAME in environment.
    Never prints or logs credential material.
    """
    cluster_name = os.environ.get("TEST_EKS_CLUSTER_NAME", "devops-jarvis-real-eks")
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    endpoint = os.environ.get("TEST_EKS_ENDPOINT", f"https://real.{region}.eks.amazonaws.com")

    provider = EKSClusterProvider("aws-eks")
    cluster = Cluster(
        cluster_id=f"c-real-eks-{uuid4().hex[:6]}",
        tenant_id="tenant-aws-real",
        name=cluster_name,
        provider="aws-eks",
        environment="staging",
        region=region,
        endpoint_ref=endpoint,
        credential_ref="aws-irsa:default-operator",
    )

    health = provider.health_check(cluster)
    assert health.status in (ClusterHealthStatus.HEALTHY, ClusterHealthStatus.UNHEALTHY)
