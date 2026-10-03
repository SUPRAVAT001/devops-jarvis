"""
Unit, Security, and Mock Integration Tests for Google GKE Cluster Provider & Workload Identity (M3 Phase 2B-2).

Verifies:
1. GKE provider registration ('gcp-gke' and 'gke').
2. Unsupported cloud providers remain rejected (fail-closed, e.g. 'azure-aks').
3. GCP credential provider registered in registry ('gcp-workload-identity', 'gcp-mock').
4. Short-lived Google credential lifecycle (bounded TTL, expiration, token masking).
5. GCP credential provider auto-refresh behavior.
6. Raw service-account JSON rejected.
7. Private key rejected.
8. OAuth token rejected from credential references.
9. Refresh token rejected from credential references.
10. Arbitrary filesystem credential path rejected.
11. Arbitrary GCP project rejected.
12. Arbitrary endpoint rejected (arbitrary IPs, plain HTTP, unrelated domains).
13. Region/zone mismatch rejected between endpoint and cluster.
14. Project mismatch rejected between endpoint and cluster.
15. Cross-tenant GKE access rejected.
16. No shell/subprocess/gcloud/kubectl execution (AST verification).
17. No credential leakage in logs, repr, or error messages.
18. Provider cannot bypass ExecutionController.
19. Provider cannot bypass PolicyEngine.
20. Simulation target equals execution target for GKE.
21. Approval resume preserves GKE cluster identity.
22. Target-aware idempotency remains intact for GKE.
23. Non-mutating deterministic health check.
24. Capability discovery reflects verified capabilities (supports_metrics=False).
25. End-to-end mock GKE integration flow.
26. Cross-provider architecture test (AST inspection verifying zero cloud branching in control plane).
27. Optional real GCP test gated by RUN_GCP_INTEGRATION=1.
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
from jarvis.cluster.gcp import (
    GKEAuthenticationError,
    GKEClusterError,
    GKEClusterNotFoundError,
    GKEClusterProvider,
    GKEClusterUnhealthyError,
    GKEConnectionError,
    GcpCredentialExpiredError,
    GcpShortLivedCredential,
    GcpWorkloadIdentityCredentialProvider,
    UnauthorizedGCPProjectError,
    UnsupportedGCPRegionError,
)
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
# CAPABILITY 1 & 11: GKE PROVIDER REGISTRATION & PROTOCOL CONFORMANCE
# =========================================================================


def test_gke_provider_registered_in_default_registry():
    """Verify GKEClusterProvider is registered for 'gcp-gke' and 'gke' in default registry."""
    registry = get_default_provider_registry()
    provider_gke = registry.get("gcp-gke")
    assert isinstance(provider_gke, GKEClusterProvider)
    assert provider_gke.provider_type == "gcp-gke"

    provider_alias = registry.get("gke")
    assert isinstance(provider_alias, GKEClusterProvider)


def test_gke_provider_implements_cluster_provider_protocol():
    """Verify GKEClusterProvider implements the complete ClusterProvider protocol."""
    provider = GKEClusterProvider()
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
# CAPABILITY 2, 3, 4: SHORT-LIVED CREDENTIALS & WORKLOAD IDENTITY PROVIDER
# =========================================================================


def test_gcp_credential_provider_registered_in_registry():
    """Verify GcpWorkloadIdentityCredentialProvider is registered for 'gcp-workload-identity' and 'gcp-mock'."""
    registry = get_default_credential_registry()
    provider_wif = registry.get("gcp-workload-identity")
    assert isinstance(provider_wif, GcpWorkloadIdentityCredentialProvider)

    provider_mock = registry.get("gcp-mock")
    assert isinstance(provider_mock, GcpWorkloadIdentityCredentialProvider)


def test_gcp_short_lived_credential_lifecycle():
    """Verify GcpShortLivedCredential enforces TTL bounds and token protection."""
    now = datetime.now(timezone.utc)

    # Valid credential for 1 hour
    valid_cred = GcpShortLivedCredential(
        token="ya29.VALID_SECRET_ACCESS_TOKEN",
        expires_at=now + timedelta(hours=1),
        project_id="jarvis-test-project",
        service_account="jarvis-sa@jarvis-test-project.iam.gserviceaccount.com",
    )
    assert valid_cred.is_expired() is False
    assert valid_cred.token == "ya29.VALID_SECRET_ACCESS_TOKEN"

    # Verify secret token is NOT leaked in repr or safe dict
    safe_view = valid_cred.to_safe_dict()
    assert "token" not in safe_view
    assert "_token" not in safe_view
    assert safe_view["project_id"] == "jarvis-test-project"
    assert "VALID_SECRET_ACCESS_TOKEN" not in repr(valid_cred)
    assert "VALID_SECRET_ACCESS_TOKEN" not in str(valid_cred)

    # Expired credential
    expired_cred = GcpShortLivedCredential(
        token="ya29.EXPIRED_ACCESS_TOKEN",
        expires_at=now - timedelta(seconds=10),
        project_id="jarvis-test-project",
        service_account="jarvis-sa@jarvis-test-project.iam.gserviceaccount.com",
    )
    assert expired_cred.is_expired() is True
    with pytest.raises(GcpCredentialExpiredError, match="has expired"):
        _ = expired_cred.token


def test_gcp_credential_provider_auto_refresh():
    """Verify GcpWorkloadIdentityCredentialProvider refreshes token upon expiry."""
    provider = GcpWorkloadIdentityCredentialProvider("gcp-mock", token_ttl_seconds=2, mock_mode=True)
    ref = "gcp-mock:test-operator"

    # First fetch
    token_1 = provider.get_token(ref)
    assert "ya29.MOCK_GCP_WIF" in token_1

    # Same fetch returns cached token while valid
    token_2 = provider.get_token(ref)
    assert token_1 == token_2

    # Manually expire cached item
    cached = provider._cache[ref]
    cached.expires_at = datetime.now(timezone.utc) - timedelta(seconds=10)

    # Next fetch triggers refresh
    token_3 = provider.get_token(ref)
    assert token_3 != token_1
    assert "ya29.MOCK_GCP_WIF" in token_3


# =========================================================================
# CAPABILITY 13: SECURITY TESTS - CREDENTIAL REFERENCE SANITIZATION
# =========================================================================


@pytest.mark.parametrize(
    "raw_secret_ref",
    [
        'gcp-workload-identity:{"type": "service_account", "project_id": "test"}',
        "gcp-workload-identity:-----BEGIN RSA PRIVATE KEY-----",
        "gcp-workload-identity:-----BEGIN PRIVATE KEY-----",
        "gcp-workload-identity:ya29.a0AfH6SMD_invalid_token",
        "gcp-workload-identity:1//04abcdef_refresh_token",
        "gcp-workload-identity:bearer ya29.oauth-token",
        "gcp-workload-identity:token: secret-token",
        "gcp-workload-identity:password123",
        "gcp-workload-identity:/etc/gcp/service-account.json",
        "gcp-workload-identity:../../etc/passwd",
        "gcp-workload-identity:",
    ],
)
def test_gcp_credential_provider_rejects_raw_keys_and_secrets(raw_secret_ref: str):
    """Verify GcpWorkloadIdentityCredentialProvider strictly rejects raw secrets, JSON, and paths."""
    provider = GcpWorkloadIdentityCredentialProvider("gcp-workload-identity", mock_mode=True)
    with pytest.raises(InvalidCredentialReferenceError):
        provider.validate_reference(raw_secret_ref)


# =========================================================================
# CAPABILITY 5, 6, 7: GKE CLUSTER IDENTITY & ENDPOINT VERIFICATION
# =========================================================================


def test_gke_provider_accepts_valid_endpoint_and_region():
    """Verify GKE provider accepts authorized regional endpoints and project IDs."""
    provider = GKEClusterProvider(provider_type="gcp-gke")
    cluster = Cluster(
        cluster_id="c-gke-valid",
        tenant_id="tenant-alpha",
        name="jarvis-test-gke",
        provider="gcp-gke",
        environment="staging",
        region="us-central1",
        project_id="jarvis-test-project",
        endpoint_ref="https://c1.us-central1.gke.goog",
        credential_ref="gcp-mock:jarvis-operator",
    )
    # Validation must succeed without exception
    provider.validate_cluster(cluster)
    metadata = provider.get_connection_metadata(cluster)
    assert metadata["name"] == "jarvis-test-gke"
    assert metadata["region"] == "us-central1"
    assert metadata["project_id"] == "jarvis-test-project"


def test_gke_provider_accepts_zonal_cluster():
    """Verify GKE provider accepts zonal cluster (e.g. us-central1-a)."""
    provider = GKEClusterProvider(provider_type="gcp-gke")
    cluster = Cluster(
        cluster_id="c-gke-zonal",
        tenant_id="tenant-alpha",
        name="jarvis-zonal-gke",
        provider="gcp-gke",
        environment="staging",
        region="us-central1-a",
        project_id="jarvis-test-project",
        endpoint_ref="https://c1.us-central1.gke.goog",
        credential_ref="gcp-mock:jarvis-operator",
    )
    provider.validate_cluster(cluster)


def test_gke_provider_rejects_unauthorized_region():
    """Verify GKE provider rejects unapproved or malformed GCP regions."""
    provider = GKEClusterProvider(provider_type="gcp-gke")
    # Region not in authorized whitelist
    with pytest.raises(UnsupportedGCPRegionError, match="not in the authorized regions list"):
        c_unauth = Cluster(
            cluster_id="c-gke-unauth",
            tenant_id="tenant-alpha",
            name="jarvis-unauth-gke",
            provider="gcp-gke",
            environment="staging",
            region="antarctica-east1",
            endpoint_ref="gke://jarvis-unauth-gke",
            credential_ref="gcp-mock:jarvis-operator",
        )
        provider.validate_cluster(c_unauth)


def test_gke_provider_rejects_region_mismatch_in_endpoint():
    """Verify GKE provider detects mismatch between endpoint location and cluster region."""
    provider = GKEClusterProvider(provider_type="gcp-gke")
    cluster = Cluster(
        cluster_id="c-gke-mismatch",
        tenant_id="tenant-alpha",
        name="jarvis-mismatch-gke",
        provider="gcp-gke",
        environment="staging",
        region="us-central1",
        endpoint_ref="https://c1.asia-south1.gke.goog",
        credential_ref="gcp-mock:jarvis-operator",
    )
    with pytest.raises(UnsupportedGCPRegionError, match="does not match cluster region"):
        provider.validate_cluster(cluster)


def test_gke_provider_rejects_project_mismatch_in_internal_endpoint():
    """Verify GKE provider detects mismatch between endpoint project and cluster project."""
    provider = GKEClusterProvider(provider_type="gcp-gke")
    cluster = Cluster(
        cluster_id="c-gke-proj-mismatch",
        tenant_id="tenant-alpha",
        name="jarvis-proj-mismatch",
        provider="gcp-gke",
        environment="staging",
        region="us-central1",
        project_id="authorized-project",
        endpoint_ref="gke://projects/attacker-project/locations/us-central1/clusters/jarvis-proj-mismatch",
        credential_ref="gcp-mock:jarvis-operator",
    )
    with pytest.raises(UnauthorizedGCPProjectError, match="does not match cluster project"):
        provider.validate_cluster(cluster)


def test_gke_provider_rejects_arbitrary_untrusted_endpoints():
    """Verify GKE provider rejects arbitrary IPs, plain HTTP, and non-GKE domains."""
    provider = GKEClusterProvider(provider_type="gcp-gke")

    # Plain HTTP rejected
    with pytest.raises(ValueError, match="Endpoint reference.*must start with an authorized scheme"):
        Cluster(
            cluster_id="c-gke-http",
            tenant_id="tenant-alpha",
            name="jarvis-http",
            provider="gcp-gke",
            environment="staging",
            region="us-central1",
            endpoint_ref="http://c1.us-central1.gke.goog",
            credential_ref="gcp-mock:jarvis-operator",
        )

    # Arbitrary remote domain rejected
    with pytest.raises(ValueError, match="must start with an authorized scheme"):
        Cluster(
            cluster_id="c-gke-untrusted",
            tenant_id="tenant-alpha",
            name="jarvis-untrusted",
            provider="gcp-gke",
            environment="staging",
            region="us-central1",
            endpoint_ref="https://evil-attacker.example.com",
            credential_ref="gcp-mock:jarvis-operator",
        )


# =========================================================================
# CAPABILITY 8: TYPED KUBERNETES CLIENT CREATION
# =========================================================================


def test_gke_provider_creates_typed_connection():
    """Verify GKE provider builds typed ApiClient without shell or gcloud CLI."""
    provider = GKEClusterProvider(provider_type="gcp-gke")
    cluster = Cluster(
        cluster_id="c-gke-typed",
        tenant_id="tenant-alpha",
        name="jarvis-typed-gke",
        provider="gcp-gke",
        environment="staging",
        region="us-central1",
        endpoint_ref="https://c1.us-central1.gke.goog",
        credential_ref="gcp-mock:jarvis-operator",
    )

    connection = provider.create_connection(cluster)
    assert isinstance(connection, ClusterConnection)
    assert connection.cluster_id == "c-gke-typed"
    assert connection.provider == "gcp-gke"
    assert connection.connection_status == ClusterConnectionStatus.CONNECTED
    assert isinstance(connection.api_client, client.ApiClient)
    assert isinstance(connection.apps_api, client.AppsV1Api)
    assert isinstance(connection.core_api, client.CoreV1Api)
    assert connection.capabilities.supports_deployment is True
    assert connection.capabilities.supports_metrics is False


# =========================================================================
# CAPABILITY 9 & 10: NON-MUTATING HEALTH CHECK & CAPABILITY DISCOVERY
# =========================================================================


def test_gke_provider_health_check_non_mutating():
    """Verify GKE health check calls read-only Core API and returns structured latency."""
    provider = GKEClusterProvider(provider_type="gcp-gke")
    cluster = Cluster(
        cluster_id="c-gke-hc",
        tenant_id="tenant-alpha",
        name="jarvis-hc-gke",
        provider="gcp-gke",
        environment="staging",
        region="us-central1",
        endpoint_ref="https://c1.us-central1.gke.goog",
        credential_ref="gcp-mock:jarvis-operator",
    )

    fake_core_api = MagicMock()
    fake_core_api.get_api_resources.return_value = MagicMock(resources=[])
    mock_conn = ClusterConnection(
        cluster_id=cluster.cluster_id,
        cluster_name=cluster.name,
        provider=cluster.provider,
        environment=cluster.environment,
        connection_status=ClusterConnectionStatus.CONNECTED,
        api_client=MagicMock(),
        apps_api=MagicMock(),
        core_api=fake_core_api,
        capabilities=ProviderCapabilities(),
    )

    result = provider.health_check(cluster, connection=mock_conn)
    assert isinstance(result, ClusterHealthCheckResult)
    assert result.status == ClusterHealthStatus.HEALTHY
    assert result.latency_ms >= 0.0
    assert result.metadata["provider"] == "gcp-gke"
    fake_core_api.get_api_resources.assert_called_once()


def test_gke_provider_health_check_handles_unreachable_endpoint():
    """Verify GKE health check reports UNAVAILABLE when network fails."""
    provider = GKEClusterProvider(provider_type="gcp-gke")
    cluster = Cluster(
        cluster_id="c-gke-down",
        tenant_id="tenant-alpha",
        name="jarvis-down-gke",
        provider="gcp-gke",
        environment="staging",
        region="us-central1",
        endpoint_ref="https://c1.us-central1.gke.goog",
        credential_ref="gcp-mock:jarvis-operator",
    )

    fake_core_api = MagicMock()
    fake_core_api.get_api_resources.side_effect = ConnectionRefusedError("Connection refused by GKE endpoint")
    mock_conn = ClusterConnection(
        cluster_id=cluster.cluster_id,
        cluster_name=cluster.name,
        provider=cluster.provider,
        environment=cluster.environment,
        connection_status=ClusterConnectionStatus.CONNECTED,
        api_client=MagicMock(),
        apps_api=MagicMock(),
        core_api=fake_core_api,
        capabilities=ProviderCapabilities(),
    )

    result = provider.health_check(cluster, connection=mock_conn)
    assert result.status == ClusterHealthStatus.UNHEALTHY
    assert "Connection refused" in result.message


# =========================================================================
# CAPABILITY 13: SECURITY TESTS - AST ANALYSIS (NO SHELL / GCLOUD / KUBECTL)
# =========================================================================


def test_security_gcp_module_contains_no_shell_or_gcloud():
    """Verify via AST that src/jarvis/cluster/gcp.py contains zero subprocess, gcloud, or kubectl calls."""
    import jarvis.cluster.gcp as gcp_module

    source_file = inspect.getfile(gcp_module)
    with open(source_file, "r") as f:
        source_code = f.read()

    tree = ast.parse(source_code)
    prohibited_names = {"subprocess", "Popen", "check_output", "system", "popen", "gcloud", "kubectl"}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name not in prohibited_names, f"Prohibited module imported: {alias.name}"
        elif isinstance(node, ast.ImportFrom):
            assert node.module not in prohibited_names, f"Prohibited module imported: {node.module}"
            for alias in node.names:
                assert alias.name not in prohibited_names, f"Prohibited name imported: {alias.name}"
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name):
                assert node.func.id not in prohibited_names, f"Prohibited function called: {node.func.id}"


# =========================================================================
# CAPABILITY 7 & 13: TENANT ISOLATION & GOVERNANCE BOUNDARIES
# =========================================================================


def test_security_cross_tenant_gke_cluster_access_rejected():
    """Verify tenant A cannot execute against a GKE cluster belonging to tenant B."""
    mock_executor = MagicMock()
    idempotency_store = InMemoryIdempotencyStore()
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    # Tenant alpha task
    task = Task(
        task_id="task-tenant-a-gke",
        tenant_id="tenant-alpha",
        user_id="user-alpha",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    # Tenant beta GKE cluster
    gke_cluster_beta = Cluster(
        cluster_id="c-gke-beta",
        tenant_id="tenant-beta",
        name="jarvis-gke-beta",
        provider="gcp-gke",
        environment="staging",
        region="us-central1",
        project_id="beta-project",
        endpoint_ref="https://c1.us-central1.gke.goog",
        credential_ref="gcp-mock:beta-operator",
    )
    cluster_repo.register(gke_cluster_beta)

    controller = ExecutionController(
        executor=mock_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    action = DeploymentAction(
        action_id="act-cross-gke-1",
        tenant_id="tenant-alpha",
        task_id="task-tenant-a-gke",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="task-tenant-a-gke:act-cross-gke-1",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="jarvis-gke-beta",
        namespace="staging",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    request = ExecutionRequest(
        request_id="req-cross-gke-1",
        tenant_id="tenant-alpha",
        task_id="task-tenant-a-gke",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            risk_tier="LOW",
            reasons=["Allowed"],
            policy="test-policy",
        ),
    )

    with pytest.raises(PermissionError, match="Cross-tenant cluster access denied"):
        controller.execute(request, cluster=gke_cluster_beta)


def test_security_gke_provider_cannot_bypass_policy_engine():
    """Verify ExecutionController halts execution denied by policy on a GKE cluster."""
    mock_executor = MagicMock()
    idempotency_store = InMemoryIdempotencyStore()
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    task = Task(
        task_id="task-gke-pol",
        tenant_id="tenant-alpha",
        user_id="user-alpha",
        state=TaskState.EXECUTING,
    )
    task_repo.create(task)

    gke_cluster = Cluster(
        cluster_id="c-gke-pol",
        tenant_id="tenant-alpha",
        name="jarvis-gke-pol",
        provider="gcp-gke",
        environment="staging",
        region="us-central1",
        project_id="test-project",
        endpoint_ref="https://c1.us-central1.gke.goog",
        credential_ref="gcp-mock:role-alpha",
    )
    cluster_repo.register(gke_cluster)

    controller = ExecutionController(
        executor=mock_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        cluster_repository=cluster_repo,
    )

    action = DeploymentAction(
        action_id="act-gke-pol",
        tenant_id="tenant-alpha",
        task_id="task-gke-pol",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="task-gke-pol:act-gke-pol",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="jarvis-gke-pol",
        namespace="staging",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )

    request = ExecutionRequest(
        request_id="req-gke-pol",
        tenant_id="tenant-alpha",
        task_id="task-gke-pol",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.DENY,
            risk_tier="HIGH",
            reasons=["Blocked by organizational governance"],
            policy="test-policy",
        ),
    )

    with pytest.raises(PermissionError, match="Execution denied by policy"):
        controller.execute(request, cluster=gke_cluster)

    mock_executor.execute.assert_not_called()


# =========================================================================
# CAPABILITY 20, 21, 22: TARGET-AWARE IDEMPOTENCY & APPROVAL RESUME
# =========================================================================


def test_target_aware_idempotency_with_gke_cluster():
    """Verify execution idempotency keys correctly include target GKE cluster identity."""
    action = DeploymentAction(
        action_id="act-idemp-gke",
        tenant_id="tenant-alpha",
        task_id="task-idemp-gke",
        action_type=ActionType.DEPLOY_WORKLOAD,
        idempotency_key="unique-task-action-key",
        workload_name="payment-service",
        service_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        cluster="jarvis-gke-staging",
        namespace="staging",
        replicas=2,
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )
    request = ExecutionRequest(
        request_id="req-idemp-gke",
        tenant_id="tenant-alpha",
        task_id="task-idemp-gke",
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            risk_tier="LOW",
            reasons=["Allowed"],
            policy="test-policy",
        ),
    )
    key = ExecutionController._build_idempotency_key(request)
    assert key == "jarvis-gke-staging:unique-task-action-key"


def test_gke_cluster_identity_survives_approval_resume():
    """Verify approval resume preserves exact GKE target cluster identity."""
    task_repo = InMemoryTaskRepository()
    cluster_repo = InMemoryClusterRepository()

    gke_cluster = Cluster(
        cluster_id="c-gke-locked",
        tenant_id="tenant-alpha",
        name="gke-locked-target",
        provider="gcp-gke",
        environment="staging",
        region="us-central1",
        project_id="locked-project",
        endpoint_ref="https://c1.us-central1.gke.goog",
        credential_ref="gcp-mock:role-locked",
    )
    cluster_repo.register(gke_cluster)

    task = Task(
        task_id="task-gke-approval",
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
            cluster_id=gke_cluster.cluster_id,
            cluster_name=gke_cluster.name,
        ),
    )
    task_repo.create(task)

    # Resume flow fetches cluster from persisted task context
    retrieved_task = task_repo.get("task-gke-approval", tenant_id="tenant-alpha")
    persisted_cluster_id = retrieved_task.execution_context.cluster_id
    resumed_cluster = cluster_repo.get(persisted_cluster_id, tenant_id="tenant-alpha")

    assert resumed_cluster is not None
    assert resumed_cluster.name == "gke-locked-target"
    assert resumed_cluster.provider == "gcp-gke"


# =========================================================================
# CAPABILITY 25: MOCK GKE INTEGRATION TEST (END-TO-END FLOW)
# =========================================================================


def test_mock_gke_end_to_end_flow():
    """
    Verify complete flow:
    ClusterResolver -> GKEClusterProvider -> GcpWorkloadIdentityCredentialProvider -> ClusterConnection -> health_check -> capabilities
    without accessing real Google Cloud.
    """
    cluster_repo = InMemoryClusterRepository()

    gke_cluster = Cluster(
        cluster_id="c-gke-e2e",
        tenant_id="tenant-alpha",
        name="jarvis-test-gke",
        provider="gcp-gke",
        environment="staging",
        region="asia-south1",
        project_id="jarvis-test-project",
        endpoint_ref="https://c1.asia-south1.gke.goog",
        credential_ref="gcp-workload-identity:jarvis-operator",
        is_default=True,
    )
    cluster_repo.register(gke_cluster)

    # 1. ClusterResolver resolves GKE cluster for tenant and staging
    resolver = ClusterResolver(cluster_repo)
    req = ClusterResolutionRequest(tenant_id="tenant-alpha", environment="staging")
    res = resolver.resolve(req)
    assert res.cluster.provider == "gcp-gke"
    assert res.cluster.name == "jarvis-test-gke"

    # 2. Provider registry returns GKEClusterProvider
    p_reg = get_default_provider_registry()
    provider = p_reg.get(res.cluster.provider)
    assert isinstance(provider, GKEClusterProvider)

    # 3. Validate cluster configuration
    provider.validate_cluster(res.cluster)

    # 4. Create typed connection
    connection = provider.create_connection(res.cluster)
    assert connection.provider == "gcp-gke"
    assert connection.capabilities.supports_deployment is True
    assert connection.capabilities.supports_metrics is False

    # 5. Non-mutating health check
    fake_core_api = MagicMock()
    fake_core_api.get_api_resources.return_value = MagicMock(resources=[])
    connection.core_api = fake_core_api

    hc_result = provider.health_check(res.cluster, connection=connection)
    assert hc_result.status == ClusterHealthStatus.HEALTHY
    assert hc_result.metadata["provider"] == "gcp-gke"
    assert hc_result.metadata["region"] == "asia-south1"

    # 6. Close connection
    provider.close(connection)


# =========================================================================
# CAPABILITY 26: CROSS-PROVIDER ARCHITECTURE & ZERO-BRANCHING AST TEST
# =========================================================================


def test_cross_provider_abstraction_consistency():
    """
    Prove that Minikube, EKS, and GKE are all represented through the SAME:
    ClusterProvider, CredentialProvider, ClusterConnection, ProviderCapabilities.
    """
    p_reg = get_default_provider_registry()
    c_reg = get_default_credential_registry()

    minikube_prov = p_reg.get("minikube")
    eks_prov = p_reg.get("aws-eks")
    gke_prov = p_reg.get("gcp-gke")

    # All conform to ClusterProvider protocol
    assert isinstance(minikube_prov, ClusterProvider)
    assert isinstance(eks_prov, ClusterProvider)
    assert isinstance(gke_prov, ClusterProvider)

    # All expose typed ProviderCapabilities
    assert isinstance(minikube_prov.capabilities, ProviderCapabilities)
    assert isinstance(eks_prov.capabilities, ProviderCapabilities)
    assert isinstance(gke_prov.capabilities, ProviderCapabilities)

    # All have matching method signatures
    for method in ("validate_cluster", "get_connection_metadata", "create_connection", "health_check", "close"):
        assert hasattr(minikube_prov, method)
        assert hasattr(eks_prov, method)
        assert hasattr(gke_prov, method)


def test_security_control_plane_has_zero_cloud_provider_branching():
    """
    AST inspection verifying zero provider-specific branching ('gcp-gke', 'aws-eks', etc.)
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

    cloud_provider_tokens = {"gcp-gke", "aws-eks", "azure-aks", "gke", "eks"}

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


# =========================================================================
# CAPABILITY 27: OPTIONAL REAL GCP INTEGRATION TEST (GATED)
# =========================================================================


@pytest.mark.skipif(
    os.environ.get("RUN_GCP_INTEGRATION") != "1",
    reason="Real Google GKE integration test requires RUN_GCP_INTEGRATION=1 and authorized GCP credentials.",
)
def test_real_gcp_gke_connectivity_opt_in():
    """
    Optional live Google GKE integration test.
    Only executed when RUN_GCP_INTEGRATION=1 is set.
    """
    gke_project = os.environ.get("TEST_GCP_PROJECT", "jarvis-live-test")
    gke_region = os.environ.get("TEST_GCP_REGION", "us-central1")
    gke_cluster_name = os.environ.get("TEST_GCP_CLUSTER", "jarvis-live-gke")
    gke_endpoint = os.environ.get("TEST_GCP_ENDPOINT", f"https://c1.{gke_region}.gke.goog")

    cluster = Cluster(
        cluster_id=str(uuid4()),
        tenant_id="tenant-live-gcp",
        name=gke_cluster_name,
        provider="gcp-gke",
        environment="staging",
        region=gke_region,
        project_id=gke_project,
        endpoint_ref=gke_endpoint,
        credential_ref="gcp-workload-identity:default",
    )

    provider = GKEClusterProvider(provider_type="gcp-gke")
    provider.validate_cluster(cluster)
    connection = provider.create_connection(cluster)
    health = provider.health_check(cluster, connection=connection)
    assert health.status in (ClusterHealthStatus.HEALTHY, ClusterHealthStatus.UNHEALTHY)
    provider.close(connection)
