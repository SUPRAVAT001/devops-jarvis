"""
Credential Boundary and Kubernetes Client Factory for DevOps Jarvis M3 Phase 2A.

Enforces:
1. LLM cannot directly select credentials.
2. LLM cannot directly access kubeconfig paths.
3. LLM cannot construct arbitrary Kubernetes API clients.
4. Arbitrary URLs and filesystem paths are rejected.
5. Produces typed Kubernetes Python client objects for authorized clusters.
6. Delegates provider-specific connection creation to ClusterProvider adapters.
"""

from typing import Protocol
from kubernetes import client

from jarvis.cluster.connection import (
    ClusterConnection,
    ClusterConnectionStatus,
    ClusterHealthCheckResult,
    ProviderCapabilities,
)
from jarvis.cluster.credentials import (
    CredentialProviderRegistry,
    get_default_credential_registry,
)
from jarvis.cluster.provider import (
    ClusterProviderRegistry,
    get_default_provider_registry,
)
from jarvis.domain.cluster import (
    Cluster,
    ClusterHealthStatus,
    InvalidClusterConfigurationError,
)


class ClusterClientFactory(Protocol):
    """Factory interface for typed Kubernetes API clients and connections."""

    def get_api_client(self, cluster: Cluster) -> client.ApiClient:
        """Return a typed ApiClient configured for the authorized cluster."""
        ...

    def get_apps_api(self, cluster: Cluster) -> client.AppsV1Api:
        """Return a typed AppsV1Api configured for the authorized cluster."""
        ...

    def get_core_api(self, cluster: Cluster) -> client.CoreV1Api:
        """Return a typed CoreV1Api configured for the authorized cluster."""
        ...

    def get_connection(self, cluster: Cluster) -> ClusterConnection:
        """Return a typed ClusterConnection context for the authorized cluster."""
        ...

    def health_check(self, cluster: Cluster) -> ClusterHealthCheckResult:
        """Perform a structured, non-mutating health check on the target cluster."""
        ...

    def get_capabilities(self, cluster: Cluster) -> ProviderCapabilities:
        """Return provider capabilities for the target cluster."""
        ...


class DefaultClusterClientFactory:
    """
    Standard Kubernetes client factory enforcing the credential boundary.

    Delegates client and connection lifecycle to registered ClusterProvider adapters.
    Prevents arbitrary remote URLs, arbitrary local path injection, and credential leakage.
    """

    def __init__(
        self,
        provider_registry: ClusterProviderRegistry | None = None,
        credential_registry: CredentialProviderRegistry | None = None,
    ) -> None:
        self._provider_registry = provider_registry or get_default_provider_registry()
        self._credential_registry = credential_registry or get_default_credential_registry()
        self._test_clients: dict[str, tuple[client.ApiClient, client.AppsV1Api, client.CoreV1Api]] = {}
        self._test_capabilities: dict[str, ProviderCapabilities] = {}

    def register_test_client(
        self,
        cluster_identifier: str,
        *,
        api_client: client.ApiClient | None = None,
        apps_api: client.AppsV1Api | None = None,
        core_api: client.CoreV1Api | None = None,
        capabilities: ProviderCapabilities | None = None,
    ) -> None:
        """Register mock or test clients for unit/integration testing."""
        api_c = api_client or client.ApiClient()
        apps_v1 = apps_api or client.AppsV1Api(api_client=api_c)
        core_v1 = core_api or client.CoreV1Api(api_client=api_c)
        self._test_clients[cluster_identifier] = (api_c, apps_v1, core_v1)
        if capabilities is not None:
            self._test_capabilities[cluster_identifier] = capabilities

    def _validate_credential_ref(self, cluster: Cluster) -> str:
        """
        Validate credential_ref format for backward compatibility.
        Delegates validation to the provider registry.
        """
        ref = cluster.credential_ref.strip()
        if not ref:
            raise InvalidClusterConfigurationError(
                f"Cluster '{cluster.name}' has an empty credential_ref."
            )

        if ref.startswith("/") or ref.startswith("\\") or ".." in ref:
            raise InvalidClusterConfigurationError(
                f"Prohibited filesystem path in credential_ref: '{ref}'."
            )

        if ":" not in ref:
            raise InvalidClusterConfigurationError(
                f"Invalid credential_ref scheme: '{ref}'. Expected format '<scheme>:<reference>'."
            )

        scheme, context = ref.split(":", 1)
        if not self._credential_registry.supports_scheme(scheme):
            raise InvalidClusterConfigurationError(
                f"Unsupported credential scheme '{scheme}' for cluster '{cluster.name}'."
            )

        return context.strip()

    def get_connection(self, cluster: Cluster) -> ClusterConnection:
        """Obtain a typed ClusterConnection, using test overrides if registered."""
        # Check test overrides by cluster_id or name
        match_key = None
        if cluster.cluster_id in self._test_clients:
            match_key = cluster.cluster_id
        elif cluster.name in self._test_clients:
            match_key = cluster.name

        if match_key is not None:
            api_c, apps_v1, core_v1 = self._test_clients[match_key]
            caps = self._test_capabilities.get(match_key) or ProviderCapabilities()
            return ClusterConnection(
                cluster_id=cluster.cluster_id,
                cluster_name=cluster.name,
                provider=cluster.provider,
                environment=cluster.environment,
                connection_status=ClusterConnectionStatus.CONNECTED,
                api_client=api_c,
                apps_api=apps_v1,
                core_api=core_v1,
                capabilities=caps,
            )

        # Validate credential ref upfront for backward compatibility
        self._validate_credential_ref(cluster)
        provider_name = getattr(cluster, "provider", "minikube") or "minikube"
        provider = self._provider_registry.get(provider_name)
        return provider.create_connection(cluster)

    def get_api_client(self, cluster: Cluster) -> client.ApiClient:
        """Return ApiClient via registered test client or provider adapter."""
        if cluster.cluster_id in self._test_clients:
            return self._test_clients[cluster.cluster_id][0]
        if cluster.name in self._test_clients:
            return self._test_clients[cluster.name][0]

        connection = self.get_connection(cluster)
        return connection.api_client

    def get_apps_api(self, cluster: Cluster) -> client.AppsV1Api:
        """Return AppsV1Api via registered test client or provider adapter."""
        if cluster.cluster_id in self._test_clients:
            return self._test_clients[cluster.cluster_id][1]
        if cluster.name in self._test_clients:
            return self._test_clients[cluster.name][1]

        connection = self.get_connection(cluster)
        return connection.apps_api

    def get_core_api(self, cluster: Cluster) -> client.CoreV1Api:
        """Return CoreV1Api via registered test client or provider adapter."""
        if cluster.cluster_id in self._test_clients:
            return self._test_clients[cluster.cluster_id][2]
        if cluster.name in self._test_clients:
            return self._test_clients[cluster.name][2]

        connection = self.get_connection(cluster)
        return connection.core_api

    def health_check(self, cluster: Cluster) -> ClusterHealthCheckResult:
        """Execute a structured non-mutating health check via provider adapter."""
        match_key = None
        if cluster.cluster_id in self._test_clients:
            match_key = cluster.cluster_id
        elif cluster.name in self._test_clients:
            match_key = cluster.name

        if match_key is not None:
            return ClusterHealthCheckResult(
                status=ClusterHealthStatus.HEALTHY,
                latency_ms=1.0,
                message="Mock test cluster healthy.",
            )

        provider = self._provider_registry.get(cluster.provider)
        return provider.health_check(cluster)

    def get_capabilities(self, cluster: Cluster) -> ProviderCapabilities:
        """Retrieve operational capabilities for the cluster."""
        match_key = None
        if cluster.cluster_id in self._test_capabilities:
            match_key = cluster.cluster_id
        elif cluster.name in self._test_capabilities:
            match_key = cluster.name

        if match_key is not None:
            return self._test_capabilities[match_key]

        provider = self._provider_registry.get(cluster.provider)
        return provider.capabilities
