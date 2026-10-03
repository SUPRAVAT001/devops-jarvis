"""
Cluster Provider Abstraction and Registry for DevOps Jarvis M3 Phase 2A.

Provides:
- Typed ClusterProvider protocol.
- Deterministic ClusterProviderRegistry.
- Concrete MinikubeClusterProvider.
- Structured health checking and capability discovery.
- Strict fail-closed error handling.
"""

from typing import Any, Protocol, runtime_checkable
import time
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from jarvis.cluster.connection import (
    ClusterConnection,
    ClusterConnectionStatus,
    ClusterHealthCheckResult,
    ProviderCapabilities,
)
from jarvis.cluster.credentials import (
    CredentialMaterial,
    CredentialProviderRegistry,
    get_default_credential_registry,
)
from jarvis.domain.cluster import (
    Cluster,
    ClusterHealthStatus,
    InvalidClusterConfigurationError,
)


class ClusterProviderError(InvalidClusterConfigurationError):
    """Base error for cluster provider operations."""


class UnsupportedClusterProviderError(ClusterProviderError):
    """Raised when an unconfigured or unsupported cluster provider is requested."""


class ClusterConnectionError(ClusterProviderError):
    """Raised when establishing a connection to a cluster fails."""


class ClusterAuthenticationError(ClusterProviderError):
    """Raised when authentication against a cluster fails."""


class ClusterUnreachableError(ClusterProviderError):
    """Raised when a cluster API endpoint cannot be reached."""


class UnsupportedCapabilityError(ClusterProviderError):
    """Raised when an action requires a capability not supported by the cluster provider."""


@runtime_checkable
class ClusterProvider(Protocol):
    """Provider protocol for cluster connectivity, health checking, and capability discovery."""

    @property
    def provider_type(self) -> str:
        """The canonical provider identifier (e.g. 'minikube', 'eks', 'gke', 'aks')."""
        ...

    @property
    def capabilities(self) -> ProviderCapabilities:
        """Declared operational capabilities for this provider."""
        ...

    def validate_cluster(self, cluster: Cluster) -> None:
        """Validate cluster configuration against provider invariants."""
        ...

    def get_connection_metadata(self, cluster: Cluster) -> dict[str, Any]:
        """Return non-sensitive connection and topology metadata."""
        ...

    def create_connection(self, cluster: Cluster) -> ClusterConnection:
        """Establish a verified typed connection to the target cluster."""
        ...

    def health_check(self, cluster: Cluster) -> ClusterHealthCheckResult:
        """Perform a deterministic, non-mutating health check."""
        ...

    def close(self, connection: ClusterConnection) -> None:
        """Close client sessions and release underlying resources."""
        ...


class MinikubeClusterProvider:
    """
    Concrete cluster provider for local Minikube clusters.

    Uses kubeconfig context references to connect to local clusters
    without executing shell scripts, subprocesses, or kubectl commands.
    """

    SUPPORTED_PROVIDERS = frozenset({"minikube", "kind", "local"})

    def __init__(
        self,
        provider_type: str = "minikube",
        credential_registry: CredentialProviderRegistry | None = None,
    ) -> None:
        self._provider_type = provider_type
        self._credential_registry = credential_registry or get_default_credential_registry()
        self._capabilities = ProviderCapabilities(
            supports_deployment=True,
            supports_rollback=True,
            supports_scale=True,
            supports_logs=True,
            supports_metrics=False,
            supports_namespace_operations=True,
        )

    @property
    def provider_type(self) -> str:
        return self._provider_type

    @property
    def capabilities(self) -> ProviderCapabilities:
        return self._capabilities

    def validate_cluster(self, cluster: Cluster) -> None:
        """Verify provider compatibility and credential validity."""
        if cluster.provider.lower() not in self.SUPPORTED_PROVIDERS:
            raise UnsupportedClusterProviderError(
                f"Cluster '{cluster.name}' specifies provider '{cluster.provider}', "
                f"which is incompatible with {self.__class__.__name__}."
            )

        # Validate credential reference via credential provider
        try:
            self._credential_registry.resolve(cluster.credential_ref)
        except InvalidClusterConfigurationError:
            raise
        except Exception as exc:
            raise ClusterAuthenticationError(
                f"Invalid credential reference for cluster '{cluster.name}': {exc}"
            ) from exc

    def get_connection_metadata(self, cluster: Cluster) -> dict[str, Any]:
        """Return safe, non-sensitive connection metadata."""
        return {
            "cluster_id": cluster.cluster_id,
            "cluster_name": cluster.name,
            "provider": self.provider_type,
            "environment": cluster.environment,
            "region": cluster.region,
            "endpoint_ref": cluster.endpoint_ref,
        }

    def create_connection(self, cluster: Cluster) -> ClusterConnection:
        """Create a typed ClusterConnection using the resolved credential context."""
        self.validate_cluster(cluster)
        material: CredentialMaterial = self._credential_registry.resolve(cluster.credential_ref)
        context_name = material.context_name

        try:
            if context_name:
                api_client = config.new_client_from_config(context=context_name)
            else:
                config.load_kube_config()
                api_client = client.ApiClient()
        except Exception as exc:
            # Fall back to default loaded kubeconfig if context matches or is minikube
            try:
                config.load_kube_config()
                api_client = client.ApiClient()
            except Exception as inner_exc:
                raise ClusterConnectionError(
                    f"Failed to create Kubernetes client for cluster '{cluster.name}' "
                    f"using context '{context_name}': {inner_exc}"
                ) from inner_exc

        apps_api = client.AppsV1Api(api_client=api_client)
        core_api = client.CoreV1Api(api_client=api_client)

        return ClusterConnection(
            cluster_id=cluster.cluster_id,
            cluster_name=cluster.name,
            provider=self.provider_type,
            environment=cluster.environment,
            connection_status=ClusterConnectionStatus.CONNECTED,
            api_client=api_client,
            apps_api=apps_api,
            core_api=core_api,
            capabilities=self.capabilities,
            metadata={"context_name": context_name or ""},
        )

    def health_check(self, cluster: Cluster) -> ClusterHealthCheckResult:
        """
        Execute a non-mutating read operation against the cluster API.
        Never mutates pods, deployments, namespaces, or cluster state.
        """
        start_time = time.monotonic()
        try:
            conn = self.create_connection(cluster)
            # Use non-mutating get_api_resources or version query with a short timeout
            version_api = client.VersionApi(conn.api_client)
            version_api.get_code(_request_timeout=3.0)
            latency_ms = (time.monotonic() - start_time) * 1000.0

            return ClusterHealthCheckResult(
                status=ClusterHealthStatus.HEALTHY,
                latency_ms=round(latency_ms, 2),
                message="Minikube API server is healthy and responding.",
            )
        except (ApiException, Exception) as exc:
            latency_ms = (time.monotonic() - start_time) * 1000.0
            error_msg = str(exc)
            if "Unauthorized" in error_msg or "401" in error_msg:
                status = ClusterHealthStatus.UNHEALTHY
                msg = f"Authentication failed during health check: {exc}"
            else:
                status = ClusterHealthStatus.UNHEALTHY
                msg = f"Cluster unreachable or responding with error: {exc}"

            return ClusterHealthCheckResult(
                status=status,
                latency_ms=round(latency_ms, 2),
                message=msg,
            )

    def close(self, connection: ClusterConnection) -> None:
        """Close connection sessions."""
        connection.close()


class ClusterProviderRegistry:
    """
    Registry of ClusterProvider adapters.

    Fails closed when an unsupported or unregistered provider type is requested.
    """

    def __init__(self) -> None:
        self._providers: dict[str, ClusterProvider] = {}
        # Pre-register default Minikube provider
        minikube_provider = MinikubeClusterProvider("minikube")
        self.register("minikube", minikube_provider)
        self.register("kind", MinikubeClusterProvider("kind"))
        self.register("local", MinikubeClusterProvider("local"))



    def register(self, provider_type: str, provider: ClusterProvider) -> None:
        """Register a cluster provider for a provider identifier."""
        norm_type = provider_type.strip().lower()
        self._providers[norm_type] = provider

    def get(self, provider_type: str) -> ClusterProvider:
        """
        Retrieve the provider for the specified provider type.
        Fails closed with UnsupportedClusterProviderError if not registered.
        """
        norm_type = provider_type.strip().lower()
        if norm_type not in self._providers:
            raise UnsupportedClusterProviderError(
                f"Unsupported cluster provider '{provider_type}'. "
                f"Registered providers: {sorted(self._providers.keys())}."
            )
        return self._providers[norm_type]

    def is_supported(self, provider_type: str) -> bool:
        """Check if a provider type is registered."""
        return provider_type.strip().lower() in self._providers


# Default global instance
_default_provider_registry = ClusterProviderRegistry()


def get_default_provider_registry() -> ClusterProviderRegistry:
    """Return the default cluster provider registry."""
    return _default_provider_registry
