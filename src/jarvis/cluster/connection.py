"""
Cluster connection context, health, and provider capabilities for DevOps Jarvis.

Provides typed connection models that encapsulate verified Kubernetes clients,
safe execution metadata, and target cluster capabilities.
Raw credentials and Kubernetes client objects are NEVER persisted or returned via API.
"""

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from pydantic import BaseModel, Field
from kubernetes import client

from jarvis.domain.cluster import ClusterHealthStatus


class ClusterConnectionStatus(StrEnum):
    """Lifecycle status of a cluster connection."""

    CONNECTED = "CONNECTED"
    DEGRADED = "DEGRADED"
    DISCONNECTED = "DISCONNECTED"
    FAILED = "FAILED"


class ProviderCapabilities(BaseModel):
    """
    Typed provider capabilities indicating supported operational actions.

    Used by ExecutionController, PolicyEngine, and RiskEngine to verify
    target capabilities prior to dispatch without provider-specific branching.
    """

    supports_deployment: bool = Field(
        default=True,
        description="Whether the provider supports workload deployments.",
    )
    supports_rollback: bool = Field(
        default=True,
        description="Whether the provider supports workload rollbacks.",
    )
    supports_scale: bool = Field(
        default=True,
        description="Whether the provider supports replica scaling.",
    )
    supports_logs: bool = Field(
        default=True,
        description="Whether the provider supports fetching container logs.",
    )
    supports_metrics: bool = Field(
        default=False,
        description="Whether the provider supports live metric queries.",
    )
    supports_namespace_operations: bool = Field(
        default=True,
        description="Whether the provider supports namespace lifecycle queries.",
    )

    def is_action_supported(self, action_type: str) -> bool:
        """Verify if a specific action type is supported by these capabilities."""
        norm_type = action_type.lower()
        if "deploy" in norm_type or "promote" in norm_type or "route" in norm_type or "routing" in norm_type:
            return self.supports_deployment
        if "rollback" in norm_type or "abort" in norm_type:
            return self.supports_rollback
        if "scale" in norm_type:
            return self.supports_scale
        return False



class ClusterHealthCheckResult(BaseModel):
    """Structured, non-mutating health check evaluation of a cluster."""

    status: ClusterHealthStatus = Field(
        ...,
        description="Deterministic health evaluation status.",
    )
    latency_ms: float = Field(
        default=0.0,
        description="Round-trip API latency in milliseconds.",
    )
    message: str = Field(
        default="",
        description="Diagnostic or descriptive health message.",
    )
    checked_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when the health check was performed.",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Safe diagnostic metadata (provider, region, etc.).",
    )


class ClusterConnection:
    """
    In-memory typed connection to an authorized Kubernetes cluster.

    Encapsulates:
    - Target cluster identity
    - Provider type and environment
    - Connection status
    - Verified typed Kubernetes API clients
    - Target capabilities

    Security Invariants:
    - Never serialized into PostgreSQL.
    - Never returned by API endpoints.
    - Never stores raw credential material.
    - Masks client details in string representations.
    """

    def __init__(
        self,
        cluster_id: str,
        cluster_name: str,
        provider: str,
        environment: str,
        connection_status: ClusterConnectionStatus,
        api_client: client.ApiClient,
        apps_api: client.AppsV1Api,
        core_api: client.CoreV1Api,
        capabilities: ProviderCapabilities,
        connected_at: datetime | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        self.cluster_id = cluster_id
        self.cluster_name = cluster_name
        self.provider = provider
        self.environment = environment
        self.connection_status = connection_status
        self.api_client = api_client
        self.apps_api = apps_api
        self.core_api = core_api
        self.capabilities = capabilities
        self.connected_at = connected_at or datetime.now(timezone.utc)
        self._metadata = metadata or {}

    @property
    def metadata(self) -> dict[str, Any]:
        """Safe connection metadata dictionary."""
        return dict(self._metadata)

    def close(self) -> None:
        """Close client sessions and release underlying resources."""
        if hasattr(self.api_client, "close") and callable(self.api_client.close):
            try:
                self.api_client.close()
            except Exception:
                pass
        self.connection_status = ClusterConnectionStatus.DISCONNECTED

    def to_safe_dict(self) -> dict[str, Any]:
        """
        Return safe, non-sensitive metadata for auditing or telemetry.
        Omits API clients and any raw connection parameters.
        """
        return {
            "cluster_id": self.cluster_id,
            "cluster_name": self.cluster_name,
            "provider": self.provider,
            "environment": self.environment,
            "connection_status": self.connection_status.value,
            "capabilities": self.capabilities.model_dump(),
            "connected_at": self.connected_at.isoformat(),
        }

    def __repr__(self) -> str:
        return (
            f"<ClusterConnection(cluster_id='{self.cluster_id}', "
            f"name='{self.cluster_name}', provider='{self.provider}', "
            f"status='{self.connection_status.value}')>"
        )
