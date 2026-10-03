"""
Deterministic Cluster Resolver for DevOps Jarvis M3 Phase 1.

Resolves authorized Kubernetes target clusters based on deterministic policy rules.
Cluster selection is NEVER performed directly by the LLM.
Ambiguous matches are strictly rejected with an explicit target requirement.
"""

from pydantic import BaseModel, Field
from jarvis.cluster.repository import ClusterRepository
from jarvis.domain.cluster import (
    AmbiguousClusterError,
    Cluster,
    ClusterDisabledError,
    ClusterNotFoundError,
    ClusterUnauthorizedError,
)


class ClusterResolutionRequest(BaseModel):
    """Input parameters for deterministic target cluster resolution."""

    tenant_id: str = Field(..., min_length=1)
    environment: str = Field(..., min_length=1)
    explicit_cluster_id: str | None = None
    explicit_cluster_name: str | None = None
    region: str | None = None
    namespace: str | None = None
    workload: str | None = None


class ClusterResolutionResult(BaseModel):
    """Result of deterministic target cluster resolution."""

    cluster: Cluster
    decision_reason: str
    matched_rule: str


class ClusterResolver:
    """
    Deterministic resolver for Kubernetes cluster targets.

    Resolution precedence:
    1. Explicit authorized cluster_id
    2. Explicit authorized cluster_name
    3. Exactly one enabled cluster matching tenant + environment (+ optional region/namespace)
    4. Exactly one configured default cluster for tenant + environment
    5. Otherwise reject as ambiguous (requires explicit target)
    """

    def __init__(self, cluster_repository: ClusterRepository) -> None:
        self._repository = cluster_repository

    def resolve(self, request: ClusterResolutionRequest) -> ClusterResolutionResult:
        tenant_id = request.tenant_id
        requested_env = request.environment

        # Rule 1: Explicit cluster_id
        if request.explicit_cluster_id:
            cluster = self._repository.get(
                request.explicit_cluster_id,
                tenant_id=tenant_id,
            )
            if cluster is None:
                raise ClusterNotFoundError(
                    f"Cluster '{request.explicit_cluster_id}' not found for tenant '{tenant_id}'."
                )
            if not cluster.enabled:
                raise ClusterDisabledError(
                    f"Cluster '{cluster.name}' ({cluster.cluster_id}) is disabled."
                )
            if cluster.environment != requested_env:
                raise ClusterUnauthorizedError(
                    f"Cluster '{cluster.name}' is in environment '{cluster.environment}', "
                    f"which does not match requested environment '{requested_env}'."
                )
            if request.namespace and not cluster.is_namespace_permitted(request.namespace):
                raise ClusterUnauthorizedError(
                    f"Namespace '{request.namespace}' is not permitted on cluster '{cluster.name}'."
                )

            return ClusterResolutionResult(
                cluster=cluster,
                decision_reason=f"Resolved via explicit cluster_id '{cluster.cluster_id}'.",
                matched_rule="explicit_cluster_id",
            )

        # Rule 2: Explicit cluster_name
        if request.explicit_cluster_name:
            cluster = self._repository.get_by_name(
                request.explicit_cluster_name,
                tenant_id=tenant_id,
            )
            if cluster is None:
                raise ClusterNotFoundError(
                    f"Cluster '{request.explicit_cluster_name}' not found for tenant '{tenant_id}'."
                )
            if not cluster.enabled:
                raise ClusterDisabledError(
                    f"Cluster '{cluster.name}' ({cluster.cluster_id}) is disabled."
                )
            if cluster.environment != requested_env:
                raise ClusterUnauthorizedError(
                    f"Cluster '{cluster.name}' is in environment '{cluster.environment}', "
                    f"which does not match requested environment '{requested_env}'."
                )
            if request.namespace and not cluster.is_namespace_permitted(request.namespace):
                raise ClusterUnauthorizedError(
                    f"Namespace '{request.namespace}' is not permitted on cluster '{cluster.name}'."
                )

            return ClusterResolutionResult(
                cluster=cluster,
                decision_reason=f"Resolved via explicit cluster_name '{cluster.name}'.",
                matched_rule="explicit_cluster_name",
            )

        # Rule 3: Query enabled clusters for tenant + environment
        candidate_clusters = self._repository.list_for_tenant(
            tenant_id=tenant_id,
            environment=requested_env,
            enabled_only=True,
        )

        # Apply region filter if specified
        if request.region:
            candidate_clusters = [c for c in candidate_clusters if c.region == request.region]

        # Apply namespace filter if specified
        if request.namespace:
            candidate_clusters = [c for c in candidate_clusters if c.is_namespace_permitted(request.namespace)]

        if not candidate_clusters:
            raise ClusterNotFoundError(
                f"No enabled clusters found for tenant '{tenant_id}' in environment '{requested_env}'."
            )

        if len(candidate_clusters) == 1:
            cluster = candidate_clusters[0]
            return ClusterResolutionResult(
                cluster=cluster,
                decision_reason=(
                    f"Resolved single matching cluster '{cluster.name}' for "
                    f"tenant '{tenant_id}' in environment '{requested_env}'."
                ),
                matched_rule="tenant_environment_unique_match",
            )

        # Rule 4: Configured default
        defaults = [c for c in candidate_clusters if c.is_default]
        if len(defaults) == 1:
            cluster = defaults[0]
            return ClusterResolutionResult(
                cluster=cluster,
                decision_reason=(
                    f"Resolved default cluster '{cluster.name}' among {len(candidate_clusters)} "
                    f"candidates for tenant '{tenant_id}' in environment '{requested_env}'."
                ),
                matched_rule="tenant_environment_default",
            )

        # Rule 5: Ambiguous — REJECT!
        cluster_names = [c.name for c in candidate_clusters]
        raise AmbiguousClusterError(
            f"Ambiguous cluster resolution: found {len(candidate_clusters)} matching clusters "
            f"({', '.join(cluster_names)}) for environment '{requested_env}'. "
            "An explicit target cluster is required."
        )
