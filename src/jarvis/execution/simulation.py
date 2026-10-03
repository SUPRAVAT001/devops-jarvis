"""
Deterministic dry-run validation for infrastructure actions.

Simulation must not mutate or contact Kubernetes.
Simulation executes against the SAME resolved target cluster that will be used for execution.
"""

from jarvis.cluster.repository import ClusterRepository
from jarvis.domain.actions import DeploymentAction
from jarvis.domain.cluster import Cluster, ClusterHealthStatus
from jarvis.domain.simulation import SimulationResult


class SimulationService:
    """
    Deterministic dry-run validation for infrastructure actions.

    Simulation must not mutate or contact Kubernetes.
    """

    ALLOWED_CLUSTER = "minikube"
    ALLOWED_CLUSTERS = {"minikube"}
    ALLOWED_NAMESPACES = {"development", "staging", "jarvis-test"}
    MAX_REPLICAS = 5

    def __init__(self, cluster_repository: ClusterRepository | None = None) -> None:
        self._cluster_repository = cluster_repository

    def simulate(
        self,
        action: DeploymentAction,
        *,
        cluster: Cluster | None = None,
    ) -> SimulationResult:
        try:
            target_cluster = self._validate_cluster(action, cluster=cluster)
            self._validate_namespace(action, cluster=target_cluster)
            self._validate_replicas(action)

            target_display = target_cluster.name if target_cluster else action.cluster
            return SimulationResult(
                action_id=action.action_id,
                passed=True,
                message=(
                    f"Simulation passed for deployment "
                    f"'{action.workload_name}' on cluster '{target_display}'. "
                    f"No infrastructure was modified."
                ),
            )

        except (PermissionError, ValueError) as exc:
            return SimulationResult(
                action_id=action.action_id,
                passed=False,
                message=f"Simulation failed: {exc}",
            )

    def _validate_cluster(
        self,
        action: DeploymentAction,
        cluster: Cluster | None = None,
    ) -> Cluster | None:
        target_cluster = cluster
        if target_cluster is None and self._cluster_repository is not None:
            target_cluster = self._cluster_repository.get(
                action.cluster,
                tenant_id=action.tenant_id,
            ) or self._cluster_repository.get_by_name(
                action.cluster,
                tenant_id=action.tenant_id,
            )

        if target_cluster is not None:
            if target_cluster.tenant_id != action.tenant_id:
                raise PermissionError(
                    f"Cross-tenant cluster access denied: cluster '{target_cluster.name}' "
                    f"does not belong to tenant '{action.tenant_id}'."
                )
            if not target_cluster.enabled:
                raise PermissionError(
                    f"Cluster '{target_cluster.name}' is disabled."
                )
            if target_cluster.health_status == ClusterHealthStatus.UNHEALTHY:
                raise PermissionError(
                    f"Cluster '{target_cluster.name}' is unhealthy."
                )
            return target_cluster

        # Fallback to single-cluster legacy validation if no cluster_repository is provided
        if action.cluster not in self.ALLOWED_CLUSTERS and action.cluster != self.ALLOWED_CLUSTER:
            raise PermissionError(
                f"Cluster '{action.cluster}' is not allowed by "
                "the simulation policy."
            )
        return None

    def _validate_namespace(
        self,
        action: DeploymentAction,
        cluster: Cluster | None = None,
    ) -> None:
        if cluster is not None:
            if not cluster.is_namespace_permitted(action.namespace):
                raise PermissionError(
                    f"Namespace '{action.namespace}' is not allowed on cluster '{cluster.name}' "
                    "by the simulation policy."
                )
            return

        if action.namespace not in self.ALLOWED_NAMESPACES:
            raise PermissionError(
                f"Namespace '{action.namespace}' is not allowed by "
                "the simulation policy."
            )

    @classmethod
    def _validate_replicas(cls, action: DeploymentAction) -> None:
        if action.replicas > cls.MAX_REPLICAS:
            raise PermissionError(
                f"Replica count '{action.replicas}' exceeds the "
                f"maximum allowed value of {cls.MAX_REPLICAS}."
            )
