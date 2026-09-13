from jarvis.domain.actions import DeploymentAction
from jarvis.domain.simulation import SimulationResult


class SimulationService:
    """
    Deterministic dry-run validation for infrastructure actions.

    Simulation must not mutate or contact Kubernetes.
    """

    ALLOWED_CLUSTER = "minikube"
    ALLOWED_NAMESPACES = {"development", "staging", "jarvis-test"}
    MAX_REPLICAS = 5

    def simulate(self, action: DeploymentAction) -> SimulationResult:
        try:
            self._validate_cluster(action)
            self._validate_namespace(action)
            self._validate_replicas(action)

            return SimulationResult(
                action_id=action.action_id,
                passed=True,
                message=(
                    f"Simulation passed for deployment "
                    f"'{action.workload_name}'. No infrastructure was modified."
                ),
            )

        except (PermissionError, ValueError) as exc:
            return SimulationResult(
                action_id=action.action_id,
                passed=False,
                message=f"Simulation failed: {exc}",
            )

    @classmethod
    def _validate_cluster(cls, action: DeploymentAction) -> None:
        if action.cluster != cls.ALLOWED_CLUSTER:
            raise PermissionError(
                f"Cluster '{action.cluster}' is not allowed by "
                "the simulation policy."
            )

    @classmethod
    def _validate_namespace(cls, action: DeploymentAction) -> None:
        if action.namespace not in cls.ALLOWED_NAMESPACES:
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
