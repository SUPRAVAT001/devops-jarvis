"""
Deterministic Action Registry for DevOps Jarvis.

Defines the specification and requirements for every permitted
infrastructure action type before ExecutionController execution.
"""

from dataclasses import dataclass
from typing import FrozenSet

from jarvis.domain.actions import ActionType
from jarvis.domain.risk import RiskLevel


@dataclass(frozen=True)
class ActionSpecification:
    action_type: ActionType
    description: str
    allowed_clusters: FrozenSet[str]
    allowed_namespaces: FrozenSet[str]
    allowed_repositories: FrozenSet[str]
    max_replicas: int
    requires_approval_by_default: bool
    requires_simulation: bool
    supports_rollback: bool
    execution_timeout_seconds: int


class ActionRegistry:
    """Central registry of all permissible infrastructure action types."""

    _REGISTRY: dict[ActionType, ActionSpecification] = {
        ActionType.DEPLOY_WORKLOAD: ActionSpecification(
            action_type=ActionType.DEPLOY_WORKLOAD,
            description="Deploy or update a Kubernetes deployment.",
            allowed_clusters=frozenset({"minikube"}),
            allowed_namespaces=frozenset({"development", "staging", "jarvis-test"}),
            allowed_repositories=frozenset({"payment-service", "nginx", "jarvis-demo"}),
            max_replicas=5,
            requires_approval_by_default=False,
            requires_simulation=True,
            supports_rollback=True,
            execution_timeout_seconds=600,
        ),
        ActionType.ROLLBACK_WORKLOAD: ActionSpecification(
            action_type=ActionType.ROLLBACK_WORKLOAD,
            description="Roll back a Kubernetes deployment to pre-execution state.",
            allowed_clusters=frozenset({"minikube"}),
            allowed_namespaces=frozenset({"development", "staging", "jarvis-test"}),
            allowed_repositories=frozenset({"payment-service", "nginx", "jarvis-demo"}),
            max_replicas=5,
            requires_approval_by_default=False,
            requires_simulation=False,
            supports_rollback=False,
            execution_timeout_seconds=300,
        ),
        ActionType.DEPLOY_CANARY_WORKLOAD: ActionSpecification(
            action_type=ActionType.DEPLOY_CANARY_WORKLOAD,
            description="Deploy a shadow canary Kubernetes deployment.",
            allowed_clusters=frozenset({"minikube"}),
            allowed_namespaces=frozenset({"development", "staging", "jarvis-test"}),
            allowed_repositories=frozenset({"payment-service", "nginx", "jarvis-demo"}),
            max_replicas=5,
            requires_approval_by_default=False,
            requires_simulation=True,
            supports_rollback=True,
            execution_timeout_seconds=600,
        ),
        ActionType.CONFIGURE_TRAFFIC_ROUTING: ActionSpecification(
            action_type=ActionType.CONFIGURE_TRAFFIC_ROUTING,
            description="Adjust traffic distribution weights for progressive rollout.",
            allowed_clusters=frozenset({"minikube"}),
            allowed_namespaces=frozenset({"development", "staging", "jarvis-test"}),
            allowed_repositories=frozenset({"payment-service", "nginx", "jarvis-demo"}),
            max_replicas=5,
            requires_approval_by_default=False,
            requires_simulation=True,
            supports_rollback=True,
            execution_timeout_seconds=300,
        ),
        ActionType.PROMOTE_CANARY_WORKLOAD: ActionSpecification(
            action_type=ActionType.PROMOTE_CANARY_WORKLOAD,
            description="Promote canary to primary workload and update primary deployment.",
            allowed_clusters=frozenset({"minikube"}),
            allowed_namespaces=frozenset({"development", "staging", "jarvis-test"}),
            allowed_repositories=frozenset({"payment-service", "nginx", "jarvis-demo"}),
            max_replicas=5,
            requires_approval_by_default=True,
            requires_simulation=True,
            supports_rollback=True,
            execution_timeout_seconds=600,
        ),
        ActionType.ABORT_CANARY_WORKLOAD: ActionSpecification(
            action_type=ActionType.ABORT_CANARY_WORKLOAD,
            description="Abort canary rollout: restore routing and scale canary to 0.",
            allowed_clusters=frozenset({"minikube"}),
            allowed_namespaces=frozenset({"development", "staging", "jarvis-test"}),
            allowed_repositories=frozenset({"payment-service", "nginx", "jarvis-demo"}),
            max_replicas=5,
            requires_approval_by_default=False,
            requires_simulation=False,
            supports_rollback=False,
            execution_timeout_seconds=300,
        ),
    }

    @classmethod
    def get(cls, action_type: ActionType) -> ActionSpecification:
        if action_type not in cls._REGISTRY:
            raise PermissionError(
                f"Action type '{action_type}' is not registered in the ActionRegistry."
            )
        return cls._REGISTRY[action_type]

    @classmethod
    def is_registered(cls, action_type: ActionType) -> bool:
        return action_type in cls._REGISTRY
