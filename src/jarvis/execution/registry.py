"""
Deterministic Action Registry for DevOps Jarvis.

Defines the specification and requirements for every permitted
infrastructure action type before ExecutionController execution.
"""

from dataclasses import dataclass
from typing import FrozenSet

from jarvis.domain.actions import ActionType, CANONICAL_PROTECTED_SERVICES
from jarvis.domain.risk import RiskLevel

_HOST_PROTECTED_SERVICES_ADVISORY = CANONICAL_PROTECTED_SERVICES


class ActionTypeNotRegisteredError(LookupError, PermissionError):
    """Raised when an action type is not registered in ActionRegistry."""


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
        # -----------------------------------------------------------------------
        # M10.1A: Host service action specifications
        #
        # allowed_clusters / allowed_namespaces / allowed_repositories are empty
        # sentinels — host actions are not Kubernetes-scoped.  Host identity is
        # carried by HostServiceAction.host_id; tenant/host authorization is
        # enforced by M10.1B RiskEngine and ApprovalService.
        #
        # Advisory: operations against protected services (sshd, init, etc.) must
        # be blocked by RiskEngine in M10.1B.  See _HOST_PROTECTED_SERVICES_ADVISORY.
        # -----------------------------------------------------------------------
        ActionType.HOST_SERVICE_START: ActionSpecification(
            action_type=ActionType.HOST_SERVICE_START,
            description="Start a named host system service (M10.1A contract; no execution).",
            allowed_clusters=frozenset(),       # N/A — host actions are not cluster-scoped
            allowed_namespaces=frozenset(),     # N/A — host actions use host_id, not namespace
            allowed_repositories=frozenset(),   # N/A — no container image involved
            max_replicas=0,                     # N/A — service instances are not replicas
            requires_approval_by_default=True,  # Mutating: requires human approval gate
            requires_simulation=True,           # Mutating: dry-run required before execution
            supports_rollback=False,            # HostRollbackAction deferred to M10.1B
            execution_timeout_seconds=300,
        ),
        ActionType.HOST_SERVICE_STOP: ActionSpecification(
            action_type=ActionType.HOST_SERVICE_STOP,
            description="Stop a named host system service (M10.1A contract; no execution).",
            allowed_clusters=frozenset(),
            allowed_namespaces=frozenset(),
            allowed_repositories=frozenset(),
            max_replicas=0,
            requires_approval_by_default=True,  # Mutating: highest-risk host operation
            requires_simulation=True,
            supports_rollback=False,            # HostRollbackAction deferred to M10.1B
            execution_timeout_seconds=300,
        ),
        ActionType.HOST_SERVICE_RESTART: ActionSpecification(
            action_type=ActionType.HOST_SERVICE_RESTART,
            description="Restart a named host system service (M10.1A contract; no execution).",
            allowed_clusters=frozenset(),
            allowed_namespaces=frozenset(),
            allowed_repositories=frozenset(),
            max_replicas=0,
            requires_approval_by_default=True,  # Mutating: may cause service interruption
            requires_simulation=True,
            supports_rollback=False,            # HostRollbackAction deferred to M10.1B
            execution_timeout_seconds=300,
        ),
        ActionType.HOST_SERVICE_STATUS: ActionSpecification(
            action_type=ActionType.HOST_SERVICE_STATUS,
            description="Query status of a named host system service (M10.1A contract; no execution).",
            allowed_clusters=frozenset(),
            allowed_namespaces=frozenset(),
            allowed_repositories=frozenset(),
            max_replicas=0,
            requires_approval_by_default=False,  # Read-only: no approval required
            requires_simulation=False,            # Read-only: no simulation required
            supports_rollback=False,
            execution_timeout_seconds=60,
        ),
        ActionType.HOST_SERVICE_ROLLBACK: ActionSpecification(
            action_type=ActionType.HOST_SERVICE_ROLLBACK,
            description="Roll back a host service operation to prior state (M10.1B).",
            allowed_clusters=frozenset(),
            allowed_namespaces=frozenset(),
            allowed_repositories=frozenset(),
            max_replicas=0,
            requires_approval_by_default=False,
            requires_simulation=False,
            supports_rollback=False,
            execution_timeout_seconds=300,
        ),
    }

    @classmethod
    def get(cls, action_type: ActionType) -> ActionSpecification:
        if action_type not in cls._REGISTRY:
            raise ActionTypeNotRegisteredError(
                f"Action type '{action_type}' is not registered in the ActionRegistry."
            )
        return cls._REGISTRY[action_type]

    @classmethod
    def is_registered(cls, action_type: ActionType) -> bool:
        return action_type in cls._REGISTRY
