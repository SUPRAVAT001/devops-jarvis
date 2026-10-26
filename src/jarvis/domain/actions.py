import re
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator
from uuid import UUID


class ActionType(StrEnum):
    """Actions that Jarvis is explicitly allowed to execute."""

    DEPLOY_WORKLOAD = "kubernetes.deploy_workload"
    SCALE_WORKLOAD = "kubernetes.scale_workload"
    ROLLBACK_WORKLOAD = "kubernetes.rollback_workload"
    GET_WORKLOAD_STATUS = "kubernetes.get_workload_status"
    GET_POD_LOGS = "kubernetes.get_pod_logs"
    DEPLOY_CANARY_WORKLOAD = "kubernetes.deploy_canary_workload"
    CONFIGURE_TRAFFIC_ROUTING = "kubernetes.configure_traffic_routing"
    PROMOTE_CANARY_WORKLOAD = "kubernetes.promote_canary_workload"
    ABORT_CANARY_WORKLOAD = "kubernetes.abort_canary_workload"

    # M10.1A — Provider-neutral host service management (no execution in M10.1A)
    HOST_SERVICE_START = "host.service_start"
    HOST_SERVICE_STOP = "host.service_stop"
    HOST_SERVICE_RESTART = "host.service_restart"
    HOST_SERVICE_STATUS = "host.service_status"
    HOST_SERVICE_ROLLBACK = "host.service_rollback"


# ---------------------------------------------------------------------------
# Host service target state — constrained enum prevents injection and enables
# deterministic risk-policy matching in M10.1B.
# ---------------------------------------------------------------------------

_HOST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9\-]{0,127}$")
_SERVICE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_\-]{0,127}$")

_HOST_ACTION_TYPES = frozenset({
    ActionType.HOST_SERVICE_START,
    ActionType.HOST_SERVICE_STOP,
    ActionType.HOST_SERVICE_RESTART,
    ActionType.HOST_SERVICE_STATUS,
    ActionType.HOST_SERVICE_ROLLBACK,
})

CANONICAL_PROTECTED_SERVICES = frozenset({
    "sshd",
    "systemd-journald",
    "dockerd",
    "docker",
    "init",
    "kernel",
    "NetworkManager",
    "systemd-resolved",
    "auditd",
    "containerd",
    "journald",
    "systemd",
})


class ServiceTargetState(StrEnum):
    """
    Explicit target state for a host service operation.

    Constrained enum values prevent injection and enable deterministic
    risk-policy matching in M10.1B.
    """
    ACTIVE = "active"
    INACTIVE = "inactive"


class ActionSchema(BaseModel):
    """
    Base contract for every infrastructure action.

    Only explicitly defined ActionType values may reach
    the Execution Controller.
    """
    schema_version: str = Field(
    default="1.0",
    description="Version of the action contract.",
)
    action_id: str = Field(
        ...,
        description="Unique identifier for this action.",
    )

    action_type: ActionType = Field(
        ...,
        description="Explicit type of infrastructure action.",
    )

    tenant_id: str = Field(
        ...,
        description="Tenant that owns the action.",
    )

    task_id: str = Field(
        ...,
        description="Task that produced this action.",
    )
    idempotency_key: str = Field(
    ...,
    description="Unique key used to prevent duplicate action execution.",
    )

class RollbackAction(ActionSchema):
    """
    Typed Kubernetes rollback action for M1.

    The action references the forward deployment action and the
    persisted pre-execution rollback state. It does not contain
    arbitrary Kubernetes objects or commands.
    """

    action_type: ActionType = Field(
        default=ActionType.ROLLBACK_WORKLOAD,
        description="Rollback action type.",
    )

    cluster: str = Field(
        ...,
        description="Target Kubernetes cluster.",
    )

    namespace: str = Field(
        ...,
        description="Target Kubernetes namespace.",
    )

    workload_name: str = Field(
        ...,
        description="Kubernetes workload being rolled back.",
    )

    source_action_id: str = Field(
        ...,
        description="Forward DeploymentAction associated with this rollback.",
    )

    rollback_state_ref: str = Field(
        ...,
        description="Reference to persisted pre-execution rollback state.",
    )
def action_from_dict(data: dict) -> ActionSchema:
    """Reconstruct a typed action from persisted JSON."""

    action_type = ActionType(data["action_type"])

    if action_type == ActionType.DEPLOY_WORKLOAD:
        return DeploymentAction.model_validate(data)

    if action_type == ActionType.ROLLBACK_WORKLOAD:
        return RollbackAction.model_validate(data)

    if action_type == ActionType.DEPLOY_CANARY_WORKLOAD:
        return DeployCanaryAction.model_validate(data)

    if action_type == ActionType.CONFIGURE_TRAFFIC_ROUTING:
        return ConfigureTrafficRoutingAction.model_validate(data)

    if action_type == ActionType.PROMOTE_CANARY_WORKLOAD:
        return PromoteCanaryAction.model_validate(data)

    if action_type == ActionType.ABORT_CANARY_WORKLOAD:
        return AbortCanaryAction.model_validate(data)

    if action_type == ActionType.HOST_SERVICE_ROLLBACK:
        return HostRollbackAction.model_validate(data)

    if action_type in _HOST_ACTION_TYPES:
        return HostServiceAction.model_validate(data)

    return ActionSchema.model_validate(data)

class SecretRef(BaseModel):
    name: str
    key: str
    

class DeploymentAction(ActionSchema):
    """
    Typed Kubernetes deployment action for M1.

    This represents WHAT the Execution Controller may execute.
    It does not contain shell commands or arbitrary kubectl arguments.
    """

    action_type: ActionType = Field(
        default=ActionType.DEPLOY_WORKLOAD,
        description="Deployment action type.",
    )

    cluster: str = Field(
        ...,
        description="Target Kubernetes cluster.",
    )

    namespace: str = Field(
        ...,
        description="Target Kubernetes namespace.",
    )
    
    strategy: Literal["ROLLING", "RECREATE"] = Field(
        default="ROLLING",
        description="Deployment strategy.",
    )

    max_surge: int = Field(
        default=1,
        ge=0,
        description="Maximum number of additional pods during a rolling update.",
    )

    max_unavailable: int = Field(
        default=0,
        ge=0,
        description="Maximum number of unavailable pods during a rolling update.",
    )
    
    replicas: int = Field(
        default=1,
        ge=1,
        description="Desired number of replicas.",
    )

    workload_name: str = Field(
    ...,
        description="Kubernetes workload name.",
    )

    image_repository: str = Field(
    ...,
        description="Container image repository.",
    )

    image_tag: str = Field(
    ...,
        description="Container image tag.",
    )

    cpu_request: str | None = Field(
    default=None,
    pattern=r"^[0-9]+m?$",
    description="CPU resource request.",
    )

    cpu_limit: str | None = Field(
        default=None,
        pattern=r"^[0-9]+m?$",
        description="CPU resource limit.",
    )

    memory_request: str | None = Field(
        default=None,
        pattern=r"^[0-9]+(Mi|Gi)$",
        description="Memory resource request.",
    )

    memory_limit: str | None = Field(
        default=None,
        pattern=r"^[0-9]+(Mi|Gi)$",
        description="Memory resource limit.",
    )
    env_vars: dict[str, str] | None = Field(
    default=None,
    description="Non-secret environment variables.",
    )

    secret_refs: list[SecretRef] | None = Field(
        default=None,
        description="References to Kubernetes secrets.",
    )

    # Audit
    requested_by: UUID
    rollback_action_id: UUID | None = None

    @field_validator("env_vars")
    @classmethod
    def validate_env_vars(
        cls,
        value: dict[str, str] | None,
    ) -> dict[str, str] | None:
        if value is None:
            return None

        if len(value) > 20:
            raise ValueError("Maximum 20 environment variables are allowed.")

        for key, env_value in value.items():
            if not key.replace("_", "").isalnum():
                raise ValueError(
                    f"Invalid environment variable key: {key}"
                )

            if len(env_value) > 1024:
                raise ValueError(
                    f"Environment variable '{key}' exceeds 1024 characters."
                )

        return value


class DeployCanaryAction(ActionSchema):
    """
    Typed progressive delivery canary deployment action (M7 Phase 2).

    Provisions the shadow canary workload with controlled replicas and configuration.
    """

    action_type: ActionType = Field(
        default=ActionType.DEPLOY_CANARY_WORKLOAD,
        description="Deploy canary workload action type.",
    )
    cluster: str = Field(..., description="Target Kubernetes cluster.")
    namespace: str = Field(..., description="Target Kubernetes namespace.")
    workload_name: str = Field(..., description="Primary workload being canaried.")
    canary_workload_name: str = Field(..., description="Name of the shadow canary deployment.")
    image_repository: str = Field(..., description="Container image repository.")
    image_tag: str = Field(..., description="Container image tag.")
    image_digest: str | None = Field(default=None, description="Cryptographic SHA256 image digest.")
    replicas: int = Field(default=1, ge=1, le=5, description="Initial canary replica count.")
    cpu_request: str | None = Field(default=None, pattern=r"^[0-9]+m?$")
    cpu_limit: str | None = Field(default=None, pattern=r"^[0-9]+m?$")
    memory_request: str | None = Field(default=None, pattern=r"^[0-9]+(Mi|Gi)$")
    memory_limit: str | None = Field(default=None, pattern=r"^[0-9]+(Mi|Gi)$")
    env_vars: dict[str, str] | None = Field(default=None)
    secret_refs: list[SecretRef] | None = Field(default=None)
    requested_by: UUID

    @field_validator("env_vars")
    @classmethod
    def validate_env_vars(
        cls,
        value: dict[str, str] | None,
    ) -> dict[str, str] | None:
        if value is None:
            return None
        if len(value) > 20:
            raise ValueError("Maximum 20 environment variables are allowed.")
        for key, env_value in value.items():
            if not key.replace("_", "").isalnum():
                raise ValueError(f"Invalid environment variable key: {key}")
            if len(env_value) > 1024:
                raise ValueError(f"Environment variable '{key}' exceeds 1024 characters.")
        return value


class ConfigureTrafficRoutingAction(ActionSchema):
    """
    Typed progressive delivery traffic routing action (M7 Phase 2).

    Adjusts traffic distribution weights on verified data plane or ingress controller.
    """

    action_type: ActionType = Field(
        default=ActionType.CONFIGURE_TRAFFIC_ROUTING,
        description="Configure traffic routing action type.",
    )
    cluster: str = Field(..., description="Target Kubernetes cluster.")
    namespace: str = Field(..., description="Target Kubernetes namespace.")
    workload_name: str = Field(..., description="Primary workload.")
    canary_workload_name: str = Field(..., description="Canary workload.")
    target_weight: float = Field(
        ...,
        ge=0.0,
        le=100.0,
        description="Target canary traffic weight percentage (0.0 to 100.0).",
    )
    routing_provider: str = Field(..., description="Name of the verified routing adapter provider.")
    is_approximation: bool = Field(
        default=False,
        description="Whether weight represents a replica capacity approximation.",
    )
    ingress_host: str | None = Field(
        default=None,
        description="Optional Ingress host to match.",
    )
    service_port: int = Field(
        default=80,
        description="Service port for Ingress backend.",
    )
    requested_by: UUID


class PromoteCanaryAction(ActionSchema):
    """
    Typed progressive delivery promotion action (M7 Phase 2).

    Promotes canary to primary: updates primary Deployment to new image and decommissions canary.
    """

    action_type: ActionType = Field(
        default=ActionType.PROMOTE_CANARY_WORKLOAD,
        description="Promote canary workload action type.",
    )
    cluster: str = Field(..., description="Target Kubernetes cluster.")
    namespace: str = Field(..., description="Target Kubernetes namespace.")
    workload_name: str = Field(..., description="Primary workload being updated to new release.")
    canary_workload_name: str = Field(..., description="Canary workload being promoted.")
    target_image_repository: str = Field(..., description="Promoted container image repository.")
    target_image_tag: str = Field(..., description="Promoted container image tag.")
    target_image_digest: str | None = Field(default=None, description="Promoted cryptographic SHA256 digest.")
    prune_canary: bool = Field(default=True, description="Whether to scale to 0 and remove canary deployment after promotion.")
    requested_by: UUID


class AbortCanaryAction(ActionSchema):
    """
    Typed progressive delivery abort action (M7 Phase 2).

    Executes governed abort: resets routing to 100% baseline, scales canary to 0, and restores cluster state.
    """

    action_type: ActionType = Field(
        default=ActionType.ABORT_CANARY_WORKLOAD,
        description="Abort canary workload action type.",
    )
    cluster: str = Field(..., description="Target Kubernetes cluster.")
    namespace: str = Field(..., description="Target Kubernetes namespace.")
    workload_name: str = Field(..., description="Primary workload.")
    canary_workload_name: str = Field(..., description="Canary workload being torn down.")
    reason: str = Field(..., description="Explicit operational rationale for canary abort.")
    reset_routing_to_baseline: bool = Field(
        default=True,
        description="Whether to restore 100% traffic to stable primary immediately.",
    )
    delete_canary_workload: bool = Field(
        default=True,
        description="Whether to scale canary replicas to 0 and remove canary resources.",
    )
    requested_by: UUID


# ---------------------------------------------------------------------------
# M10.1A — Host Service Action contract
# ---------------------------------------------------------------------------

class HostServiceAction(ActionSchema):
    """
    Typed host/server service management action (M10.1A).

    Represents WHAT Jarvis may request to a future HostServiceExecutor.
    This schema deliberately excludes:
    - SSH credentials, host addresses, or connection parameters.
    - Shell command strings or executable paths.
    - Rollback specifications (deferred to M10.1B).
    - Protocol transport parameters (deferred to M10.1C).

    Security note:
        host_id is validated as a non-empty formatted string.  It is NOT
        validated against a host registry in this increment.  Host ownership
        and tenant authorization are deferred to M10.1B.
    """

    action_type: ActionType = Field(
        ...,
        description="Must be one of the four HOST_SERVICE_* action types.",
    )

    host_id: str = Field(
        ...,
        description=(
            "Opaque host identifier (alphanumeric + hyphens, max 128 chars). "
            "Not validated against a host registry in M10.1A."
        ),
    )

    service_name: str = Field(
        ...,
        description=(
            "Target system service name (alphanumeric + hyphens + underscores, "
            "max 128 chars).  e.g. 'nginx', 'my_app', 'payment-worker'."
        ),
    )

    target_state: ServiceTargetState | None = Field(
        default=None,
        description=(
            "Desired target state.  Required for mutating actions "
            "(START/STOP/RESTART); optional for HOST_SERVICE_STATUS reads."
        ),
    )

    timeout_seconds: int = Field(
        default=60,
        ge=1,
        le=300,
        description="Maximum wall-clock seconds to wait for the operation (1–300).",
    )

    @field_validator("action_type")
    @classmethod
    def _validate_host_action_type(cls, v: ActionType) -> ActionType:
        if v not in _HOST_ACTION_TYPES:
            raise ValueError(
                f"action_type '{v}' is not a valid HOST_SERVICE_* action type. "
                f"Allowed values: {sorted(str(t) for t in _HOST_ACTION_TYPES)}"
            )
        return v

    @field_validator("host_id")
    @classmethod
    def _validate_host_id(cls, v: str) -> str:
        if not v:
            raise ValueError("host_id must not be empty.")
        if len(v) > 128:
            raise ValueError("host_id must not exceed 128 characters.")
        if not _HOST_ID_RE.fullmatch(v):
            raise ValueError(
                "host_id must start with an alphanumeric character and contain "
                "only alphanumeric characters and hyphens."
            )
        return v

    @field_validator("service_name")
    @classmethod
    def _validate_service_name(cls, v: str) -> str:
        if not v:
            raise ValueError("service_name must not be empty.")
        if len(v) > 128:
            raise ValueError("service_name must not exceed 128 characters.")
        if not _SERVICE_NAME_RE.fullmatch(v):
            raise ValueError(
                "service_name must start with an alphanumeric character and contain "
                "only alphanumeric characters, hyphens, and underscores."
            )
        return v

    @field_validator("target_state")
    @classmethod
    def _validate_target_state_for_mutating(
        cls,
        v: ServiceTargetState | None,
        info: Any,  # pydantic v2 FieldValidationInfo
    ) -> ServiceTargetState | None:
        # Pydantic v2 passes already-validated field values in info.data
        action_type = (info.data or {}).get("action_type")
        mutating = {
            ActionType.HOST_SERVICE_START,
            ActionType.HOST_SERVICE_STOP,
            ActionType.HOST_SERVICE_RESTART,
        }
        if action_type in mutating and v is None:
            raise ValueError(
                f"target_state is required for mutating action '{action_type}'."
            )
        return v


# ---------------------------------------------------------------------------
# M10.1B — Host Service Rollback Action contract
# ---------------------------------------------------------------------------

class HostRollbackAction(ActionSchema):
    """
    Typed host/server service rollback action (M10.1B).

    Compensates for a prior mutating host service action (START or STOP).
    RESTART is not automatically reversible and is rejected.
    """

    action_type: ActionType = Field(
        default=ActionType.HOST_SERVICE_ROLLBACK,
        description="Host service rollback action type.",
    )

    original_action_id: str = Field(
        ...,
        description="Unique identifier of the forward action being rolled back.",
    )

    original_action_type: ActionType | None = Field(
        default=None,
        description="Optional action type of the forward action being rolled back.",
    )

    host_id: str = Field(
        ...,
        description=(
            "Opaque host identifier (alphanumeric + hyphens, max 128 chars)."
        ),
    )

    service_name: str = Field(
        ...,
        description=(
            "Target system service name (alphanumeric + hyphens + underscores, "
            "max 128 chars)."
        ),
    )

    prior_state: ServiceTargetState = Field(
        ...,
        description="State of the service prior to the forward action.",
    )

    target_state: ServiceTargetState = Field(
        ...,
        description="Desired restored steady state.",
    )

    timeout_seconds: int = Field(
        default=60,
        ge=1,
        le=300,
        description="Maximum wall-clock seconds to wait for rollback (1–300).",
    )

    @field_validator("action_type")
    @classmethod
    def _validate_action_type(cls, v: ActionType) -> ActionType:
        if v != ActionType.HOST_SERVICE_ROLLBACK:
            raise ValueError(
                f"action_type for HostRollbackAction must be '{ActionType.HOST_SERVICE_ROLLBACK}', got '{v}'."
            )
        return v

    @field_validator("host_id")
    @classmethod
    def _validate_host_id(cls, v: str) -> str:
        if not v:
            raise ValueError("host_id must not be empty.")
        if len(v) > 128:
            raise ValueError("host_id must not exceed 128 characters.")
        if not _HOST_ID_RE.fullmatch(v):
            raise ValueError(
                "host_id must start with an alphanumeric character and contain "
                "only alphanumeric characters and hyphens."
            )
        return v

    @field_validator("service_name")
    @classmethod
    def _validate_service_name(cls, v: str) -> str:
        if not v:
            raise ValueError("service_name must not be empty.")
        if len(v) > 128:
            raise ValueError("service_name must not exceed 128 characters.")
        if not _SERVICE_NAME_RE.fullmatch(v):
            raise ValueError(
                "service_name must start with an alphanumeric character and contain "
                "only alphanumeric characters, hyphens, and underscores."
            )
        return v

    @field_validator("original_action_type")
    @classmethod
    def _validate_original_action_type(cls, v: ActionType | None) -> ActionType | None:
        if v is not None:
            if v == ActionType.HOST_SERVICE_RESTART:
                raise ValueError(
                    "HOST_SERVICE_RESTART is not automatically reversible."
                )
            if v == ActionType.HOST_SERVICE_STATUS:
                raise ValueError(
                    "HOST_SERVICE_STATUS is read-only and does not support rollback."
                )
            if v not in {ActionType.HOST_SERVICE_START, ActionType.HOST_SERVICE_STOP}:
                raise ValueError(
                    f"Invalid original_action_type '{v}' for HostRollbackAction."
                )
        return v

    @field_validator("target_state")
    @classmethod
    def _validate_states(
        cls,
        v: ServiceTargetState,
        info: Any,
    ) -> ServiceTargetState:
        prior_state = (info.data or {}).get("prior_state")
        if prior_state is not None and prior_state == v:
            raise ValueError("prior_state and target_state must differ.")

        orig_type = (info.data or {}).get("original_action_type")
        if orig_type == ActionType.HOST_SERVICE_START and v != ServiceTargetState.INACTIVE:
            raise ValueError(
                "Contradictory action type and target state: rolling back a START action requires target_state 'inactive'."
            )
        if orig_type == ActionType.HOST_SERVICE_STOP and v != ServiceTargetState.ACTIVE:
            raise ValueError(
                "Contradictory action type and target state: rolling back a STOP action requires target_state 'active'."
            )

        return v