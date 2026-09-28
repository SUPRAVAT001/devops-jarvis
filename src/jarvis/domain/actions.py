from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, Field, field_validator
from uuid import UUID


class ActionType(StrEnum):
    """Actions that Jarvis is explicitly allowed to execute."""

    DEPLOY_WORKLOAD = "kubernetes.deploy_workload"
    SCALE_WORKLOAD = "kubernetes.scale_workload"
    ROLLBACK_WORKLOAD = "kubernetes.rollback_workload"
    GET_WORKLOAD_STATUS = "kubernetes.get_workload_status"
    GET_POD_LOGS = "kubernetes.get_pod_logs"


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
    """Reconstruct a typed M1 action from persisted JSON."""

    action_type = ActionType(data["action_type"])

    if action_type == ActionType.DEPLOY_WORKLOAD:
        return DeploymentAction.model_validate(data)

    if action_type == ActionType.ROLLBACK_WORKLOAD:
        return RollbackAction.model_validate(data)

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