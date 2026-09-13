from enum import StrEnum

from pydantic import BaseModel, Field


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
    description="Unique key preventing duplicate execution of this action.",
    )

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