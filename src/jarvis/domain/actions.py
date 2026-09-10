from enum import StrEnum

from pydantic import BaseModel, Field


class ActionType(StrEnum):
    """Actions that Jarvis is explicitly allowed to execute."""

    DEPLOYMENT = "deployment"


class ActionSchema(BaseModel):
    """
    Base contract for every infrastructure action.

    Only explicitly defined ActionType values may reach
    the Execution Controller.
    """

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


class DeploymentAction(ActionSchema):
    """
    Typed Kubernetes deployment action for M1.

    This represents WHAT the Execution Controller may execute.
    It does not contain shell commands or arbitrary kubectl arguments.
    """

    action_type: ActionType = Field(
        default=ActionType.DEPLOYMENT,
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

    service: str = Field(
        ...,
        description="Application/service to deploy.",
    )

    image: str = Field(
        ...,
        description="Container image to deploy.",
    )

    replicas: int = Field(
        default=1,
        ge=1,
        description="Desired number of replicas.",
    )