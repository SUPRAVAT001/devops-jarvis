from pydantic import BaseModel, Field

from jarvis.domain.actions import DeploymentAction, RollbackAction


class ExecutionStep(BaseModel):
    """Forward execution action and its associated rollback action."""

    task_id: str = Field(..., min_length=1)
    tenant_id: str = Field(..., min_length=1)
    action: DeploymentAction
    rollback_action: RollbackAction
