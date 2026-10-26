from typing import Any
from pydantic import BaseModel, ConfigDict, Field


class ExecutionStep(BaseModel):
    """Forward execution action and its associated rollback action."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    task_id: str = Field(..., min_length=1)
    tenant_id: str = Field(..., min_length=1)
    action: Any
    rollback_action: Any | None = None
