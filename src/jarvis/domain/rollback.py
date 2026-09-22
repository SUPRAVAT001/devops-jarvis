from typing import Any

from pydantic import BaseModel, Field


class RollbackState(BaseModel):
    """
    Typed representation of infrastructure state captured
    immediately before a forward deployment mutation.
    """

    state_ref: str = Field(
        ...,
        min_length=1,
        description="Stable reference used by RollbackAction.",
    )

    workload_existed: bool = Field(
        ...,
        description="Whether the workload existed before execution.",
    )

    deployment: dict[str, Any] | None = Field(
        default=None,
        description="JSON-compatible pre-execution Deployment snapshot.",
    )
