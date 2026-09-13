from pydantic import BaseModel, Field


class SimulationResult(BaseModel):
    """Result of a deterministic infrastructure dry-run."""

    action_id: str = Field(
        ...,
        description="Action that was simulated.",
    )

    passed: bool = Field(
        ...,
        description="Whether the action passed simulation.",
    )

    message: str = Field(
        ...,
        description="Human-readable simulation result.",
    )
