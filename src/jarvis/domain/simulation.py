from __future__ import annotations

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

    affected_dependencies: list[str] = Field(
        default_factory=list,
        description="Upstream dependency names potentially affected by the action.",
    )

    affected_downstream: list[str] = Field(
        default_factory=list,
        description="Downstream dependent names potentially affected.",
    )

    blast_radius_classification: str | None = Field(
        default=None,
        description="Advisory blast-radius classification from dependency context.",
    )

    current_health_conditions: list[str] = Field(
        default_factory=list,
        description="Pre-existing health conditions or alerts for dependencies.",
    )

    required_verifications: list[str] = Field(
        default_factory=list,
        description="Verification checks that must be performed post-execution.",
    )

    precondition_warnings: list[str] = Field(
        default_factory=list,
        description="Advisory warnings or precondition notices.",
    )
