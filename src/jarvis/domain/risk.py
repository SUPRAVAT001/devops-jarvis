from enum import StrEnum

from pydantic import BaseModel, Field


class RiskLevel(StrEnum):
    """Operational risk levels used by Jarvis."""

    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class RiskAssessment(BaseModel):
    """
    Deterministic assessment of the operational risk of a request or plan.

    Risk is an authorization input, not an authorization decision by itself.
    The Execution Controller and policy layer remain responsible for enforcing
    whether an action may actually execute.
    """

    level: RiskLevel = Field(
        ...,
        description="Overall operational risk level.",
    )

    reasons: list[str] = Field(
        ...,
        min_length=1,
        description="Deterministic reasons supporting the risk assessment.",
    )

    requires_approval: bool = Field(
        ...,
        description="Whether human approval is required before execution.",
    )

    block: bool = Field(
    ...,
    description="Whether the operation must be blocked immediately.",
    )

    autonomous_execution_allowed: bool = Field(
        ...,
        description="Whether policy may permit autonomous execution at this risk level.",
    )
