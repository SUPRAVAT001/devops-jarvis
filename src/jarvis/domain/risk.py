from enum import StrEnum

from pydantic import BaseModel, Field
from jarvis.domain.actions import ActionSchema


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

    rollback_feasible: bool = Field(
        default=False,
        description="Whether rollback is theoretically and empirically feasible.",
    )
class StepRisk(BaseModel):
    action_id: str
    risk_level: RiskLevel
    reasons: list[str] = Field(min_length=1)


class PlanRiskAssessment(BaseModel):
    overall_risk_level: RiskLevel
    per_step_risk: list[StepRisk]
    requires_approval: bool
    approval_reason: str | None
    plan_matches_intent: bool
    rollback_feasible: bool
    rollback_plan: list[ActionSchema] | None
    aggregate_blast_radius: str