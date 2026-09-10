from enum import StrEnum

from pydantic import BaseModel, Field


class PolicyDecisionType(StrEnum):
    """Decisions produced by the deterministic policy engine."""

    ALLOW = "allow"
    REQUIRE_APPROVAL = "require_approval"
    DENY = "deny"


class PolicyDecision(BaseModel):
    """
    Deterministic authorization decision produced from policy evaluation.

    A policy decision does not execute an action.
    The Execution Controller remains responsible for enforcement.
    """

    decision: PolicyDecisionType = Field(
        ...,
        description="Policy decision for the requested operation.",
    )

    reasons: list[str] = Field(
        ...,
        min_length=1,
        description="Reasons supporting the policy decision.",
    )

    policy: str = Field(
        ...,
        description="Policy rule that produced the decision.",
    )
