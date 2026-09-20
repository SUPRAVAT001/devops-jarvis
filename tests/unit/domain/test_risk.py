import pytest
from pydantic import ValidationError

from jarvis.domain.risk import (
    PlanRiskAssessment,
    RiskAssessment,
    RiskLevel,
    StepRisk,
)

def test_risk_assessment_can_be_created():
    assessment = RiskAssessment(
        level=RiskLevel.LOW,
        reasons=["Development deployment with one replica."],
        requires_approval=False,
        block=False,
        autonomous_execution_allowed=True,
    )

    assert assessment.level == RiskLevel.LOW
    assert assessment.requires_approval is False
    assert assessment.block is False
    assert assessment.autonomous_execution_allowed is True


def test_risk_assessment_requires_at_least_one_reason():
    with pytest.raises(ValidationError):
        RiskAssessment(
            level=RiskLevel.HIGH,
            reasons=[],
            requires_approval=True,
            block=False,
            autonomous_execution_allowed=False,
        )


def test_risk_level_rejects_unknown_value():
    with pytest.raises(ValidationError):
        RiskAssessment(
            level="unknown",
            reasons=["Invalid risk level."],
            requires_approval=False,
            block=False,
            autonomous_execution_allowed=False,
        )
def test_plan_risk_assessment_can_be_created():
    assessment = PlanRiskAssessment(
        overall_risk_level=RiskLevel.LOW,
        per_step_risk=[
            StepRisk(
                action_id="action-001",
                risk_level=RiskLevel.LOW,
                reasons=["Single development workload."],
            )
        ],   
         requires_approval=False,
        approval_reason=None,
        plan_matches_intent=True,
        rollback_feasible=True,
        rollback_plan=None,
        aggregate_blast_radius="single_workload",
    )

    assert assessment.overall_risk_level == RiskLevel.LOW
    assert assessment.requires_approval is False
    assert assessment.plan_matches_intent is True
    assert assessment.rollback_feasible is True
    assert len(assessment.per_step_risk) == 1
    assert assessment.per_step_risk[0].action_id == "action-001"
    assert assessment.per_step_risk[0].risk_level == RiskLevel.LOW