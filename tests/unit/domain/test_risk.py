import pytest
from pydantic import ValidationError

from jarvis.domain.risk import RiskAssessment, RiskLevel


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
