from jarvis.domain.policy import PolicyDecisionType
from jarvis.domain.risk import RiskAssessment, RiskLevel
from jarvis.policy.engine import PolicyEngine


def make_risk(level: RiskLevel) -> RiskAssessment:
    return RiskAssessment(
        level=level,
        reasons=[f"Test assessment for {level.value} risk."],
        requires_approval=level in {
            RiskLevel.HIGH,
            RiskLevel.CRITICAL,

        },
        block=level == RiskLevel.CRITICAL,
        autonomous_execution_allowed=level in {
            RiskLevel.LOW,
            RiskLevel.MEDIUM,

        },
    )


def test_low_risk_is_allowed():
    decision = PolicyEngine().evaluate(
        make_risk(RiskLevel.LOW)
    )

    assert decision.decision == PolicyDecisionType.ALLOW
    assert decision.policy == "low-risk-autonomous-execution"


def test_medium_risk_is_allowed():
    decision = PolicyEngine().evaluate(
        make_risk(RiskLevel.MEDIUM)
    )

    assert decision.decision == PolicyDecisionType.ALLOW
    assert decision.policy == "medium-risk-autonomous-execution"


def test_high_risk_requires_approval():
    decision = PolicyEngine().evaluate(
        make_risk(RiskLevel.HIGH)
    )

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert decision.policy == "high-risk-requires-approval"


def test_critical_risk_requires_approval():
    decision = PolicyEngine().evaluate(
        make_risk(RiskLevel.CRITICAL)
    )

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert decision.policy == "critical-risk-requires-approval"


def test_strict_change_management_requires_approval(monkeypatch):
    monkeypatch.setenv("JARVIS_STRICT_CHANGE_MANAGEMENT", "true")
    decision = PolicyEngine().evaluate(
        make_risk(RiskLevel.LOW)
    )

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert decision.policy == "strict-change-management"

