import pytest
from pydantic import ValidationError

from jarvis.domain.policy import PolicyDecision, PolicyDecisionType


def test_allow_policy_decision_can_be_created():
    decision = PolicyDecision(
        decision=PolicyDecisionType.ALLOW,
        reasons=["Low-risk development deployment is permitted."],
        policy="development-autonomous-deployment",
    )

    assert decision.decision == PolicyDecisionType.ALLOW
    assert decision.policy == "development-autonomous-deployment"


def test_approval_policy_decision_can_be_created():
    decision = PolicyDecision(
        decision=PolicyDecisionType.REQUIRE_APPROVAL,
        reasons=["Production deployment requires human approval."],
        policy="production-requires-approval",
    )

    assert decision.decision == PolicyDecisionType.REQUIRE_APPROVAL
    assert decision.reasons


def test_deny_policy_decision_can_be_created():
    decision = PolicyDecision(
        decision=PolicyDecisionType.DENY,
        reasons=["Operation is prohibited by policy."],
        policy="operation-prohibited",
    )

    assert decision.decision == PolicyDecisionType.DENY


def test_policy_decision_requires_a_reason():
    with pytest.raises(ValidationError):
        PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            reasons=[],
            policy="test-policy",
        )


def test_policy_decision_rejects_unknown_decision():
    with pytest.raises(ValidationError):
        PolicyDecision(
            decision="execute_anything",
            reasons=["Invalid decision."],
            policy="test-policy",
        )
