from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.risk import RiskAssessment, RiskLevel


class PolicyEngine:
    """
    Deterministic policy evaluation engine for M1.

    The engine converts an already-computed risk assessment into
    a policy decision.

    It does not execute actions and does not bypass the
    Execution Controller.
    """

    def evaluate(self, risk: RiskAssessment) -> PolicyDecision:
        """
        Evaluate an operational risk assessment against M1 policy.
        """

        if risk.level == RiskLevel.LOW:
            return PolicyDecision(
                decision=PolicyDecisionType.ALLOW,
                reasons=[
                    "Low-risk operations are permitted autonomously."
                ],
                policy="low-risk-autonomous-execution",
            )

        if risk.level == RiskLevel.MEDIUM:
            return PolicyDecision(
                decision=PolicyDecisionType.ALLOW,
                reasons=[
                    "Medium-risk operations are permitted under M1 policy."
                ],
                policy="medium-risk-autonomous-execution",
            )

        if risk.level == RiskLevel.HIGH:
            return PolicyDecision(
                decision=PolicyDecisionType.REQUIRE_APPROVAL,
                reasons=[
                    "High-risk operations require human approval."
                ],
                policy="high-risk-requires-approval",
            )

        return PolicyDecision(
            decision=PolicyDecisionType.REQUIRE_APPROVAL,
            reasons=[
                "Critical-risk operations require human approval."
            ],
            policy="critical-risk-requires-approval",
        )
