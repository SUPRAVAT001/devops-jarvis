from jarvis.domain.actions import DeploymentAction
from jarvis.domain.intent import IntentSchema
from jarvis.domain.risk import RiskAssessment, RiskLevel


class RiskEngine:
    """
    Deterministic risk assessment engine for M1.

    The engine evaluates both:
    1. User intent before planning.
    2. The resulting action plan after planning.

    It does not execute actions and does not grant authorization.
    """

    def assess_intent(self, intent: IntentSchema) -> RiskAssessment:
        """
        Stage 1: assess risk from the user's requested intent.
        """

        if intent.environment == "production":
            return RiskAssessment(
                level=RiskLevel.HIGH,
                reasons=[
                    "Production is a high-impact environment."
                ],
                requires_approval=True,
                block=False,
                autonomous_execution_allowed=False,
            )

        if intent.environment == "staging":
            return RiskAssessment(
                level=RiskLevel.MEDIUM,
                reasons=[
                    "Staging deployment can affect shared workloads."
                ],
                requires_approval=False,
                block=False,
                autonomous_execution_allowed=True,
            )

        return RiskAssessment(
            level=RiskLevel.LOW,
            reasons=[
                "Development deployment has limited operational impact."
            ],
            requires_approval=False,
            block=False,
            autonomous_execution_allowed=True,
        )

    def assess_plan(
        self,
        actions: list[DeploymentAction],
    ) -> RiskAssessment:
        """
        Stage 2: assess risk from the complete planned actions.
        """

        if not actions:
            raise ValueError("Cannot assess an empty action plan.")

        reasons: list[str] = []
        highest_risk = RiskLevel.LOW

        for action in actions:
            if action.namespace == "production":
                highest_risk = RiskLevel.CRITICAL
                reasons.append(
                    "Plan targets the production namespace."
                )

            elif action.replicas >= 10 and highest_risk == RiskLevel.LOW:
                highest_risk = RiskLevel.MEDIUM
                reasons.append(
                    "Plan requests ten or more replicas."
                )

            elif highest_risk == RiskLevel.LOW:
                reasons.append(
                    f"Plan targets namespace '{action.namespace}'."
                )

        requires_approval = highest_risk in {
            RiskLevel.HIGH,
            RiskLevel.CRITICAL,
        }

        autonomous_execution_allowed = highest_risk in {
            RiskLevel.LOW,
            RiskLevel.MEDIUM,
        }

        return RiskAssessment(
            level=highest_risk,
            reasons=reasons,
            requires_approval=requires_approval,
            block=highest_risk == RiskLevel.CRITICAL,
            autonomous_execution_allowed=autonomous_execution_allowed,
        )
