from jarvis.domain.actions import DeploymentAction,RollbackAction
from jarvis.domain.intent import IntentSchema
from jarvis.domain.risk import (
    PlanRiskAssessment,
    RiskAssessment,
    RiskLevel,
    StepRisk,
)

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
    @staticmethod
    def _plan_matches_intent(
        intent: IntentSchema,
        actions: list[DeploymentAction],
    ) -> bool:
        if len(actions) != 1:
            return False

        action = actions[0]

        return (
            intent.action == "deploy"
            and intent.environment == action.namespace
            and intent.service == action.workload_name
            and intent.version == action.image_tag
            and (intent.replicas or 1) == action.replicas
        )
    def assess_plan(
        self,
        intent: IntentSchema,
        actions: list[DeploymentAction],
    ) -> PlanRiskAssessment:
        """
        Stage 2: assess risk from the complete planned actions.
        """

        if not actions:
            raise ValueError("Cannot assess an empty action plan.")

        reasons: list[str] = []
        per_step_risk: list[StepRisk] = []
        highest_risk = RiskLevel.LOW

        for action in actions:
            if action.namespace == "production":
                step_risk = RiskLevel.CRITICAL
                step_reasons = [
                    "Plan targets the production namespace."
                ]

            elif action.replicas >= 10:
                step_risk = RiskLevel.MEDIUM
                step_reasons = [
                    "Plan requests ten or more replicas."
                ]

            else:
                step_risk = RiskLevel.LOW
                step_reasons = [
                    f"Plan targets namespace '{action.namespace}'."
                ]

            per_step_risk.append(
                StepRisk(
                    action_id=action.action_id,
                    risk_level=step_risk,
                    reasons=step_reasons,
                )
            )

            reasons.extend(step_reasons)

            if step_risk == RiskLevel.CRITICAL:
                highest_risk = RiskLevel.CRITICAL
            elif (
                step_risk == RiskLevel.MEDIUM
                and highest_risk == RiskLevel.LOW
            ):
                highest_risk = RiskLevel.MEDIUM

        requires_approval = highest_risk in {
            RiskLevel.HIGH,
            RiskLevel.CRITICAL,
        }

        rollback_plan = [
            RollbackAction(
                action_id=f"{action.action_id}-rollback",
                action_type="kubernetes.rollback_workload",
                tenant_id=action.tenant_id,
                task_id=action.task_id,
                schema_version="1.0",
                idempotency_key=f"{action.task_id}:{action.action_id}:rollback",
                cluster=action.cluster,
                namespace=action.namespace,
                workload_name=action.workload_name,
                source_action_id=action.action_id,
                rollback_state_ref=(
                    f"{action.task_id}:{action.action_id}:rollback-state"
                ),
            )
            for action in actions
        ]

        return PlanRiskAssessment(
            overall_risk_level=highest_risk,
            per_step_risk=per_step_risk,
            requires_approval=requires_approval,
            approval_reason=(
                "Plan contains a high-impact action."
                if requires_approval
                else None
            ),
            plan_matches_intent=self._plan_matches_intent(intent, actions),
            rollback_feasible=True,
            rollback_plan=rollback_plan,
            aggregate_blast_radius=(
                "production"
                if highest_risk == RiskLevel.CRITICAL
                else "multiple_workloads"
                if len(actions) > 1
                else "single_workload"
            ),
        )