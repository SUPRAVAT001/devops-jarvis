from dataclasses import dataclass

from jarvis.approval.service import ApprovalService
from jarvis.domain.approval import ApprovalRequest
from jarvis.domain.actions import DeploymentAction
from jarvis.domain.execution import ExecutionRequest, ExecutionResult
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.risk import RiskAssessment
from jarvis.execution.controller import ExecutionController
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
@dataclass
class OrchestrationResult:
    intent: IntentSchema
    actions: list[DeploymentAction]
    intent_risk: RiskAssessment
    plan_risk: RiskAssessment
    policy: PolicyDecision
    approval: ApprovalRequest | None
    execution: ExecutionResult | None


class M1OrchestrationService:
    """
    Coordinates the deterministic M1 deployment pipeline.

    This service does not contain infrastructure execution logic.
    All infrastructure execution must pass through ExecutionController.
    """

    def __init__(
        self,
        *,
        planner: DeterministicPlanner,
        risk_engine: RiskEngine,
        policy_engine: PolicyEngine,
        approval_service: ApprovalService,
        execution_controller: ExecutionController,
    ) -> None:
        self._planner = planner
        self._risk_engine = risk_engine
        self._policy_engine = policy_engine
        self._approval_service = approval_service
        self._execution_controller = execution_controller

    def process(
        self,
        intent: IntentSchema,
    ) -> OrchestrationResult:
        intent_risk = self._risk_engine.assess_intent(intent)

        actions = self._planner.create_plan(intent)

        plan_risk = self._risk_engine.assess_plan(actions)

        policy = self._policy_engine.evaluate(plan_risk)

        approval = None
        execution = None

        if policy.decision == PolicyDecisionType.REQUIRE_APPROVAL:
            approval = self._approval_service.create_request(
                task_id=intent.request_id,
                action_id=actions[0].action_id,
                tenant_id=intent.tenant_id,
                requester_id=intent.user_id,
                reason="; ".join(plan_risk.reasons),
            )

        elif policy.decision == PolicyDecisionType.ALLOW:
            execution_request = ExecutionRequest(
                task_id=intent.request_id,
                tenant_id=intent.tenant_id,
                action=actions[0],
                policy_decision=policy,
            )

            execution = self._execution_controller.execute(
                execution_request
            )

        return OrchestrationResult(
            intent=intent,
            actions=actions,
            intent_risk=intent_risk,
            plan_risk=plan_risk,
            policy=policy,
            approval=approval,
            execution=execution,
        )
