from dataclasses import dataclass
from jarvis.approval.service import ApprovalService
from jarvis.domain import actions, intent
from jarvis.domain.approval import ApprovalRequest
from jarvis.domain.execution import (
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
)
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.simulation import SimulationResult
from jarvis.domain.task import TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.simulation import SimulationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.state_machine import TaskStateMachine
from jarvis.domain.risk import RiskAssessment, RiskLevel
from jarvis.domain.execution_step import ExecutionStep


@dataclass
class OrchestrationResult:
        intent: IntentSchema
        actions: list
        intent_risk: RiskAssessment
        plan_risk: RiskAssessment | None
        policy: PolicyDecision | None
        approval: ApprovalRequest | None
        execution: ExecutionResult | None
        execution_step: ExecutionStep | None = None
        simulation: SimulationResult | None = None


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
        task_state_machine: TaskStateMachine,
        simulation_service: SimulationService,
    ) -> None:
        self._planner = planner
        self._risk_engine = risk_engine
        self._policy_engine = policy_engine
        self._approval_service = approval_service
        self._execution_controller = execution_controller
        self._task_state_machine = task_state_machine
        self._simulation_service = simulation_service

    @property
    def task_state_machine(self) -> TaskStateMachine:
        return self._task_state_machine


    def process(
        self,
        intent: IntentSchema,
    ) -> OrchestrationResult:
        task = self._task_state_machine.create_task(
            task_id=intent.request_id,
            tenant_id=intent.tenant_id,
            user_id=intent.user_id,
        )


        self._task_state_machine.transition(
            intent.request_id,
            TaskState.PARSING_INTENT,
            tenant_id=intent.tenant_id,
        )

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.INTENT_PARSED,
            tenant_id=intent.tenant_id,
        )

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.ASSESSING_REQUEST_RISK,
            tenant_id=intent.tenant_id,
        )

        intent_risk = self._risk_engine.assess_intent(intent)

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.REQUEST_RISK_ASSESSED,
            tenant_id=intent.tenant_id,
        )

        if intent_risk.block:
            self._task_state_machine.transition(
                intent.request_id,
                TaskState.REJECTED,
                tenant_id=intent.tenant_id,
            )

            return OrchestrationResult(
                intent=intent,
                actions=[],
                intent_risk=intent_risk,
                plan_risk=None,
                policy=None,
                approval=None,
                execution=None,
                simulation=None,
            )

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.PLANNING,
            tenant_id=intent.tenant_id,
        )

        actions = self._planner.create_plan(intent)

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.PLAN_READY,
            tenant_id=intent.tenant_id,
        )

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.ASSESSING_PLAN_RISK,
            tenant_id=intent.tenant_id,
        )

        plan_risk = self._risk_engine.assess_plan(
            intent,
            actions,
        )

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.PLAN_RISK_ASSESSED,
            tenant_id=intent.tenant_id,
        )
        if not plan_risk.plan_matches_intent:
            self._task_state_machine.transition(
                intent.request_id,
                TaskState.REJECTED,
                tenant_id=intent.tenant_id,
            )

            return OrchestrationResult(
                intent=intent,
                actions=actions,
                intent_risk=intent_risk,
                plan_risk=plan_risk,
                policy=None,
                approval=None,
                execution=None,
                simulation=None,
            )

        if plan_risk.overall_risk_level == RiskLevel.CRITICAL:
            self._task_state_machine.transition(
                intent.request_id,
                TaskState.REJECTED,
                tenant_id=intent.tenant_id,
            )

            return OrchestrationResult(
                intent=intent,
                actions=actions,
                intent_risk=intent_risk,
                plan_risk=plan_risk,
                policy=None,
                approval=None,
                execution=None,
                simulation=None,
            )

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.CHECKING_POLICY,
            tenant_id=intent.tenant_id,
        )

        policy_risk = RiskAssessment(
            level=plan_risk.overall_risk_level,
            reasons=[
                reason
                for step in plan_risk.per_step_risk
                for reason in step.reasons
            ],
            requires_approval=plan_risk.requires_approval,
            block=False,
            autonomous_execution_allowed=(
                plan_risk.overall_risk_level
                in {RiskLevel.LOW, RiskLevel.MEDIUM}
                and not plan_risk.requires_approval
            ),
        )

        policy = self._policy_engine.evaluate(policy_risk)

        if (
            policy.decision == PolicyDecisionType.REQUIRE_APPROVAL
            or intent_risk.requires_approval
            or plan_risk.requires_approval
        ):
            self._task_state_machine.transition(
                intent.request_id,
                TaskState.AWAITING_APPROVAL,
                tenant_id=intent.tenant_id,
            )

            approval = self._approval_service.create_request(
                task_id=intent.request_id,
                action_id=actions[0].action_id,
                tenant_id=intent.tenant_id,
                requester_id=intent.user_id,
                reason=(
                    plan_risk.approval_reason
                    or "; ".join(
                        reason
                        for step in plan_risk.per_step_risk
                        for reason in step.reasons
                    )
                ),
            )

            return OrchestrationResult(
                intent=intent,
                actions=actions,
                intent_risk=intent_risk,
                plan_risk=plan_risk,
                policy=policy,
                approval=approval,
                execution=None,
                simulation=None,
            )

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.POLICY_PASSED,
            tenant_id=intent.tenant_id,
        )

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.SIMULATING,
            tenant_id=intent.tenant_id,
        )

        simulation = self._simulation_service.simulate(actions[0])

        if not simulation.passed:
            self._task_state_machine.transition(
                intent.request_id,
                TaskState.SIMULATION_FAILED,
                tenant_id=intent.tenant_id,
            )

            return OrchestrationResult(
                intent=intent,
                actions=actions,
                intent_risk=intent_risk,
                plan_risk=plan_risk,
                policy=policy,
                approval=None,
                execution=None,
                simulation=simulation,
            )

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.SIMULATION_PASSED,
            tenant_id=intent.tenant_id,
        )
        self._task_state_machine.transition(
            intent.request_id,
            TaskState.EXECUTING,
            tenant_id=intent.tenant_id,
        )

        execution_step = ExecutionStep(
            task_id=intent.request_id,
            tenant_id=intent.tenant_id,
            action=actions[0],
            rollback_action=plan_risk.rollback_plan[0],
        )

        execution_request = ExecutionRequest(
            task_id=intent.request_id,
            tenant_id=intent.tenant_id,
            action=actions[0],
            policy_decision=policy,
        )

        execution = self._execution_controller.execute(
            execution_request
        )

        if execution.status == ExecutionStatus.SUCCEEDED:
            self._task_state_machine.transition(
                intent.request_id,
                TaskState.VERIFYING,
                tenant_id=intent.tenant_id,
            )

            self._task_state_machine.transition(
                intent.request_id,
                TaskState.SUCCESS,
                tenant_id=intent.tenant_id,
            )

        else:
            if execution.timed_out:
                self._task_state_machine.transition(
                    intent.request_id,
                    TaskState.EXECUTION_TIMED_OUT,
                    tenant_id=intent.tenant_id,
                )
            else:
                self._task_state_machine.transition(
                    intent.request_id,
                    TaskState.VERIFYING,
                    tenant_id=intent.tenant_id,
                )

            self._task_state_machine.transition(
                intent.request_id,
                TaskState.ROLLING_BACK,
                tenant_id=intent.tenant_id,
            )

            rollback_request = ExecutionRequest(
                task_id=intent.request_id,
                tenant_id=intent.tenant_id,
                action=execution_step.rollback_action,
                policy_decision=policy,
            )

            rollback_execution = self._execution_controller.execute(
                rollback_request
            )

            if rollback_execution.status == ExecutionStatus.SUCCEEDED:
                self._task_state_machine.transition(
                    intent.request_id,
                    TaskState.ROLLED_BACK,
                    tenant_id=intent.tenant_id,
                )
            elif rollback_execution.timed_out:
                self._task_state_machine.transition(
                    intent.request_id,
                    TaskState.ROLLBACK_TIMED_OUT,
                    tenant_id=intent.tenant_id,
                )
            else:
                self._task_state_machine.transition(
                    intent.request_id,
                    TaskState.ROLLBACK_FAILED,
                    tenant_id=intent.tenant_id,
                )

            execution = rollback_execution
        return OrchestrationResult(
            intent=intent,
            actions=actions,
            intent_risk=intent_risk,
            plan_risk=plan_risk,
            policy=policy,
            approval=None,
            execution=execution,
            execution_step=execution_step,
            simulation=simulation,
        )
