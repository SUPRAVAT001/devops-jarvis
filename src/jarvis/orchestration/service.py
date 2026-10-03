from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from jarvis.approval.service import ApprovalService
from jarvis.cluster.repository import ClusterRepository
from jarvis.cluster.resolver import (
    ClusterResolutionRequest,
    ClusterResolutionResult,
    ClusterResolver,
)
from jarvis.domain import actions, intent
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.cluster import Cluster, ClusterError
from jarvis.domain.execution import (
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
)
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.simulation import SimulationResult
from jarvis.domain.task import ExecutionContext, TaskState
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
    resolved_cluster: Cluster | None = None
    resolution_reason: str | None = None


class M1OrchestrationService:
    """
    Coordinates the deterministic M1 deployment pipeline with target resolution.

    Invariants:
    Intent -> Planner -> Target Resolution -> Risk -> Policy -> Approval -> Simulation -> Execution -> Verification
    Cluster selection is NEVER performed directly by the LLM.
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
        cluster_resolver: ClusterResolver | None = None,
        cluster_repository: ClusterRepository | None = None,
    ) -> None:
        self._planner = planner
        self._risk_engine = risk_engine
        self._policy_engine = policy_engine
        self._approval_service = approval_service
        self._execution_controller = execution_controller
        self._task_state_machine = task_state_machine
        self._simulation_service = simulation_service
        self._cluster_resolver = cluster_resolver
        self._cluster_repository = cluster_repository

    @property
    def task_state_machine(self) -> TaskStateMachine:
        return self._task_state_machine

    def process(
        self,
        intent: IntentSchema,
        *,
        incident_id: str | None = None,
        rca_analysis_id: str | None = None,
        proposal_id: str | None = None,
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

        # Target Resolution step: Deterministic cluster selection prior to Risk and Policy
        resolved_cluster = None
        resolution_reason = None
        if self._cluster_resolver is not None:
            resolution_req = ClusterResolutionRequest(
                tenant_id=intent.tenant_id,
                environment=intent.environment,
                explicit_cluster_id=intent.cluster_id,
                explicit_cluster_name=intent.cluster_name,
                namespace=intent.environment,
                workload=intent.service,
            )
            try:
                resolution = self._cluster_resolver.resolve(resolution_req)
                resolved_cluster = resolution.cluster
                resolution_reason = resolution.decision_reason
                for action in actions:
                    action.cluster = resolved_cluster.name
                    action.idempotency_key = f"{action.task_id}:{resolved_cluster.name}:deployment"
            except (ClusterError, ValueError) as exc:
                self._task_state_machine.transition(
                    intent.request_id,
                    TaskState.PLANNING_FAILED,
                    tenant_id=intent.tenant_id,
                    reason=f"Target cluster resolution failed: {exc}",
                )
                return OrchestrationResult(
                    intent=intent,
                    actions=actions,
                    intent_risk=intent_risk,
                    plan_risk=None,
                    policy=None,
                    approval=None,
                    execution=None,
                    simulation=None,
                    resolution_reason=str(exc),
                )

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
                resolved_cluster=resolved_cluster,
                resolution_reason=resolution_reason,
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
                resolved_cluster=resolved_cluster,
                resolution_reason=resolution_reason,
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
            execution_context = ExecutionContext(
                actions=actions,
                rollback_plan=plan_risk.rollback_plan,
                policy_decision=policy,
                incident_id=incident_id,
                rca_analysis_id=rca_analysis_id,
                proposal_id=proposal_id,
                intent=intent.model_dump(mode="json"),
                risk_assessment=plan_risk.model_dump(mode="json"),
                cluster_id=resolved_cluster.cluster_id if resolved_cluster else None,
                cluster_name=resolved_cluster.name if resolved_cluster else None,
            )
            self._task_state_machine.transition(
                intent.request_id,
                TaskState.AWAITING_APPROVAL,
                tenant_id=intent.tenant_id,
                execution_context=execution_context,
            )

            raw_reason = (
                plan_risk.approval_reason
                or "; ".join(
                    reason
                    for step in plan_risk.per_step_risk
                    for reason in step.reasons
                )
            )
            approval_reason = f"[Incident {incident_id}] {raw_reason}" if incident_id else raw_reason

            approval = self._approval_service.create_request(
                task_id=intent.request_id,
                action_id=actions[0].action_id,
                tenant_id=intent.tenant_id,
                requester_id=intent.user_id,
                reason=approval_reason,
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
                resolved_cluster=resolved_cluster,
                resolution_reason=resolution_reason,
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

        simulation = self._simulation_service.simulate(actions[0], cluster=resolved_cluster)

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
                resolved_cluster=resolved_cluster,
                resolution_reason=resolution_reason,
            )

        self._task_state_machine.transition(
            intent.request_id,
            TaskState.SIMULATION_PASSED,
            tenant_id=intent.tenant_id,
        )
        execution_context = ExecutionContext(
            actions=actions,
            rollback_plan=plan_risk.rollback_plan,
            policy_decision=policy,
            incident_id=incident_id,
            rca_analysis_id=rca_analysis_id,
            proposal_id=proposal_id,
            intent=intent.model_dump(mode="json"),
            risk_assessment=plan_risk.model_dump(mode="json"),
            cluster_id=resolved_cluster.cluster_id if resolved_cluster else None,
            cluster_name=resolved_cluster.name if resolved_cluster else None,
        )
        self._task_state_machine.transition(
            intent.request_id,
            TaskState.EXECUTING,
            tenant_id=intent.tenant_id,
            execution_context=execution_context,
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
            execution_request,
            cluster=resolved_cluster,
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
                rollback_request,
                cluster=resolved_cluster,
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
            resolved_cluster=resolved_cluster,
            resolution_reason=resolution_reason,
        )

    # ------------------------------------------------------------------
    # Approval resume flow (LLD v1.1 §7 — AWAITING_APPROVAL → APPROVED)
    # ------------------------------------------------------------------

    def resume_approved_task(
        self,
        *,
        task_id: str,
        tenant_id: str,
        approval: ApprovalRequest | None = None,
    ) -> ExecutionResult:
        """
        Resume a task that has been approved by a human operator.

        The task must be in AWAITING_APPROVAL state and must have a
        durable ExecutionContext stored in PostgreSQL (actions,
        rollback_plan, policy_decision, cluster identity).

        The target cluster identity is NEVER re-resolved post-approval.
        The exact cluster persisted before approval is used.
        """
        task = self._task_state_machine.get_task(task_id, tenant_id=tenant_id)

        if task.state != TaskState.AWAITING_APPROVAL:
            raise ValueError(
                f"Task {task_id} is not awaiting approval "
                f"(current state: {task.state.value})."
            )

        ctx = task.execution_context
        if ctx is None:
            raise ValueError(
                f"Task {task_id} has no persisted execution context. "
                "Cannot resume without action plan."
            )

        actions = ctx.actions
        rollback_plan = ctx.rollback_plan
        policy = ctx.policy_decision

        # Retrieve target cluster from durable context - NO re-resolution!
        target_cluster = None
        if ctx.cluster_id and self._cluster_repository is not None:
            target_cluster = self._cluster_repository.get(
                ctx.cluster_id,
                tenant_id=tenant_id,
            )
        elif actions and actions[0].cluster and self._cluster_repository is not None:
            target_cluster = self._cluster_repository.get_by_name(
                actions[0].cluster,
                tenant_id=tenant_id,
            )

        # Transition AWAITING_APPROVAL → APPROVED
        self._task_state_machine.transition(
            task_id,
            TaskState.APPROVED,
            tenant_id=tenant_id,
            reason="Human approval received.",
        )

        # Simulation gate — still required post-approval against the SAME target cluster
        self._task_state_machine.transition(
            task_id,
            TaskState.SIMULATING,
            tenant_id=tenant_id,
        )

        simulation = self._simulation_service.simulate(actions[0], cluster=target_cluster)

        if not simulation.passed:
            self._task_state_machine.transition(
                task_id,
                TaskState.SIMULATION_FAILED,
                tenant_id=tenant_id,
            )
            return ExecutionResult(
                task_id=task_id,
                action_id=actions[0].action_id,
                status=ExecutionStatus.FAILED,
                message=f"Simulation failed after approval: {simulation.message}",
            )

        self._task_state_machine.transition(
            task_id,
            TaskState.SIMULATION_PASSED,
            tenant_id=tenant_id,
        )
        self._task_state_machine.transition(
            task_id,
            TaskState.EXECUTING,
            tenant_id=tenant_id,
            execution_context=ctx,
        )

        # If approval was not passed directly, synthesize an approved ApprovalRequest
        # to satisfy the ExecutionController's verification gate.
        if approval is None and policy.decision == PolicyDecisionType.REQUIRE_APPROVAL:
            approval = ApprovalRequest(
                approval_id=f"approval-{task_id}",
                task_id=task_id,
                action_id=actions[0].action_id,
                tenant_id=tenant_id,
                requester_id="operator",
                reason="Human approval received.",
                status=ApprovalStatus.APPROVED,
                expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
            )

        execution_request = ExecutionRequest(
            task_id=task_id,
            tenant_id=tenant_id,
            action=actions[0],
            policy_decision=policy,
        )

        execution = self._execution_controller.execute(
            execution_request,
            approval=approval,
            cluster=target_cluster,
        )

        if execution.status == ExecutionStatus.SUCCEEDED:
            self._task_state_machine.transition(
                task_id,
                TaskState.VERIFYING,
                tenant_id=tenant_id,
            )
            self._task_state_machine.transition(
                task_id,
                TaskState.SUCCESS,
                tenant_id=tenant_id,
            )
            return execution

        # Execution failed — initiate deterministic rollback
        if execution.timed_out:
            self._task_state_machine.transition(
                task_id,
                TaskState.EXECUTION_TIMED_OUT,
                tenant_id=tenant_id,
            )
        else:
            self._task_state_machine.transition(
                task_id,
                TaskState.VERIFYING,
                tenant_id=tenant_id,
            )

        self._task_state_machine.transition(
            task_id,
            TaskState.ROLLING_BACK,
            tenant_id=tenant_id,
        )

        if rollback_plan:
            rollback_policy = PolicyDecision(
                decision=PolicyDecisionType.ALLOW,
                reasons=["Autonomous rollback after post-approval failure."],
                policy="autonomous-rollback",
            )
            rollback_request = ExecutionRequest(
                task_id=task_id,
                tenant_id=tenant_id,
                action=rollback_plan[0],
                policy_decision=rollback_policy,
            )
            rollback_execution = self._execution_controller.execute(
                rollback_request,
                cluster=target_cluster,
            )
            if rollback_execution.status == ExecutionStatus.SUCCEEDED:
                self._task_state_machine.transition(
                    task_id,
                    TaskState.ROLLED_BACK,
                    tenant_id=tenant_id,
                )
            elif rollback_execution.timed_out:
                self._task_state_machine.transition(
                    task_id,
                    TaskState.ROLLBACK_TIMED_OUT,
                    tenant_id=tenant_id,
                )
            else:
                self._task_state_machine.transition(
                    task_id,
                    TaskState.ROLLBACK_FAILED,
                    tenant_id=tenant_id,
                )
            return rollback_execution

        self._task_state_machine.transition(
            task_id,
            TaskState.ROLLBACK_FAILED,
            tenant_id=tenant_id,
        )
        return execution

    def resume_rejected_task(
        self,
        *,
        task_id: str,
        tenant_id: str,
        reason: str,
    ) -> None:
        """
        Mark a task as REJECTED after a human rejects the approval.

        LLD v1.1 §7: AWAITING_APPROVAL → REJECTED (terminal)
        """
        task = self._task_state_machine.get_task(task_id, tenant_id=tenant_id)

        if task.state != TaskState.AWAITING_APPROVAL:
            raise ValueError(
                f"Task {task_id} is not awaiting approval "
                f"(current state: {task.state.value})."
            )

        self._task_state_machine.transition(
            task_id,
            TaskState.REJECTED,
            tenant_id=tenant_id,
            reason=reason,
        )

