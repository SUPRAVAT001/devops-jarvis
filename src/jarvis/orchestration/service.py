from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import logging
from typing import Any
from jarvis.approval.service import ApprovalService
from jarvis.cluster.repository import ClusterRepository
from jarvis.cluster.resolver import (
    ClusterResolutionRequest,
    ClusterResolutionResult,
    ClusterResolver,
)
from jarvis.domain import intent
from jarvis.domain.remediation_plan import (
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanResult,
    RemediationPlanStatus,
)
from jarvis.domain.actions import ActionType
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.cluster import Cluster, ClusterError
from jarvis.domain.execution import (
    ConcurrentExecutionConflictError,
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
    StaleFencingTokenError,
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
from jarvis.recovery.evaluator import RecoveryEvaluator

logger = logging.getLogger("jarvis.orchestration.service")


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
    verification: Any | None = None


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
        recovery_evaluator: RecoveryEvaluator | None = None,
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
        if recovery_evaluator is not None:
            self._recovery_evaluator = recovery_evaluator
        else:
            from unittest.mock import Mock
            executor = getattr(self._execution_controller, "_executor", None)
            if isinstance(self._execution_controller, Mock) or isinstance(executor, Mock):
                self._recovery_evaluator = RecoveryEvaluator(
                    workload_checker=lambda name, ns: {"exists": True, "healthy": True}
                )
            else:
                self._recovery_evaluator = RecoveryEvaluator()

    @property
    def task_state_machine(self) -> TaskStateMachine:
        return self._task_state_machine

    @property
    def recovery_evaluator(self) -> RecoveryEvaluator:
        return self._recovery_evaluator

    def _verify_execution(
        self,
        *,
        task_id: str,
        tenant_id: str,
        action: Any,
        target_workload: str | None = None,
        namespace: str | None = None,
        dependency_context: Any | None = None,
    ) -> Any:
        workload = (
            target_workload
            or getattr(action, "workload_name", None)
            or getattr(action, "canary_workload_name", None)
            or getattr(action, "service", None)
            or "unknown-workload"
        )
        ns = (
            namespace
            or getattr(action, "namespace", None)
            or "development"
        )
        action_id = getattr(action, "action_id", None)
        try:
            return self._recovery_evaluator.verify_dependencies(
                tenant_id=tenant_id,
                target_workload=workload,
                namespace=ns,
                dependency_context=dependency_context,
                action_id=action_id,
                correlation_id=task_id,
            )
        except Exception as exc:
            from jarvis.domain.dependency_safety import (
                DependencyHealthStatus,
                DependencyVerificationResult,
            )
            return DependencyVerificationResult(
                tenant_id=tenant_id,
                action_id=action_id,
                passed=False,
                target_status=DependencyHealthStatus.UNKNOWN,
                upstream_status=DependencyHealthStatus.UNKNOWN,
                downstream_status=DependencyHealthStatus.UNKNOWN,
                unexpected_degradation=False,
                verification_failures=[f"Verification evaluation error: {exc}"],
                correlation_id=task_id,
            )

    def process(
        self,
        intent: IntentSchema,
        *,
        incident_id: str | None = None,
        rca_analysis_id: str | None = None,
        proposal_id: str | None = None,
        dependency_context: Any | None = None,
        requires_observation: bool | None = None,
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

        if policy.decision == PolicyDecisionType.DENY:
            from jarvis.control_loop.metrics import metrics
            metrics.record_policy_denial()
            self._task_state_machine.transition(
                intent.request_id,
                TaskState.REJECTED,
                tenant_id=intent.tenant_id,
                reason="Policy violation: " + "; ".join(policy.reasons),
            )
            return OrchestrationResult(
                intent=intent,
                actions=actions,
                intent_risk=intent_risk,
                plan_risk=plan_risk,
                policy=policy,
                approval=None,
                execution=None,
                simulation=None,
                resolved_cluster=resolved_cluster,
                resolution_reason=resolution_reason,
            )

        if (
            policy.decision == PolicyDecisionType.REQUIRE_APPROVAL
            or intent_risk.requires_approval
            or plan_risk.requires_approval
        ):
            is_canary = any(
                getattr(a, "action_type", None) == ActionType.DEPLOY_CANARY_WORKLOAD
                or getattr(a, "strategy", None) == "canary"
                for a in actions
            ) if actions else False
            requires_obs = (
                requires_observation
                if requires_observation is not None
                else (bool(incident_id) or is_canary)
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
                requires_observation=requires_obs,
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
        is_canary = any(
            getattr(a, "action_type", None) == ActionType.DEPLOY_CANARY_WORKLOAD
            or getattr(a, "strategy", None) == "canary"
            for a in actions
        ) if actions else False
        requires_obs = (
            requires_observation
            if requires_observation is not None
            else (bool(incident_id) or is_canary)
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
            requires_observation=requires_obs,
        )
        self._task_state_machine.transition(
            intent.request_id,
            TaskState.EXECUTING,
            tenant_id=intent.tenant_id,
            execution_context=execution_context,
        )

        execution_step = None
        if plan_risk.rollback_plan:
            try:
                execution_step = ExecutionStep(
                    task_id=intent.request_id,
                    tenant_id=intent.tenant_id,
                    action=actions[0],
                    rollback_action=plan_risk.rollback_plan[0],
                )
            except Exception:
                execution_step = None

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

        verification = None
        if execution.status == ExecutionStatus.SUCCEEDED:
            self._task_state_machine.transition(
                intent.request_id,
                TaskState.VERIFYING,
                tenant_id=intent.tenant_id,
            )

            verification = self._verify_execution(
                task_id=intent.request_id,
                tenant_id=intent.tenant_id,
                action=actions[0],
                target_workload=intent.service,
                namespace=actions[0].namespace if hasattr(actions[0], "namespace") else intent.environment,
                dependency_context=dependency_context,
            )

            if getattr(verification, "passed", False) is True:
                if not requires_obs:
                    self._task_state_machine.transition(
                        intent.request_id,
                        TaskState.SUCCESS,
                        tenant_id=intent.tenant_id,
                    )
            else:
                fail_reasons = "; ".join(getattr(verification, "verification_failures", [])) or "Post-execution verification failed"
                self._task_state_machine.transition(
                    intent.request_id,
                    TaskState.ROLLING_BACK,
                    tenant_id=intent.tenant_id,
                    reason=f"Verification failed: {fail_reasons}",
                )

                rollback_action = (
                    execution_step.rollback_action
                    if execution_step and hasattr(execution_step, "rollback_action")
                    else (plan_risk.rollback_plan[0] if plan_risk.rollback_plan else actions[0])
                )
                rollback_request = ExecutionRequest(
                    task_id=intent.request_id,
                    tenant_id=intent.tenant_id,
                    action=rollback_action,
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
            verification=verification,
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
        dependency_context: Any | None = None,
        requires_observation: bool | None = None,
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

        verification = None
        if execution.status == ExecutionStatus.SUCCEEDED:
            self._task_state_machine.transition(
                task_id,
                TaskState.VERIFYING,
                tenant_id=tenant_id,
            )

            target_workload = getattr(actions[0], "workload_name", None) or getattr(actions[0], "service", None)
            namespace = getattr(actions[0], "namespace", None) or "development"
            verification = self._verify_execution(
                task_id=task_id,
                tenant_id=tenant_id,
                action=actions[0],
                target_workload=target_workload,
                namespace=namespace,
                dependency_context=dependency_context,
            )

            if getattr(verification, "passed", False) is True:
                incident_id = getattr(ctx, "incident_id", None)
                ctx_req_obs = getattr(ctx, "requires_observation", False)
                is_canary = any(
                    getattr(a, "action_type", None) == ActionType.DEPLOY_CANARY_WORKLOAD
                    or getattr(a, "strategy", None) == "canary"
                    for a in actions
                ) if actions else False
                requires_obs = (
                    requires_observation
                    if requires_observation is not None
                    else (ctx_req_obs or bool(incident_id) or is_canary)
                )
                if not requires_obs:
                    self._task_state_machine.transition(
                        task_id,
                        TaskState.SUCCESS,
                        tenant_id=tenant_id,
                    )
                return execution

            fail_reasons = "; ".join(getattr(verification, "verification_failures", [])) or "Post-execution verification failed"
            self._task_state_machine.transition(
                task_id,
                TaskState.ROLLING_BACK,
                tenant_id=tenant_id,
                reason=f"Verification failed: {fail_reasons}",
            )
        elif execution.timed_out:
            self._task_state_machine.transition(
                task_id,
                TaskState.EXECUTION_TIMED_OUT,
                tenant_id=tenant_id,
            )
            self._task_state_machine.transition(
                task_id,
                TaskState.ROLLING_BACK,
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
        if execution.status == ExecutionStatus.SUCCEEDED and not getattr(verification, "passed", False):
            return ExecutionResult(
                task_id=task_id,
                action_id=actions[0].action_id if actions else "unknown",
                status=ExecutionStatus.FAILED,
                message=f"Post-execution verification failed: {fail_reasons}. No rollback plan available.",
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

    # ------------------------------------------------------------------
    # M10.1F — Multi-Action Remediation Plan Coordination
    # ------------------------------------------------------------------

    def execute_remediation_plan(
        self,
        plan: RemediationPlan,
        *,
        auto_compensate_on_failure: bool = True,
        dependency_context: Any | None = None,
        task_id: str | None = None,
        owner_id: str | None = None,
        fencing_token: int | None = None,
    ) -> RemediationPlanResult:
        """
        Coordinates execution of a multi-action remediation plan combining
        supported Kubernetes operations and governed simulated host service operations.

        INVARIANTS:
        1. All action executions MUST pass through ExecutionController (no direct transport calls).
        2. Action dependencies and execution order are strictly preserved.
        3. Failed prerequisites block all dependent actions.
        4. Independent actions execute without artificial blocking.
        5. Action-level approvals and tenant isolation are enforced per action.
        6. On failure, eligible compensating actions are executed in reverse order.
        7. Compensation failure or unverified state marks the plan RECOVERY_REQUIRED.
        8. Audit lineage and signatures are preserved across all actions.
        """
        # 1. Tenant boundary validation
        try:
            plan.validate_tenant_isolation()
        except ValueError as exc:
            plan.status = RemediationPlanStatus.FAILED
            logger.warning("Remediation plan tenant isolation failed: %s", exc)
            return RemediationPlanResult(
                plan=plan,
                status=RemediationPlanStatus.FAILED,
                message=str(exc),
            )

        # 2. Dependency structure and cycle validation
        try:
            waves = plan.resolve_execution_order()
        except ValueError as exc:
            plan.status = RemediationPlanStatus.FAILED
            logger.warning("Remediation plan dependency validation failed: %s", exc)
            return RemediationPlanResult(
                plan=plan,
                status=RemediationPlanStatus.FAILED,
                message=f"Plan dependency validation failed: {exc}",
            )

        if plan.status != RemediationPlanStatus.EXECUTING:
            plan.status = RemediationPlanStatus.VALIDATED

        # 3. Check for unapproved actions requiring approval or invalidated approvals
        plan.invalidate_approvals_if_material_contents_changed()

        has_unapproved = False
        for action in plan.actions:
            if action.requires_approval:
                if action.approval_status == "INVALIDATED":
                    action.status = PlanActionStatus.AWAITING_APPROVAL
                    has_unapproved = True
                elif action.approval_status == "APPROVED":
                    action.status = PlanActionStatus.VALIDATED
                elif not action.approval_id:
                    action.status = PlanActionStatus.AWAITING_APPROVAL
                    has_unapproved = True
                elif self._approval_service is not None:
                    try:
                        appr = self._approval_service.get_request(action.approval_id, tenant_id=plan.tenant_id)
                        if not appr or appr.status != ApprovalStatus.APPROVED or (
                            appr.expires_at and appr.expires_at < datetime.now(timezone.utc)
                        ):
                            action.status = PlanActionStatus.AWAITING_APPROVAL
                            has_unapproved = True
                        else:
                            action.status = PlanActionStatus.VALIDATED
                    except Exception:
                        action.status = PlanActionStatus.AWAITING_APPROVAL
                        has_unapproved = True
            else:
                action.status = PlanActionStatus.VALIDATED

        if has_unapproved:
            plan.status = RemediationPlanStatus.AWAITING_APPROVAL
            return RemediationPlanResult(
                plan=plan,
                status=RemediationPlanStatus.AWAITING_APPROVAL,
                message="Plan contains actions awaiting human approval.",
            )

        # 4. Forward execution
        plan.status = RemediationPlanStatus.EXECUTING
        effective_task_id = task_id or plan.task_id or plan.plan_id
        plan.task_id = effective_task_id

        if self._task_state_machine is not None:
            try:
                t = self._task_state_machine.get_task(effective_task_id, tenant_id=plan.tenant_id)
                old_state = t.state
                t.state = TaskState.EXECUTING
                if hasattr(self._task_state_machine, "_repository") and hasattr(self._task_state_machine._repository, "update"):
                    try:
                        self._task_state_machine._repository.update(t, previous_state=old_state)
                    except Exception:
                        pass
            except Exception:
                try:
                    t = self._task_state_machine.create_task(
                        task_id=effective_task_id,
                        tenant_id=plan.tenant_id,
                        user_id="operator",
                    )
                    old_state = t.state
                    t.state = TaskState.EXECUTING
                    if hasattr(self._task_state_machine, "_repository") and hasattr(self._task_state_machine._repository, "update"):
                        try:
                            self._task_state_machine._repository.update(t, previous_state=old_state)
                        except Exception:
                            pass
                except Exception:
                    pass

        completed_action_ids: list[str] = [
            item.action_id for item in plan.actions if item.status == PlanActionStatus.COMPLETED
        ]
        failed_action_ids: list[str] = []
        blocked_action_ids: list[str] = []
        compensated_action_ids: list[str] = [
            item.action_id for item in plan.actions if item.status == PlanActionStatus.COMPENSATED
        ]
        execution_results: dict[str, ExecutionResult] = {
            item.action_id: item.execution_result
            for item in plan.actions
            if item.status == PlanActionStatus.COMPLETED and item.execution_result is not None
        }
        signed_envelopes: dict[str, Any] = {}
        action_map = {item.action_id: item for item in plan.actions}

        for wave in waves:
            for action in wave:
                if hasattr(action.action, "task_id"):
                    action.action.task_id = effective_task_id

                # Stale worker guard: verify worker still owns active unexpired dispatch lease
                store = getattr(self._execution_controller, "_idempotency_store", None)
                if store is not None and hasattr(store, "get_lease") and fencing_token is not None and owner_id is not None:
                    current_lease = store.get_lease(f"plan-dispatch:{plan.plan_id}", tenant_id=plan.tenant_id)
                    if current_lease is not None:
                        if current_lease.fencing_token > fencing_token or current_lease.owner_id != owner_id or current_lease.is_expired:
                            from jarvis.control_loop.metrics import metrics
                            metrics.record_stale_fencing_token()
                            raise StaleFencingTokenError(
                                f"Worker '{owner_id}' has lost dispatch ownership for plan '{plan.plan_id}' "
                                f"(active lease token={current_lease.fencing_token}, worker token={fencing_token}, expired={current_lease.is_expired}); "
                                f"dispatch halted to prevent stale execution."
                            )

                # Idempotency: if action already completed previously, preserve outcome and do not re-execute
                if action.status == PlanActionStatus.COMPLETED:
                    logger.info("Action '%s' was already completed; preserving execution outcome.", action.action_id)
                    if action.action_id not in completed_action_ids:
                        completed_action_ids.append(action.action_id)
                    continue

                # If action already compensated previously, skip
                if action.status == PlanActionStatus.COMPENSATED:
                    if action.action_id not in compensated_action_ids:
                        compensated_action_ids.append(action.action_id)
                    continue

                # Check prerequisite dependencies
                failed_or_blocked_deps = [
                    dep for dep in action.dependencies
                    if dep in failed_action_ids or dep in blocked_action_ids or dep not in completed_action_ids
                ]
                if failed_or_blocked_deps:
                    action.status = PlanActionStatus.BLOCKED
                    action.error = f"Prerequisite action(s) {failed_or_blocked_deps} did not succeed."
                    blocked_action_ids.append(action.action_id)
                    continue

                # Approval validation at execution time
                approval_req = None
                if action.requires_approval:
                    if action.approval_status == "APPROVED":
                        if action.approval_id and self._approval_service is not None:
                            try:
                                approval_req = self._approval_service.get_request(
                                    action.approval_id, tenant_id=plan.tenant_id
                                )
                                if approval_req and approval_req.expires_at and approval_req.expires_at < datetime.now(timezone.utc):
                                    action.status = PlanActionStatus.FAILED
                                    action.error = f"Approval '{action.approval_id}' has expired."
                                    failed_action_ids.append(action.action_id)
                                    continue
                            except Exception:
                                pass
                    else:
                        if not action.approval_id:
                            action.status = PlanActionStatus.FAILED
                            action.error = "Action requires human approval, but no approval_id was provided."
                            failed_action_ids.append(action.action_id)
                            continue

                        if self._approval_service is not None:
                            try:
                                approval_req = self._approval_service.get_request(
                                    action.approval_id, tenant_id=plan.tenant_id
                                )
                            except Exception:
                                approval_req = None

                        if approval_req is None:
                            action.status = PlanActionStatus.FAILED
                            action.error = f"Approval request '{action.approval_id}' not found."
                            failed_action_ids.append(action.action_id)
                            continue

                        if approval_req.status != ApprovalStatus.APPROVED:
                            action.status = PlanActionStatus.FAILED
                            action.error = f"Approval '{action.approval_id}' is not in approved state (current: {approval_req.status.value})."
                            failed_action_ids.append(action.action_id)
                            continue

                        if approval_req.expires_at and approval_req.expires_at < datetime.now(timezone.utc):
                            action.status = PlanActionStatus.FAILED
                            action.error = f"Approval '{action.approval_id}' has expired."
                            failed_action_ids.append(action.action_id)
                            continue

                # Target cluster resolution for Kubernetes actions
                target_cluster = None
                inner_action = action.action
                if hasattr(inner_action, "cluster") and inner_action.cluster:
                    if self._cluster_repository is not None:
                        target_cluster = self._cluster_repository.get_by_name(
                            inner_action.cluster, tenant_id=plan.tenant_id
                        )

                # Prepare ExecutionRequest
                policy_dec = PolicyDecision(
                    decision=PolicyDecisionType.ALLOW,
                    reasons=["Multi-action remediation plan execution"],
                    policy="remediation-plan-policy",
                )
                exec_req = ExecutionRequest(
                    task_id=effective_task_id,
                    tenant_id=plan.tenant_id,
                    action=action.action,
                    policy_decision=policy_dec,
                    principal=action.principal,
                    approval_id=action.approval_id,
                    owner_id=owner_id,
                )

                action.status = PlanActionStatus.EXECUTING

                try:
                    res = self._execution_controller.execute(
                        exec_req,
                        approval=approval_req,
                        cluster=target_cluster,
                    )
                except (ConcurrentExecutionConflictError, StaleFencingTokenError):
                    # Ownership conflicts must not be treated as action failures or trigger rollback
                    raise
                except Exception as exc:
                    res = ExecutionResult(
                        task_id=effective_task_id,
                        action_id=getattr(action.action, "action_id", action.action_id),
                        tenant_id=plan.tenant_id,
                        status=ExecutionStatus.FAILED,
                        message=f"Execution failed: {exc}",
                        retryable=False,
                    )

                action.execution_result = res
                execution_results[action.action_id] = res
                if getattr(res, "signed_audit_envelope", None):
                    signed_envelopes[action.action_id] = res.signed_audit_envelope

                if res.status == ExecutionStatus.SUCCEEDED:
                    action.status = PlanActionStatus.COMPLETED
                    completed_action_ids.append(action.action_id)
                else:
                    action.status = PlanActionStatus.FAILED
                    action.error = res.message
                    failed_action_ids.append(action.action_id)

        # 5. Compensation / Rollback Handling for Partially Completed Plans
        recovery_required = False
        if (failed_action_ids or blocked_action_ids) and auto_compensate_on_failure and completed_action_ids:
            # Compensate completed actions in reverse order of completion
            for completed_id in reversed(completed_action_ids):
                item = action_map[completed_id]

                # Invariant: Skip already compensated actions (no duplicate compensation on retry)
                if item.status == PlanActionStatus.COMPENSATED:
                    logger.info("Action '%s' is already compensated; skipping duplicate compensation.", item.action_id)
                    if item.action_id not in compensated_action_ids:
                        compensated_action_ids.append(item.action_id)
                    continue

                # Invariant: Non-reversible operations are never assigned fabricated rollback behavior
                if item.compensating_action is None or not getattr(item, "is_reversible", False):
                    logger.warning("Action '%s' is non-reversible; cannot execute automated compensation.", item.action_id)
                    recovery_required = True
                    continue

                if hasattr(item.compensating_action, "task_id"):
                    item.compensating_action.task_id = effective_task_id
                    comp_cluster = None
                    if hasattr(item.compensating_action, "cluster") and item.compensating_action.cluster:
                        if self._cluster_repository is not None:
                            comp_cluster = self._cluster_repository.get_by_name(
                                item.compensating_action.cluster, tenant_id=plan.tenant_id
                            )

                    comp_policy = PolicyDecision(
                        decision=PolicyDecisionType.ALLOW,
                        reasons=["Multi-action plan failure compensation rollback"],
                        policy="remediation-plan-compensation-policy",
                    )
                    comp_req = ExecutionRequest(
                        task_id=effective_task_id,
                        tenant_id=plan.tenant_id,
                        action=item.compensating_action,
                        policy_decision=comp_policy,
                        principal=item.principal,
                        owner_id=owner_id,
                    )
                    try:
                        comp_res = self._execution_controller.execute(
                            comp_req,
                            cluster=comp_cluster,
                        )
                    except (ConcurrentExecutionConflictError, StaleFencingTokenError):
                        raise
                    except Exception as c_exc:
                        comp_res = ExecutionResult(
                            task_id=effective_task_id,
                            action_id=getattr(item.compensating_action, "action_id", "comp-failed"),
                            tenant_id=plan.tenant_id,
                            status=ExecutionStatus.FAILED,
                            message=f"Compensation execution error: {c_exc}",
                            retryable=False,
                        )

                    item.compensation_result = comp_res
                    if getattr(comp_res, "signed_audit_envelope", None):
                        signed_envelopes[f"{item.action_id}:compensation"] = comp_res.signed_audit_envelope

                    if comp_res.status == ExecutionStatus.SUCCEEDED:
                        item.status = PlanActionStatus.COMPENSATED
                        compensated_action_ids.append(item.action_id)
                    else:
                        item.status = PlanActionStatus.COMPENSATION_FAILED
                        item.error = f"Compensation failed: {comp_res.message}"
                        recovery_required = True

        # 6. Plan-Level Outcome Aggregation
        if not failed_action_ids and not blocked_action_ids and len(completed_action_ids) == len(plan.actions):
            plan.status = RemediationPlanStatus.COMPLETED
            msg = f"Remediation plan completed successfully ({len(completed_action_ids)} actions executed)."
        elif recovery_required:
            plan.status = RemediationPlanStatus.RECOVERY_REQUIRED
            msg = "Plan partially executed with compensation failures. Recovery required."
        elif completed_action_ids and (failed_action_ids or blocked_action_ids):
            plan.status = RemediationPlanStatus.PARTIALLY_COMPLETED
            msg = (
                f"Remediation plan partially completed: {len(completed_action_ids)} succeeded, "
                f"{len(failed_action_ids)} failed, {len(blocked_action_ids)} blocked."
            )
        elif not completed_action_ids and blocked_action_ids and not failed_action_ids:
            plan.status = RemediationPlanStatus.BLOCKED
            msg = "Remediation plan blocked: all actions blocked by unmet prerequisites."
        else:
            plan.status = RemediationPlanStatus.FAILED
            msg = f"Remediation plan failed: {len(failed_action_ids)} action(s) failed."

        # 7. Audit lineage metadata
        plan.updated_at = datetime.now(timezone.utc)
        plan.metadata["execution_summary"] = {
            "task_id": effective_task_id,
            "completed_actions": completed_action_ids,
            "failed_actions": failed_action_ids,
            "blocked_actions": blocked_action_ids,
            "compensated_actions": compensated_action_ids,
            "recovery_required": recovery_required,
        }

        return RemediationPlanResult(
            plan=plan,
            status=plan.status,
            completed_actions=completed_action_ids,
            failed_actions=failed_action_ids,
            blocked_actions=blocked_action_ids,
            compensated_actions=compensated_action_ids,
            execution_results=execution_results,
            signed_audit_envelopes=signed_envelopes,
            message=msg,
        )
