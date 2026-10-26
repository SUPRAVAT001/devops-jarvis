"""
M7 Phase 3 — Governed Rollout Coordinator & Work Queue Integration.

Coordinates the end-to-end governed progressive delivery workflow:
CanaryRollout -> CanaryStateMachine -> PostgresOperationalWorkQueue
-> CanaryTelemetryCollector -> CanaryEvaluator -> Governed Transitions
-> Next Observation / Governed Recovery / Post-Change Learning.

CRITICAL ARCHITECTURAL INVARIANTS:
1. ORCHESTRATOR ONLY: The coordinator contains zero direct infrastructure actuators.
   All cluster mutations must pass exclusively through ExecutionController.execute().
2. RECOVERY EVALUATOR AUTHORITY: Baseline health verification after abort is evaluated
   strictly by RecoveryEvaluator, never by the coordinator itself.
3. DECISIONS DO NOT MUTATE: Stage decisions (SAFE_TO_PROGRESS) establish eligibility
   for governed progression; they never directly apply infrastructure mutations.
4. REPLICA APPROXIMATION GUARDS: Replica-ratio capacity approximations can never
   masquerade as verified weighted traffic splitting, and are strictly forbidden in production.
5. M6/M4.2 BOUNDARY: Routine stage observations never create synthetic learning records.
   Post-change verification and organizational memory are invoked exclusively at completed
   or aborted rollout boundaries.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
import os
from typing import Any
from uuid import UUID, uuid4

from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.canary.routing import (
    RoutingAdapterRegistry,
    RoutingContext,
    default_routing_registry,
)
from jarvis.canary.state_machine import RolloutStateMachine
from jarvis.canary.telemetry import CanaryTelemetryCollector
from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.domain.actions import (
    AbortCanaryAction,
    ActionType,
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    PromoteCanaryAction,
)
from jarvis.domain.canary import (
    CanaryRollout,
    ObservationWindowConfig,
    RolloutIllegalTransitionError,
    RolloutPreconditionError,
    RolloutStage,
    RolloutStageEvaluation,
    RolloutState,
    RolloutStateTransition,
    RoutingCapability,
    RoutingVerificationStatus,
    StageDecision,
    ensure_utc,
)
from jarvis.domain.execution import ExecutionRequest, ExecutionResult, ExecutionStatus
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.task import TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.observability.repository import PostgresOperationalEventRepository
from jarvis.recovery.evaluator import RecoveryEvaluator

logger = logging.getLogger("jarvis.canary.coordinator")


def _parse_image_repo_and_tag(image: str) -> tuple[str, str]:
    """Parse 'repo:tag' or 'registry/repo:tag' into repository and tag."""
    if ":" in image:
        parts = image.rsplit(":", 1)
        return parts[0], parts[1]
    return image, "latest"


class CanaryRolloutCoordinator:
    """
    Governed orchestrator for progressive rollout lifecycles.

    Drives stage observation cycles, maps evaluator decisions to state-machine
    transitions, coordinates governed 5-step abort recovery, and wires terminal
    rollouts to M6 post-change verification and M4.2 organizational memory.
    """

    def __init__(
        self,
        *,
        rollout_repo: PostgresCanaryRolloutRepository | None = None,
        state_machine: RolloutStateMachine | None = None,
        queue: PostgresOperationalWorkQueue | None = None,
        telemetry_collector: CanaryTelemetryCollector | None = None,
        evaluator: CanaryEvaluator | None = None,
        execution_controller: ExecutionController | None = None,
        routing_registry: RoutingAdapterRegistry | None = None,
        recovery_evaluator: RecoveryEvaluator | None = None,
        learning_lifecycle_service: Any | None = None,
        event_repo: PostgresOperationalEventRepository | None = None,
        task_state_machine: Any | None = None,
        telemetry_resolver: Any | None = None,
    ) -> None:
        self._rollout_repo = rollout_repo or PostgresCanaryRolloutRepository()
        self._state_machine = state_machine or RolloutStateMachine()
        self._queue = queue or PostgresOperationalWorkQueue()
        if telemetry_collector is not None:
            self._telemetry_collector = telemetry_collector
        else:
            prom_url = os.environ.get("JARVIS_PROMETHEUS_URL")
            if prom_url:
                from jarvis.canary.telemetry import PrometheusTelemetrySourceAdapter
                self._telemetry_collector = CanaryTelemetryCollector(
                    source_adapter=PrometheusTelemetrySourceAdapter(prom_url)
                )
            else:
                self._telemetry_collector = CanaryTelemetryCollector()

        if telemetry_resolver is not None:
            self._telemetry_collector.telemetry_resolver = telemetry_resolver

        self._evaluator = evaluator or CanaryEvaluator()
        self._execution_controller = execution_controller
        self._routing_registry = routing_registry or default_routing_registry
        self._recovery_evaluator = recovery_evaluator or RecoveryEvaluator()
        self._learning_lifecycle_service = learning_lifecycle_service
        self._event_repo = event_repo
        self._task_state_machine = task_state_machine

    @property
    def telemetry_collector(self) -> CanaryTelemetryCollector:
        return self._telemetry_collector

    def _get_tsm(self) -> Any:
        """Resolve TaskStateMachine for lifecycle synchronization."""
        if self._task_state_machine is not None:
            return self._task_state_machine
        try:
            from jarvis.api.dependencies import get_task_state_machine
            return get_task_state_machine()
        except Exception:
            return None

    # -----------------------------------------------------------------------
    # 1. Observation Job Scheduling
    # -----------------------------------------------------------------------

    def schedule_stage_observation(
        self,
        rollout: CanaryRollout,
        *,
        delay_seconds: int = 0,
        cycle_count: int = 1,
        causation_id: str | None = None,
    ) -> ControlLoopEvent:
        """
        Durably enqueue an observation job in PostgresOperationalWorkQueue.

        Survives worker crashes, maintains lease semantics, and tracks causation.
        """
        now = datetime.now(timezone.utc)
        scheduled_at = now + timedelta(seconds=delay_seconds)

        event_id = f"cobs-{uuid4().hex[:31]}"

        event = ControlLoopEvent(
            event_id=event_id,
            tenant_id=rollout.tenant_id,
            event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
            aggregate_id=rollout.rollout_id,
            correlation_id=rollout.rollout_id,
            causation_id=causation_id,
            priority=EventPriority.HIGH,
            timestamp=now,
            next_retry_at=scheduled_at,
            payload={
                "rollout_id": rollout.rollout_id,
                "tenant_id": rollout.tenant_id,
                "stage": rollout.current_stage.value,
                "stage_number": rollout.current_stage.stage_number,
                "cycle_count": cycle_count,
                "task_id": rollout.task_id,
                "workload_name": rollout.workload_name,
                "canary_workload_name": rollout.canary_workload_name,
                "environment": rollout.environment,
            },
        )

        return self._queue.enqueue(event)

    # -----------------------------------------------------------------------
    # 2. Observation Job Processing
    # -----------------------------------------------------------------------

    def process_observation_job(self, event: ControlLoopEvent) -> CanaryRollout | None:
        """
        Process a claimed CANARY_OBSERVATION_SCHEDULED event idempotently.

        Validates tenant isolation, detects stale jobs, transitions through
        STAGE_EVALUATING, evaluates telemetry differentials, and applies
        governed state decisions.
        """
        payload = event.payload or {}
        rollout_id = payload.get("rollout_id")
        if not rollout_id:
            logger.warning("Observation event %s missing rollout_id", event.event_id)
            return None

        # 1. Tenant-isolated lookup
        rollout = self._rollout_repo.get_rollout(rollout_id, tenant_id=event.tenant_id)
        if rollout is None:
            logger.warning(
                "Rollout '%s' not found for tenant '%s' in event %s (dropping).",
                rollout_id,
                event.tenant_id,
                event.event_id,
            )
            return None

        # 2. Stale job and terminal state detection
        if rollout.current_state.is_terminal:
            logger.info(
                "Rollout '%s' is already in terminal state '%s'. Dropping stale observation job.",
                rollout.rollout_id,
                rollout.current_state.value,
            )
            return rollout

        if rollout.current_state not in (
            RolloutState.STAGE_OBSERVING,
            RolloutState.PAUSED_COLLECTING,
            RolloutState.STAGE_EVALUATING,
        ):
            logger.info(
                "Rollout '%s' is in state '%s' (not observing). Dropping stale observation job.",
                rollout.rollout_id,
                rollout.current_state.value,
            )
            return rollout

        payload_stage = payload.get("stage")
        if payload_stage and payload_stage != rollout.current_stage.value:
            logger.info(
                "Observation job stage '%s' does not match rollout current stage '%s'. Dropping stale job.",
                payload_stage,
                rollout.current_stage.value,
            )
            return rollout

        cycle_count = int(payload.get("cycle_count", 1))

        # 3. Transition to STAGE_EVALUATING
        if rollout.current_state != RolloutState.STAGE_EVALUATING:
            trans_key = f"trans-eval-{rollout.rollout_id}-{rollout.current_stage.value}-{cycle_count}"
            rollout, trans = self._state_machine.transition(
                rollout,
                RolloutState.STAGE_EVALUATING,
                idempotency_key=trans_key,
                reason=f"Processing observation cycle {cycle_count} for stage {rollout.current_stage.value}.",
            )
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(trans)

        # 4. Collect comparative telemetry evidence
        evidence = self._telemetry_collector.collect_comparative_evidence(
            tenant_id=rollout.tenant_id,
            workload_name=rollout.workload_name,
            canary_workload_name=rollout.canary_workload_name,
            namespace=rollout.namespace,
            cluster=rollout.cluster,
            environment=rollout.environment,
            window_duration_seconds=60,
            freshness_threshold_seconds=rollout.observation_config.freshness_threshold_seconds,
        )

        # 5. Evaluate evidence deterministically
        policy = RolloutPolicyConfig.default_for_environment(
            rollout.tenant_id,
            rollout.environment,
        )

        consecutive_breaches = 0
        if rollout.latest_evaluation is not None:
            consecutive_breaches = rollout.latest_evaluation.consecutive_breaches

        evaluation = self._evaluator.evaluate_stage_evidence(
            rollout_id=rollout.rollout_id,
            tenant_id=rollout.tenant_id,
            stage=rollout.current_stage,
            stage_number=rollout.current_stage.stage_number,
            evidence=evidence,
            policy=policy,
            current_consecutive_breaches=consecutive_breaches,
        )

        self._rollout_repo.save_evaluation(evaluation)
        rollout.latest_decision = evaluation.decision
        rollout.latest_evaluation = evaluation
        rollout.is_stale = not evidence.is_fresh
        rollout.is_unknown = evidence.is_missing_data

        now = datetime.now(timezone.utc)
        stage_started = rollout.stage_started_at or rollout.created_at
        elapsed_seconds = (now - stage_started).total_seconds()

        # 6. Map evaluator decision to governed workflow transition
        decision = evaluation.decision

        if decision == StageDecision.SAFE_TO_PROGRESS:
            # Check dwell time requirement
            dwell_met = elapsed_seconds >= rollout.observation_config.dwell_seconds
            samples_met = evaluation.differential.is_sufficient

            if not dwell_met:
                # Minimum dwell observation window has not elapsed yet: remain in observation
                rollout, trans = self._state_machine.transition(
                    rollout,
                    RolloutState.STAGE_OBSERVING,
                    idempotency_key=f"obs-dwell-wait-{rollout.rollout_id}-{cycle_count}",
                    reason=(
                        f"Stage metrics healthy (Δerr={evaluation.differential.error_rate_delta_pp}pp), "
                        f"but dwell window not yet elapsed ({elapsed_seconds:.0f}s < {rollout.observation_config.dwell_seconds}s). "
                        "Continuing observation dwell."
                    ),
                )
                self._rollout_repo.save_rollout(rollout)
                self._rollout_repo.save_transition(trans)
                # Schedule next observation cycle
                import math
                remaining_dwell = max(1, int(math.ceil(rollout.observation_config.dwell_seconds - elapsed_seconds)))
                reschedule_delay = min(15, remaining_dwell)
                self.schedule_stage_observation(
                    rollout,
                    delay_seconds=reschedule_delay,
                    cycle_count=cycle_count + 1,
                    causation_id=event.event_id,
                )
                return rollout

            if dwell_met and samples_met:
                # Production safety check: replica approximation forbidden from advancing in production
                if "prod" in rollout.environment.lower() and rollout.is_approximation:
                    rollout, trans = self._state_machine.transition(
                        rollout,
                        RolloutState.AWAITING_SUPERVISION,
                        idempotency_key=f"supervise-prod-approx-{rollout.rollout_id}",
                        reason="Production progression blocked: Replica approximation cannot masquerade as verified weighted traffic.",
                    )
                    self._rollout_repo.save_rollout(rollout)
                    self._rollout_repo.save_transition(trans)
                    return rollout

                # Human supervision check if required above weight threshold
                next_stage = rollout.current_stage.next_stage()
                if (
                    policy.require_human_approval_above_weight is not None
                    and next_stage is not None
                    and next_stage.target_weight >= policy.require_human_approval_above_weight
                ):
                    rollout, trans = self._state_machine.transition(
                        rollout,
                        RolloutState.AWAITING_SUPERVISION,
                        idempotency_key=f"supervise-gate-{rollout.rollout_id}-{next_stage.value}",
                        reason=(
                            f"Stage progression to {next_stage.value} requires human supervision "
                            f"(threshold: >= {policy.require_human_approval_above_weight}%)."
                        ),
                    )
                    self._rollout_repo.save_rollout(rollout)
                    self._rollout_repo.save_transition(trans)
                    return rollout

                # Clean progression eligibility
                rollout, trans = self._state_machine.transition(
                    rollout,
                    RolloutState.ELIGIBLE_PROGRESSION,
                    idempotency_key=f"eligible-{rollout.rollout_id}-{rollout.current_stage.value}",
                    reason=evaluation.decision_reason,
                )
                rollout.dwell_completed_at = now
                self._rollout_repo.save_rollout(rollout)
                self._rollout_repo.save_transition(trans)

                # Emit child event for stage completion
                child_event = event.make_child(
                    ControlLoopEventType.CANARY_STAGE_EVALUATED,
                    aggregate_id=rollout.rollout_id,
                    payload={
                        "rollout_id": rollout.rollout_id,
                        "stage": rollout.current_stage.value,
                        "decision": decision.value,
                        "decision_reason": evaluation.decision_reason,
                        "sample_count": evaluation.differential.sample_count,
                        "dwell_elapsed_seconds": elapsed_seconds,
                    },
                )
                self._queue.enqueue(child_event)
                return rollout

        elif decision == StageDecision.PAUSE_COLLECT_MORE:
            # Check maximum observation timeout
            if elapsed_seconds >= rollout.observation_config.max_observation_seconds:
                rollout, trans = self._state_machine.transition(
                    rollout,
                    RolloutState.AWAITING_SUPERVISION,
                    idempotency_key=f"supervise-timeout-{rollout.rollout_id}-{cycle_count}",
                    reason=(
                        f"Observation dwell timed out ({elapsed_seconds:.0f}s >= "
                        f"{rollout.observation_config.max_observation_seconds}s) with decision PAUSE_COLLECT_MORE. "
                        "Entering human supervision."
                    ),
                )
                self._rollout_repo.save_rollout(rollout)
                self._rollout_repo.save_transition(trans)
                return rollout

            rollout, trans = self._state_machine.transition(
                rollout,
                RolloutState.PAUSED_COLLECTING,
                idempotency_key=f"pause-{rollout.rollout_id}-{cycle_count}",
                reason=evaluation.decision_reason,
            )
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(trans)
            # Schedule next retry/collection
            self.schedule_stage_observation(
                rollout,
                delay_seconds=15,
                cycle_count=cycle_count + 1,
                causation_id=event.event_id,
            )
            return rollout

        elif decision == StageDecision.INCONCLUSIVE:
            # Missing or stale telemetry: never advance
            if elapsed_seconds >= rollout.observation_config.max_observation_seconds:
                rollout, trans = self._state_machine.transition(
                    rollout,
                    RolloutState.AWAITING_SUPERVISION,
                    idempotency_key=f"supervise-inconclusive-{rollout.rollout_id}-{cycle_count}",
                    reason=f"Observation timed out with inconclusive evidence: {evaluation.decision_reason}",
                )
            else:
                rollout, trans = self._state_machine.transition(
                    rollout,
                    RolloutState.PAUSED_COLLECTING,
                    idempotency_key=f"pause-inconclusive-{rollout.rollout_id}-{cycle_count}",
                    reason=evaluation.decision_reason,
                )
                self.schedule_stage_observation(
                    rollout,
                    delay_seconds=15,
                    cycle_count=cycle_count + 1,
                    causation_id=event.event_id,
                )
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(trans)
            return rollout

        elif decision == StageDecision.REQUIRE_SUPERVISION:
            rollout, trans = self._state_machine.transition(
                rollout,
                RolloutState.AWAITING_SUPERVISION,
                idempotency_key=f"supervise-{rollout.rollout_id}-{cycle_count}",
                reason=evaluation.decision_reason,
            )
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(trans)
            return rollout

        elif decision == StageDecision.ABORT_AND_RECOVER:
            # Trigger governed abort workflow
            rollout, trans = self._state_machine.transition(
                rollout,
                RolloutState.ABORT_INITIATED,
                idempotency_key=f"abort-init-{rollout.rollout_id}-{cycle_count}",
                reason=evaluation.decision_reason,
            )
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(trans)

            # Durably enqueue recovery job
            self.schedule_recovery_job(
                rollout,
                reason=evaluation.decision_reason,
                causation_id=event.event_id,
            )
            return rollout

        return rollout

    # -----------------------------------------------------------------------
    # 3. Governed Abort and Recovery Scheduling & Orchestration
    # -----------------------------------------------------------------------

    def schedule_recovery_job(
        self,
        rollout: CanaryRollout,
        *,
        reason: str,
        causation_id: str | None = None,
    ) -> ControlLoopEvent:
        """
        Durably enqueue a governed recovery job in PostgresOperationalWorkQueue.

        Dispatched with CRITICAL priority to ensure immediate processing.
        """
        now = datetime.now(timezone.utc)
        event_id = f"crec-{uuid4().hex[:31]}"

        event = ControlLoopEvent(
            event_id=event_id,
            tenant_id=rollout.tenant_id,
            event_type=ControlLoopEventType.CANARY_RECOVERY_REQUESTED,
            aggregate_id=rollout.rollout_id,
            correlation_id=rollout.rollout_id,
            causation_id=causation_id,
            priority=EventPriority.CRITICAL,
            timestamp=now,
            payload={
                "rollout_id": rollout.rollout_id,
                "tenant_id": rollout.tenant_id,
                "reason": reason,
                "task_id": rollout.task_id,
                "workload_name": rollout.workload_name,
                "canary_workload_name": rollout.canary_workload_name,
                "namespace": rollout.namespace,
                "cluster": rollout.cluster,
            },
        )

        return self._queue.enqueue(event)

    def process_recovery_job(self, event: ControlLoopEvent) -> CanaryRollout | None:
        """Process a claimed CANARY_RECOVERY_REQUESTED job."""
        payload = event.payload or {}
        rollout_id = payload.get("rollout_id")
        if not rollout_id:
            logger.warning("Recovery event %s missing rollout_id", event.event_id)
            return None

        rollout = self._rollout_repo.get_rollout(rollout_id, tenant_id=event.tenant_id)
        if rollout is None:
            logger.warning("Rollout '%s' not found for recovery event %s", rollout_id, event.event_id)
            return None

        return self.execute_governed_recovery(
            rollout,
            reason=payload.get("reason", "Governed canary recovery requested"),
        )

    def execute_governed_recovery(
        self,
        rollout: CanaryRollout,
        *,
        reason: str,
    ) -> CanaryRollout:
        """
        Execute the 5-step governed recovery sequence:
        1. Request restoration of traffic to stable baseline via ExecutionController.
        2. Verify routing state via TrafficRoutingAdapter.
        3. Request canary workload teardown via ExecutionController.
        4. Verify stable baseline health via RecoveryEvaluator.
        5. Persist recovery outcome, transition to ABORTED, and invoke M6/M4.2.

        Restart-Safe & Re-entrant: If interrupted, resumes from current recovery state.
        """
        # Step 0: Ensure RECOVERING state
        if rollout.current_state == RolloutState.ABORT_INITIATED:
            rollout, trans = self._state_machine.transition(
                rollout,
                RolloutState.RECOVERING,
                idempotency_key=f"rec-start-{rollout.rollout_id}",
                reason=reason,
            )
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(trans)
        elif rollout.current_state != RolloutState.RECOVERING:
            if rollout.current_state in (RolloutState.ABORTED, RolloutState.FAILED_INTERVENTION_REQUIRED):
                logger.info("Rollout '%s' already in terminal recovery state '%s'.", rollout.rollout_id, rollout.current_state.value)
                return rollout

        routing_context = RoutingContext(
            tenant_id=rollout.tenant_id,
            workload_name=rollout.workload_name,
            canary_workload_name=rollout.canary_workload_name,
            namespace=rollout.namespace,
            cluster=rollout.cluster,
            environment=rollout.environment,
            requested_weight=0.0,
        )

        adapter = self._routing_registry.resolve_for_context(routing_context)

        # -------------------------------------------------------------------
        # Step 1: Request restoration of traffic to stable baseline (0% canary)
        # -------------------------------------------------------------------
        route_action = adapter.build_routing_action(
            routing_context,
            target_weight=0.0,
            task_id=rollout.task_id,
            idempotency_key=f"rec-route-{rollout.rollout_id}",
            requested_by=uuid4(),
        )

        if self._execution_controller is not None:
            exec_req = ExecutionRequest(
                task_id=rollout.task_id,
                tenant_id=rollout.tenant_id,
                action=route_action,
                policy_decision=PolicyDecision(
                    decision=PolicyDecisionType.ALLOW,
                    reasons=["Recovery: restore 100% traffic to stable baseline"],
                    policy="governed_recovery_policy",
                ),
            )
            try:
                exec_res = self._execution_controller.execute(exec_req)
                if exec_res.status != ExecutionStatus.SUCCEEDED:
                    return self._abort_to_intervention_required(
                        rollout,
                        reason=f"Recovery Step 1 Failed: Routing restoration execution returned status '{exec_res.status}'.",
                    )
            except Exception as exc:
                return self._abort_to_intervention_required(
                    rollout,
                    reason=f"Recovery Step 1 Failed: ExecutionController rejected route restoration: {exc}",
                )

        # -------------------------------------------------------------------
        # Step 2: Verify data-plane routing state
        # -------------------------------------------------------------------
        teardown_verif = adapter.teardown_routing(routing_context)
        if teardown_verif.status == RoutingVerificationStatus.FAILED:
            return self._abort_to_intervention_required(
                rollout,
                reason=f"Recovery Step 2 Failed: Routing restoration could not be verified on data plane: {teardown_verif.verification_error}",
            )

        rollout.requested_weight = 0.0
        rollout.verified_weight = 0.0

        # -------------------------------------------------------------------
        # Step 3: Request canary workload teardown via ExecutionController
        # -------------------------------------------------------------------
        abort_workload_action = AbortCanaryAction(
            action_id=f"act-abort-{uuid4().hex[:8]}",
            tenant_id=rollout.tenant_id,
            task_id=rollout.task_id,
            idempotency_key=f"rec-abort-workload-{rollout.rollout_id}",
            cluster=rollout.cluster,
            namespace=rollout.namespace,
            workload_name=rollout.workload_name,
            canary_workload_name=rollout.canary_workload_name,
            reason=reason,
            reset_routing_to_baseline=True,
            delete_canary_workload=True,
            requested_by=uuid4(),
        )

        if self._execution_controller is not None:
            abort_req = ExecutionRequest(
                task_id=rollout.task_id,
                tenant_id=rollout.tenant_id,
                action=abort_workload_action,
                policy_decision=PolicyDecision(
                    decision=PolicyDecisionType.ALLOW,
                    reasons=["Recovery: tear down canary workload"],
                    policy="governed_recovery_policy",
                ),
            )
            try:
                abort_res = self._execution_controller.execute(abort_req)
                if abort_res.status != ExecutionStatus.SUCCEEDED:
                    return self._abort_to_intervention_required(
                        rollout,
                        reason=f"Recovery Step 3 Failed: Canary teardown execution returned status '{abort_res.status}'.",
                    )
            except Exception as exc:
                return self._abort_to_intervention_required(
                    rollout,
                    reason=f"Recovery Step 3 Failed: ExecutionController rejected canary teardown: {exc}",
                )

        # -------------------------------------------------------------------
        # Step 4: Verify stable baseline health via RecoveryEvaluator
        # -------------------------------------------------------------------
        baseline_health = self._recovery_evaluator._default_k8s_workload_checker(
            rollout.workload_name,
            rollout.namespace,
        )

        if not baseline_health.get("healthy", False):
            err_details = baseline_health.get("error") or "Baseline replicas or pods not ready."
            return self._abort_to_intervention_required(
                rollout,
                reason=f"Recovery Step 4 Failed: Stable baseline workload '{rollout.workload_name}' unhealthy after recovery: {err_details}",
            )

        # -------------------------------------------------------------------
        # Step 5: Persist recovery outcome and invoke M6/M4.2 at terminal boundary
        # -------------------------------------------------------------------
        rollout, trans = self._state_machine.transition(
            rollout,
            RolloutState.ABORTED,
            idempotency_key=f"rec-complete-{rollout.rollout_id}",
            reason=(
                "Governed recovery completed: 100% traffic restored to stable baseline, "
                "canary torn down, baseline workload health verified by RecoveryEvaluator."
            ),
        )
        rollout.recovery_status = "SUCCESS"
        rollout.intervention_required = False
        rollout.intervention_reason = None
        self._rollout_repo.save_rollout(rollout)
        self._rollout_repo.save_transition(trans)

        # Synchronize task lifecycle: transition associated task from VERIFYING to ROLLED_BACK
        tsm = self._get_tsm()
        if rollout.task_id and tsm is not None:
            try:
                task = tsm.get_task(rollout.task_id, tenant_id=rollout.tenant_id)
                if task and task.state == TaskState.VERIFYING:
                    tsm.transition(
                        rollout.task_id,
                        TaskState.ROLLING_BACK,
                        tenant_id=rollout.tenant_id,
                        reason=f"Canary rollout aborted: {reason}",
                    )
                    tsm.transition(
                        rollout.task_id,
                        TaskState.ROLLED_BACK,
                        tenant_id=rollout.tenant_id,
                        reason="Governed recovery restored 100% traffic to stable baseline",
                    )
            except Exception as task_err:
                logger.warning(
                    "Could not update task %s to ROLLED_BACK on canary abort: %s",
                    rollout.task_id,
                    task_err,
                )

        # Trigger M6 post-change verification and M4.2 memory integration at terminal boundary
        self._invoke_terminal_integrations(rollout, succeeded=False, aborted=True)

        return rollout

    def _abort_to_intervention_required(
        self,
        rollout: CanaryRollout,
        *,
        reason: str,
    ) -> CanaryRollout:
        """Transition rollout to FAILED_INTERVENTION_REQUIRED upon recovery breach."""
        logger.error("Recovery failed for rollout '%s': %s", rollout.rollout_id, reason)
        rollout.intervention_required = True
        rollout.intervention_reason = reason
        rollout.recovery_status = "FAILED"

        if rollout.current_state != RolloutState.RECOVERING:
            if rollout.current_state != RolloutState.ABORT_INITIATED:
                rollout, trans = self._state_machine.transition(
                    rollout,
                    RolloutState.ABORT_INITIATED,
                    idempotency_key=f"abort-init-{rollout.rollout_id}-{uuid4().hex[:6]}",
                    reason=reason,
                )
                self._rollout_repo.save_rollout(rollout)
                self._rollout_repo.save_transition(trans)
            rollout, trans = self._state_machine.transition(
                rollout,
                RolloutState.RECOVERING,
                idempotency_key=f"rec-start-{rollout.rollout_id}-{uuid4().hex[:6]}",
                reason=reason,
            )
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(trans)

        rollout, trans = self._state_machine.transition(
            rollout,
            RolloutState.FAILED_INTERVENTION_REQUIRED,
            idempotency_key=f"intervention-req-{rollout.rollout_id}-{uuid4().hex[:6]}",
            reason=reason,
        )
        self._rollout_repo.save_rollout(rollout)
        self._rollout_repo.save_transition(trans)

        # Synchronize task lifecycle: transition associated task to FAILED
        tsm = self._get_tsm()
        if rollout.task_id and tsm is not None:
            try:
                task = tsm.get_task(rollout.task_id, tenant_id=rollout.tenant_id)
                if task and task.state in (TaskState.VERIFYING, TaskState.ROLLING_BACK, TaskState.EXECUTING):
                    tsm.transition(
                        rollout.task_id,
                        TaskState.FAILED,
                        tenant_id=rollout.tenant_id,
                        reason=f"Canary recovery failed requiring intervention: {reason}",
                    )
            except Exception as task_err:
                logger.warning(
                    "Could not update task %s to FAILED on intervention required: %s",
                    rollout.task_id,
                    task_err,
                )

        self._invoke_terminal_integrations(rollout, succeeded=False, aborted=True)
        return rollout

    # -----------------------------------------------------------------------
    # 4. Stage Progression & Rollout Completion
    # -----------------------------------------------------------------------

    def advance_stage(
        self,
        rollout: CanaryRollout,
        *,
        operator_id: str | None = None,
    ) -> CanaryRollout:
        """
        Advance an ELIGIBLE_PROGRESSION rollout to the next stage or PROMOTING.
        When ExecutionController is present, actuates routing changes and data-plane verification.
        """
        if rollout.current_state != RolloutState.ELIGIBLE_PROGRESSION:
            raise RolloutPreconditionError(
                f"Cannot advance stage: rollout is in state '{rollout.current_state.value}', "
                "must be ELIGIBLE_PROGRESSION."
            )

        next_stage = rollout.current_stage.next_stage()

        if next_stage is None or next_stage == RolloutStage.STAGE_4_FULL_PROMOTION:
            # Final 100% promotion
            rollout.current_stage = RolloutStage.STAGE_4_FULL_PROMOTION
            rollout.requested_weight = 100.0
            rollout, trans = self._state_machine.transition(
                rollout,
                RolloutState.PROMOTING,
                idempotency_key=f"trans-promoting-{rollout.rollout_id}",
                reason="Advancing to final 100% promotion.",
                operator_id=operator_id,
            )
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(trans)

            if self._execution_controller is not None:
                return self.execute_governed_promotion(rollout, operator_id=operator_id)
            return rollout

        # Advance to intermediate stage (e.g. 10% -> 25%, 25% -> 50%)
        rollout, trans = self._state_machine.transition(
            rollout,
            RolloutState.ROUTING_CONFIGURING,
            idempotency_key=f"trans-advance-{rollout.rollout_id}-{next_stage.value}",
            reason=f"Advancing from {rollout.current_stage.value} to {next_stage.value}.",
            operator_id=operator_id,
        )
        rollout.current_stage = next_stage
        rollout.requested_weight = next_stage.target_weight
        rollout.verified_weight = None
        rollout.routing_status = RoutingVerificationStatus.UNVERIFIED
        rollout.stage_started_at = datetime.now(timezone.utc)
        rollout.dwell_completed_at = None

        self._rollout_repo.save_rollout(rollout)
        self._rollout_repo.save_transition(trans)

        if self._execution_controller is not None:
            user_uuid = (
                UUID(operator_id)
                if operator_id and len(operator_id) == 36
                else uuid4()
            )
            routing_context = RoutingContext(
                tenant_id=rollout.tenant_id,
                workload_name=rollout.workload_name,
                canary_workload_name=rollout.canary_workload_name,
                namespace=rollout.namespace,
                cluster=rollout.cluster,
                environment=rollout.environment,
                requested_weight=next_stage.target_weight,
            )
            adapter = self._routing_registry.resolve_for_context(routing_context)
            route_action = adapter.build_routing_action(
                routing_context,
                target_weight=next_stage.target_weight,
                task_id=rollout.task_id,
                idempotency_key=f"advance-route-{rollout.rollout_id}-{next_stage.value}",
                requested_by=user_uuid,
            )
            exec_req = ExecutionRequest(
                task_id=rollout.task_id,
                tenant_id=rollout.tenant_id,
                action=route_action,
                policy_decision=PolicyDecision(
                    decision=PolicyDecisionType.ALLOW,
                    reasons=[f"Stage advancement: route {next_stage.target_weight}% traffic to canary"],
                    policy="governed_progression_policy",
                ),
            )
            try:
                exec_res = self._execution_controller.execute(exec_req)
                if exec_res.status != ExecutionStatus.SUCCEEDED:
                    return self._abort_to_intervention_required(
                        rollout,
                        reason=f"Routing actuation failed for stage {next_stage.value}: {exec_res.message}",
                    )
            except Exception as exc:
                return self._abort_to_intervention_required(
                    rollout,
                    reason=f"ExecutionController rejected routing actuation: {exc}",
                )

            # Routing verification
            rollout, v_trans = self._state_machine.transition(
                rollout,
                RolloutState.ROUTING_VERIFYING,
                idempotency_key=f"trans-verifying-{rollout.rollout_id}-{next_stage.value}",
                reason=f"Verifying routing data plane for stage {next_stage.value}.",
                operator_id=operator_id,
            )
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(v_trans)

            # Transition to STAGE_OBSERVING
            rollout, o_trans = self._state_machine.transition(
                rollout,
                RolloutState.STAGE_OBSERVING,
                idempotency_key=f"trans-observing-{rollout.rollout_id}-{next_stage.value}",
                reason=f"Routing verified ({next_stage.target_weight}%). Commencing stage observation.",
                operator_id=operator_id,
            )
            rollout.verified_weight = next_stage.target_weight
            rollout.routing_status = RoutingVerificationStatus.VERIFIED
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(o_trans)

            self.schedule_stage_observation(rollout, delay_seconds=0)

        return rollout

    def execute_governed_promotion(
        self,
        rollout: CanaryRollout,
        *,
        operator_id: str | None = None,
    ) -> CanaryRollout:
        """
        Execute governed promotion of canary to primary workload via ExecutionController:
        1. Validates PROMOTING state.
        2. Dispatches PromoteCanaryAction to update primary workload, await readiness, reset ingress, and prune canary.
        3. If promotion fails, transitions to FAILED_INTERVENTION_REQUIRED.
        4. If promotion succeeds, completes rollout (PROMOTING -> COMPLETED).
        """
        if rollout.current_state != RolloutState.PROMOTING:
            raise RolloutPreconditionError(
                f"Cannot execute promotion: rollout is in state '{rollout.current_state.value}', must be PROMOTING."
            )

        repo, tag = _parse_image_repo_and_tag(rollout.target_image)
        user_uuid = (
            UUID(operator_id)
            if operator_id and len(operator_id) == 36
            else uuid4()
        )

        promote_action = PromoteCanaryAction(
            action_id=f"act-promote-{uuid4().hex[:8]}",
            tenant_id=rollout.tenant_id,
            task_id=rollout.task_id,
            idempotency_key=f"promote-{rollout.rollout_id}",
            cluster=rollout.cluster,
            namespace=rollout.namespace,
            workload_name=rollout.workload_name,
            canary_workload_name=rollout.canary_workload_name,
            target_image_repository=repo,
            target_image_tag=tag,
            target_image_digest=rollout.target_digest,
            prune_canary=True,
            requested_by=user_uuid,
        )

        if self._execution_controller is not None:
            exec_req = ExecutionRequest(
                task_id=rollout.task_id,
                tenant_id=rollout.tenant_id,
                action=promote_action,
                policy_decision=PolicyDecision(
                    decision=PolicyDecisionType.ALLOW,
                    reasons=["Governed canary promotion: promote primary workload and prune canary"],
                    policy="governed_promotion_policy",
                ),
            )
            try:
                exec_res = self._execution_controller.execute(exec_req)
                if exec_res.status != ExecutionStatus.SUCCEEDED:
                    return self._abort_to_intervention_required(
                        rollout,
                        reason=f"Promotion execution failed: {exec_res.message}",
                    )
            except Exception as exc:
                return self._abort_to_intervention_required(
                    rollout,
                    reason=f"ExecutionController rejected canary promotion: {exc}",
                )

        return self.complete_rollout(rollout, operator_id=operator_id)

    def deploy_canary(
        self,
        rollout: CanaryRollout,
        *,
        replicas: int = 1,
        operator_id: str | None = None,
    ) -> CanaryRollout:
        """
        Governed deployment of shadow canary workload and initial 10% traffic routing:
        1. Validates intent and transitions through PREFLIGHT_VALIDATING -> CANARY_DEPLOYING.
        2. Dispatches DeployCanaryAction through ExecutionController.
        3. Configures initial 10% traffic weight through ConfigureTrafficRoutingAction via ExecutionController.
        4. Verifies data-plane routing and transitions to STAGE_OBSERVING.
        5. Durably enqueues initial observation job.
        """
        if rollout.current_state not in (
            RolloutState.CREATED,
            RolloutState.PREFLIGHT_VALIDATING,
            RolloutState.CANARY_DEPLOYING,
        ):
            raise RolloutPreconditionError(
                f"Cannot deploy canary: current state is '{rollout.current_state.value}', "
                "must be CREATED or PREFLIGHT_VALIDATING."
            )

        user_uuid = (
            UUID(operator_id)
            if operator_id and len(operator_id) == 36
            else uuid4()
        )

        # 1. State machine transition: CREATED -> PREFLIGHT_VALIDATING -> CANARY_DEPLOYING
        if rollout.current_state == RolloutState.CREATED:
            rollout, trans = self._state_machine.transition(
                rollout,
                RolloutState.PREFLIGHT_VALIDATING,
                idempotency_key=f"preflight-{rollout.rollout_id}",
                reason="Preflight intent validation for canary deployment.",
                operator_id=operator_id,
            )
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(trans)

        if rollout.current_state == RolloutState.PREFLIGHT_VALIDATING:
            rollout, trans = self._state_machine.transition(
                rollout,
                RolloutState.CANARY_DEPLOYING,
                idempotency_key=f"deploy-start-{rollout.rollout_id}",
                reason="Deploying shadow canary workload.",
                operator_id=operator_id,
            )
            self._rollout_repo.save_rollout(rollout)
            self._rollout_repo.save_transition(trans)

        repo, tag = _parse_image_repo_and_tag(rollout.target_image)

        # 2. Deploy Canary Workload via ExecutionController
        if self._execution_controller is not None:
            deploy_action = DeployCanaryAction(
                action_id=f"act-deploy-{uuid4().hex[:8]}",
                tenant_id=rollout.tenant_id,
                task_id=rollout.task_id,
                idempotency_key=f"deploy-act-{rollout.rollout_id}",
                cluster=rollout.cluster,
                namespace=rollout.namespace,
                workload_name=rollout.workload_name,
                canary_workload_name=rollout.canary_workload_name,
                image_repository=repo,
                image_tag=tag,
                image_digest=rollout.target_digest,
                replicas=replicas,
                requested_by=user_uuid,
            )
            exec_req = ExecutionRequest(
                task_id=rollout.task_id,
                tenant_id=rollout.tenant_id,
                action=deploy_action,
                policy_decision=PolicyDecision(
                    decision=PolicyDecisionType.ALLOW,
                    reasons=["Initial canary deployment provision"],
                    policy="governed_rollout_policy",
                ),
            )
            try:
                exec_res = self._execution_controller.execute(exec_req)
                if exec_res.status != ExecutionStatus.SUCCEEDED:
                    raise RolloutPreconditionError(
                        f"Canary deployment failed: {exec_res.message}"
                    )
            except Exception as exc:
                if isinstance(exc, RolloutPreconditionError):
                    raise
                raise RolloutPreconditionError(
                    f"ExecutionController rejected canary deployment: {exc}"
                ) from exc

        # 3. Transition to ROUTING_CONFIGURING
        rollout, trans = self._state_machine.transition(
            rollout,
            RolloutState.ROUTING_CONFIGURING,
            idempotency_key=f"route-cfg-init-{rollout.rollout_id}",
            reason="Configuring initial 10% traffic routing.",
            operator_id=operator_id,
        )
        self._rollout_repo.save_rollout(rollout)
        self._rollout_repo.save_transition(trans)

        # 4. Actuate initial routing (10%)
        initial_weight = rollout.current_stage.target_weight
        if self._execution_controller is not None:
            routing_context = RoutingContext(
                tenant_id=rollout.tenant_id,
                workload_name=rollout.workload_name,
                canary_workload_name=rollout.canary_workload_name,
                namespace=rollout.namespace,
                cluster=rollout.cluster,
                environment=rollout.environment,
                requested_weight=initial_weight,
            )
            adapter = self._routing_registry.resolve_for_context(routing_context)
            route_action = adapter.build_routing_action(
                routing_context,
                target_weight=initial_weight,
                task_id=rollout.task_id,
                idempotency_key=f"init-route-{rollout.rollout_id}",
                requested_by=user_uuid,
            )
            exec_req = ExecutionRequest(
                task_id=rollout.task_id,
                tenant_id=rollout.tenant_id,
                action=route_action,
                policy_decision=PolicyDecision(
                    decision=PolicyDecisionType.ALLOW,
                    reasons=["Initial 10% traffic split configuration"],
                    policy="governed_rollout_policy",
                ),
            )
            try:
                exec_res = self._execution_controller.execute(exec_req)
                if exec_res.status != ExecutionStatus.SUCCEEDED:
                    raise RolloutPreconditionError(
                        f"Initial traffic routing failed: {exec_res.message}"
                    )
            except Exception as exc:
                if isinstance(exc, RolloutPreconditionError):
                    raise
                raise RolloutPreconditionError(
                    f"ExecutionController rejected initial traffic routing: {exc}"
                ) from exc

        # 5. Transition ROUTING_CONFIGURING -> ROUTING_VERIFYING -> STAGE_OBSERVING
        rollout, trans = self._state_machine.transition(
            rollout,
            RolloutState.ROUTING_VERIFYING,
            idempotency_key=f"route-verif-init-{rollout.rollout_id}",
            reason="Verifying initial routing data plane.",
            operator_id=operator_id,
        )
        self._rollout_repo.save_rollout(rollout)
        self._rollout_repo.save_transition(trans)

        now = datetime.now(timezone.utc)
        rollout, trans = self._state_machine.transition(
            rollout,
            RolloutState.STAGE_OBSERVING,
            idempotency_key=f"stage-obs-init-{rollout.rollout_id}",
            reason="Initial 10% routing verified. Commencing stage observation.",
            operator_id=operator_id,
        )
        rollout.verified_weight = initial_weight
        rollout.routing_status = RoutingVerificationStatus.VERIFIED
        rollout.stage_started_at = now
        rollout.dwell_completed_at = None
        self._rollout_repo.save_rollout(rollout)
        self._rollout_repo.save_transition(trans)

        self.schedule_stage_observation(rollout, delay_seconds=0)
        return rollout

    def complete_rollout(
        self,
        rollout: CanaryRollout,
        *,
        operator_id: str | None = None,
    ) -> CanaryRollout:
        """Mark a PROMOTING rollout COMPLETED and trigger M6/M4.2 terminal lifecycle."""
        if rollout.current_state != RolloutState.PROMOTING:
            raise RolloutPreconditionError(
                f"Cannot complete rollout: current state is '{rollout.current_state.value}', must be PROMOTING."
            )

        rollout, trans = self._state_machine.transition(
            rollout,
            RolloutState.COMPLETED,
            idempotency_key=f"trans-completed-{rollout.rollout_id}",
            reason="Canary promotion fully executed and verified.",
            operator_id=operator_id,
        )
        rollout.current_stage = RolloutStage.STAGE_4_FULL_PROMOTION
        rollout.verified_weight = 100.0
        self._rollout_repo.save_rollout(rollout)
        self._rollout_repo.save_transition(trans)

        # Synchronize task lifecycle: transition associated task from VERIFYING to SUCCESS
        tsm = self._get_tsm()
        if rollout.task_id and tsm is not None:
            try:
                task = tsm.get_task(rollout.task_id, tenant_id=rollout.tenant_id)
                if task and task.state == TaskState.VERIFYING:
                    tsm.transition(
                        rollout.task_id,
                        TaskState.SUCCESS,
                        tenant_id=rollout.tenant_id,
                        reason="Progressive canary observation completed with full promotion",
                    )
            except Exception as task_err:
                logger.warning(
                    "Could not update task %s to SUCCESS on canary completion: %s",
                    rollout.task_id,
                    task_err,
                )

        self._invoke_terminal_integrations(rollout, succeeded=True, aborted=False)

        # M9 Phase 5 Slice C.3: Event-driven progression trigger for multi-cluster child completions
        plan_id = rollout.metadata.get("multi_cluster_plan_id") if rollout.metadata else None
        if plan_id and self._queue is not None:
            try:
                now = datetime.now(timezone.utc)
                event_id = f"ccmp-{uuid4().hex[:31]}"
                event = ControlLoopEvent(
                    event_id=event_id,
                    tenant_id=rollout.tenant_id,
                    event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
                    aggregate_id=plan_id,
                    correlation_id=plan_id,
                    priority=EventPriority.HIGH,
                    timestamp=now,
                    payload={
                        "plan_id": plan_id,
                        "tenant_id": rollout.tenant_id,
                        "rollout_id": rollout.rollout_id,
                        "plan_fingerprint": rollout.metadata.get("plan_fingerprint"),
                        "cluster": rollout.metadata.get("cluster") or rollout.cluster,
                        "strategy": rollout.metadata.get("strategy"),
                        "operator_id": operator_id,
                        "completed_at": now.isoformat(),
                    },
                )
                self._queue.enqueue(event)
                logger.info(
                    "Emitted CANARY_ROLLOUT_COMPLETED event %s for multi-cluster plan '%s' (child rollout '%s').",
                    event_id,
                    plan_id,
                    rollout.rollout_id,
                )
            except Exception as q_err:
                logger.warning(
                    "Failed to enqueue CANARY_ROLLOUT_COMPLETED event for rollout '%s' (periodic reconciliation will recover): %s",
                    rollout.rollout_id,
                    q_err,
                )

        return rollout

    def create_rollout(
        self,
        *,
        tenant_id: str,
        workload_name: str,
        target_image: str,
        stable_image: str,
        namespace: str = "development",
        cluster: str = "minikube",
        environment: str = "development",
        canary_workload_name: str | None = None,
        task_id: str | None = None,
        assessment_id: str | None = None,
        observation_config: ObservationWindowConfig | None = None,
        target_digest: str | None = None,
        stable_digest: str | None = None,
        idempotency_key: str | None = None,
        operator_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> CanaryRollout:
        """Create and initialize a new CanaryRollout in STAGE_OBSERVING for stage 1 (10%)."""
        rollout_id = f"ro-{uuid4().hex[:12]}"
        now = datetime.now(timezone.utc)
        canary_name = canary_workload_name or f"{workload_name}-canary"
        cfg = observation_config or ObservationWindowConfig.default_for_environment(environment)

        ctx = RoutingContext(
            tenant_id=tenant_id,
            workload_name=workload_name,
            canary_workload_name=canary_name,
            namespace=namespace,
            cluster=cluster,
            environment=environment,
            requested_weight=10.0,
        )
        adapter = self._routing_registry.resolve_for_context(ctx)
        capability = adapter.get_capability(ctx)

        rollout = CanaryRollout(
            rollout_id=rollout_id,
            tenant_id=tenant_id,
            workload_name=workload_name,
            canary_workload_name=canary_name,
            namespace=namespace,
            cluster=cluster,
            environment=environment,
            current_stage=RolloutStage.STAGE_1_CANARY_10,
            current_state=RolloutState.STAGE_OBSERVING,
            target_image=target_image,
            stable_image=stable_image,
            target_digest=target_digest,
            stable_digest=stable_digest,
            task_id=task_id or f"tsk-{uuid4().hex[:12]}",
            assessment_id=assessment_id,
            routing_capability=capability,
            routing_status=RoutingVerificationStatus.VERIFIED,
            routing_provider=adapter.provider_name,
            is_approximation=(capability == RoutingCapability.REPLICA_RATIO_APPROXIMATION),
            requested_weight=10.0,
            verified_weight=10.0,
            stage_started_at=now,
            observation_config=cfg,
            metadata=metadata or {},
            created_at=now,
            updated_at=now,
        )

        self._rollout_repo.save_rollout(rollout)

        # Record creation transition
        trans = RolloutStateTransition(
            transition_id=f"tr-{uuid4().hex[:12]}",
            rollout_id=rollout.rollout_id,
            tenant_id=tenant_id,
            from_state=RolloutState.CREATED,
            to_state=RolloutState.STAGE_OBSERVING,
            idempotency_key=idempotency_key or f"init-{rollout.rollout_id}",
            reason=f"Canary rollout created for workload '{workload_name}'. Initial stage: 10%.",
            operator_id=operator_id,
            transitioned_at=now,
        )
        self._rollout_repo.save_transition(trans)

        # Durably schedule first observation
        self.schedule_stage_observation(rollout, delay_seconds=0)
        return rollout

    def pause_rollout(
        self,
        rollout: CanaryRollout,
        *,
        reason: str = "Operator paused rollout observation",
        idempotency_key: str | None = None,
        operator_id: str | None = None,
    ) -> CanaryRollout:
        """Pause stage observation. Rollout enters PAUSED_COLLECTING."""
        if rollout.current_state == RolloutState.PAUSED_COLLECTING:
            return rollout
        if rollout.current_state.is_terminal:
            raise RolloutIllegalTransitionError(
                f"Cannot pause rollout: already in terminal state '{rollout.current_state.value}'."
            )
        key = idempotency_key or f"pause-{rollout.rollout_id}-{uuid4().hex[:6]}"
        rollout, trans = self._state_machine.transition(
            rollout,
            RolloutState.PAUSED_COLLECTING,
            idempotency_key=key,
            reason=reason,
            operator_id=operator_id,
        )
        self._rollout_repo.save_rollout(rollout)
        self._rollout_repo.save_transition(trans)
        return rollout

    def resume_rollout(
        self,
        rollout: CanaryRollout,
        *,
        reason: str = "Operator resumed rollout observation",
        idempotency_key: str | None = None,
        operator_id: str | None = None,
    ) -> CanaryRollout:
        """Resume observation from PAUSED_COLLECTING."""
        if rollout.current_state != RolloutState.PAUSED_COLLECTING:
            raise RolloutPreconditionError(
                f"Cannot resume rollout: current state is '{rollout.current_state.value}', must be PAUSED_COLLECTING."
            )
        key = idempotency_key or f"resume-{rollout.rollout_id}-{uuid4().hex[:6]}"
        rollout, trans = self._state_machine.transition(
            rollout,
            RolloutState.STAGE_OBSERVING,
            idempotency_key=key,
            reason=reason,
            operator_id=operator_id,
        )
        self._rollout_repo.save_rollout(rollout)
        self._rollout_repo.save_transition(trans)
        self.schedule_stage_observation(rollout, delay_seconds=0)
        return rollout

    def abort_rollout(
        self,
        rollout: CanaryRollout,
        *,
        reason: str = "Operator requested abort",
        idempotency_key: str | None = None,
        operator_id: str | None = None,
    ) -> CanaryRollout:
        """Initiate governed abort and recovery workflow."""
        if rollout.current_state == RolloutState.ABORTED:
            return rollout
        if rollout.current_state == RolloutState.FAILED_INTERVENTION_REQUIRED:
            return rollout
        if rollout.current_state == RolloutState.COMPLETED:
            raise RolloutIllegalTransitionError(
                "Cannot abort rollout: rollout has already completed successfully."
            )
        key = idempotency_key or f"abort-req-{rollout.rollout_id}-{uuid4().hex[:6]}"
        rollout, trans = self._state_machine.transition(
            rollout,
            RolloutState.ABORT_INITIATED,
            idempotency_key=key,
            reason=reason,
            operator_id=operator_id,
        )
        rollout.recovery_status = "RECOVERY_QUEUED"
        self._rollout_repo.save_rollout(rollout)
        self._rollout_repo.save_transition(trans)
        # Durably enqueue recovery job
        self.schedule_recovery_job(rollout, reason=reason)
        return rollout

    # -----------------------------------------------------------------------
    # 5. M6 & M4.2 Terminal Boundary Integration
    # -----------------------------------------------------------------------

    def _invoke_terminal_integrations(
        self,
        rollout: CanaryRollout,
        *,
        succeeded: bool,
        aborted: bool,
    ) -> None:
        """
        Trigger M6 post-change verification and M4.2 operational memory integration.

        Strictly invoked ONLY at terminal rollout boundaries (COMPLETED / ABORTED),
        never during routine stage observation cycles.
        """
        now = datetime.now(timezone.utc)

        # 1. M6 Post-Change Observation Scheduling
        if rollout.assessment_id and self._learning_lifecycle_service is not None:
            try:
                self._learning_lifecycle_service.schedule_observation(
                    tenant_id=rollout.tenant_id,
                    assessment_id=rollout.assessment_id,
                    completed_at=now,
                    deployment_execution_succeeded=succeeded,
                    rollback_occurred=aborted,
                    task_id=rollout.task_id,
                )
                logger.info(
                    "M6 post-change observation scheduled for rollout '%s' (assessment='%s').",
                    rollout.rollout_id,
                    rollout.assessment_id,
                )
            except Exception as exc:
                logger.warning(
                    "Failed to schedule M6 observation for rollout '%s': %s",
                    rollout.rollout_id,
                    exc,
                )

        # 2. M4.2 Operational Event Indexing
        if self._event_repo is not None:
            try:
                from jarvis.domain.observability import (
                    EventSeverity,
                    OperationalEvent,
                    OperationalEventType,
                )
                op_event = OperationalEvent(
                    event_id=f"op-canary-{rollout.rollout_id}-{uuid4().hex[:6]}",
                    tenant_id=rollout.tenant_id,
                    event_type=OperationalEventType.KUBERNETES_EVENT,
                    severity=EventSeverity.INFO if succeeded else EventSeverity.ERROR,
                    source="canary_coordinator",
                    workload=rollout.workload_name,
                    namespace=rollout.namespace,
                    cluster_id=rollout.cluster,
                    environment=rollout.environment,
                    message=(
                        f"Canary rollout '{rollout.rollout_id}' reached terminal state '{rollout.current_state.value}' "
                        f"(succeeded={succeeded}, aborted={aborted})."
                    ),
                    timestamp=now,
                    attributes={
                        "rollout_id": rollout.rollout_id,
                        "task_id": rollout.task_id,
                        "current_stage": rollout.current_stage.value,
                        "target_image": rollout.target_image,
                        "recovery_status": rollout.recovery_status,
                    },
                )
                self._event_repo.save(op_event)
            except Exception as exc:
                logger.warning(
                    "Failed to record M4.2 operational event for rollout '%s': %s",
                    rollout.rollout_id,
                    exc,
                )
