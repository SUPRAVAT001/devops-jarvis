"""
Closed-Loop Self-Healing Service for DevOps Jarvis (M2 Phase 5).

Coordinates post-remediation observation, deterministic recovery evaluation,
recurrence detection, loop and flapping protection, autonomous re-remediation,
and escalation.
"""

from datetime import datetime, timedelta, timezone
import logging
from typing import Any

from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.recovery import (
    RecoveryEvaluationResult,
    RecoveryObservation,
    RecoverySignalType,
    RecoveryStatus,
    compute_recurrence_fingerprint,
)
from jarvis.domain.task import TaskState
from jarvis.rca.repository import PostgresRCARepository
from jarvis.recovery.autonomous_policy import AutonomousExecutionPolicy
from jarvis.recovery.config import RecoveryConfig, get_recovery_config
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.recovery.loop_protection import RemediationLoopProtection
from jarvis.recovery.repository import PostgresRecoveryRepository
from jarvis.remediation.exceptions import IncidentNotFoundError

logger = logging.getLogger(__name__)


class SelfHealingService:
    """
    Orchestrates closed-loop self-healing and recovery verification.

    CORE INVARIANT:
    Remediation SUCCESS != Incident RESOLVED.
    An incident remains OPEN or OBSERVING_RECOVERY until independent post-remediation
    telemetry confirms sustained recovery across the entire observation window.
    """

    def __init__(
        self,
        recovery_repo: PostgresRecoveryRepository | None = None,
        incident_repo: PostgresIncidentRepository | None = None,
        rca_repo: PostgresRCARepository | None = None,
        evaluator: RecoveryEvaluator | None = None,
        loop_protection: RemediationLoopProtection | None = None,
        autonomous_policy: AutonomousExecutionPolicy | None = None,
        remediation_service: Any = None,
        config: RecoveryConfig | None = None,
        task_state_machine: Any = None,
    ) -> None:
        self._recovery_repo = recovery_repo or PostgresRecoveryRepository()
        self._incident_repo = incident_repo or PostgresIncidentRepository()
        self._rca_repo = rca_repo or PostgresRCARepository()
        self._evaluator = evaluator or RecoveryEvaluator()
        self._loop_protection = loop_protection or RemediationLoopProtection()
        self._autonomous_policy = autonomous_policy or AutonomousExecutionPolicy()
        self._remediation_service = remediation_service
        self._config = config or get_recovery_config()
        self._task_state_machine = task_state_machine

    @property
    def _tsm(self) -> Any:
        if self._task_state_machine is not None:
            return self._task_state_machine
        try:
            from jarvis.api.dependencies import get_task_state_machine
            return get_task_state_machine()
        except Exception:
            return None

    def set_remediation_service(self, remediation_service: Any) -> None:
        """Inject remediation service to avoid circular initialization dependencies."""
        self._remediation_service = remediation_service

    def start_observation(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        proposal_id: str,
        task_id: str,
        observation_window_seconds: int | None = None,
        max_attempts: int | None = None,
        cooldown_seconds: int | None = None,
        fault_category: str | None = None,
        trigger_signature: str | None = None,
    ) -> RecoveryObservation:
        """
        Initiate or advance post-remediation observation for an incident.

        Transitions incident status to OBSERVING_RECOVERY and persists observation state.
        """
        incident = self._incident_repo.get_by_id(incident_id, tenant_id=tenant_id)
        if not incident:
            raise IncidentNotFoundError(f"Incident '{incident_id}' not found for tenant '{tenant_id}'.")

        window_secs = (
            observation_window_seconds
            if observation_window_seconds is not None
            else self._config.observation_window_seconds
        )
        max_att = max_attempts if max_attempts is not None else self._config.max_remediation_attempts
        cooldown_secs = (
            cooldown_seconds if cooldown_seconds is not None else self._config.cooldown_seconds
        )

        now = datetime.now(timezone.utc)
        deadline = now + timedelta(seconds=window_secs)

        # Baseline evidence snapshot
        baseline_evidence = [
            ev.model_dump(mode="json") if hasattr(ev, "model_dump") else dict(ev)
            for ev in incident.evidence
        ]

        # Extract trigger signature if not provided
        if not trigger_signature and incident.evidence:
            first_msg = incident.evidence[0].message
            trigger_signature = first_msg[:60] if first_msg else None

        fingerprint = compute_recurrence_fingerprint(
            tenant_id=tenant_id,
            environment=incident.environment,
            namespace=incident.namespace,
            service=incident.service,
            workload=incident.workload,
            fault_category=fault_category,
            trigger_signature=trigger_signature,
        )

        expected_signals = [
            RecoverySignalType.WORKLOAD_READY.value,
            RecoverySignalType.PODS_HEALTHY.value,
            RecoverySignalType.NO_RESTART_INCREMENT.value,
            RecoverySignalType.NO_ERROR_LOGS.value,
            RecoverySignalType.NO_FAULT_SIGNATURE.value,
        ]

        # Check if an existing observation exists
        existing = self._recovery_repo.get_by_incident_id(incident_id, tenant_id=tenant_id)
        if existing:
            # If in terminal state (recovered or escalated), reset attempt for new cycle
            new_attempt = 1 if existing.status in (RecoveryStatus.RECOVERED, RecoveryStatus.ESCALATED) else existing.attempt_number
            observation = RecoveryObservation(
                observation_id=existing.observation_id,
                incident_id=incident_id,
                tenant_id=tenant_id,
                proposal_id=proposal_id,
                task_id=task_id,
                status=RecoveryStatus.OBSERVING,
                attempt_number=new_attempt,
                max_attempts=max_att,
                observation_window_seconds=window_secs,
                cooldown_seconds=cooldown_secs,
                started_at=now,
                deadline=deadline,
                cooldown_deadline=None,
                recurrence_fingerprint=fingerprint,
                expected_recovery_signals=expected_signals,
                baseline_evidence=baseline_evidence,
                post_remediation_evidence=[],
                metadata=existing.metadata,
            )
        else:
            observation = RecoveryObservation(
                incident_id=incident_id,
                tenant_id=tenant_id,
                proposal_id=proposal_id,
                task_id=task_id,
                status=RecoveryStatus.OBSERVING,
                attempt_number=1,
                max_attempts=max_att,
                observation_window_seconds=window_secs,
                cooldown_seconds=cooldown_secs,
                started_at=now,
                deadline=deadline,
                cooldown_deadline=None,
                recurrence_fingerprint=fingerprint,
                expected_recovery_signals=expected_signals,
                baseline_evidence=baseline_evidence,
                post_remediation_evidence=[],
            )

        saved = self._recovery_repo.save(observation)

        # Transition incident status to OBSERVING_RECOVERY
        incident.status = IncidentStatus.OBSERVING_RECOVERY
        inc_meta = dict(incident.metadata)
        inc_meta["recovery"] = {
            "observation_id": saved.observation_id,
            "status": saved.status.value,
            "attempt_number": saved.attempt_number,
            "max_attempts": saved.max_attempts,
            "started_at": saved.started_at.isoformat(),
            "deadline": saved.deadline.isoformat(),
            "observation_window_seconds": saved.observation_window_seconds,
            "recurrence_fingerprint": saved.recurrence_fingerprint,
        }
        incident.metadata = inc_meta
        self._incident_repo.update(incident)

        logger.info(
            "RECOVERY_OBSERVATION_STARTED: incident=%s tenant=%s proposal=%s task=%s deadline=%s",
            incident_id,
            tenant_id,
            proposal_id,
            task_id,
            deadline.isoformat(),
        )

        return saved

    def evaluate_incident_recovery(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        current_time: datetime | None = None,
    ) -> tuple[RecoveryObservation, RecoveryEvaluationResult]:
        """
        Run deterministic recovery evaluation for an incident under observation.
        """
        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

        # Verify incident belongs to tenant
        incident = self._incident_repo.get_by_id(incident_id, tenant_id=tenant_id)
        if not incident:
            raise IncidentNotFoundError(f"Incident '{incident_id}' not found.")

        # Lock observation row for concurrency safety
        observation = self._recovery_repo.get_by_incident_id(incident_id, tenant_id=tenant_id, for_update=True)
        if not observation:
            raise IncidentNotFoundError(f"No active recovery observation found for incident '{incident_id}'.")

        # Idempotency: if already terminal, return existing state
        if observation.status in (RecoveryStatus.RECOVERED, RecoveryStatus.ESCALATED):
            cached_result = RecoveryEvaluationResult(
                observation_id=observation.observation_id,
                incident_id=observation.incident_id,
                tenant_id=observation.tenant_id,
                status=observation.status,
                elapsed_seconds=max(0.0, (now - observation.started_at).total_seconds()),
                remaining_seconds=0.0,
                is_window_elapsed=True,
                is_recovered=(observation.status == RecoveryStatus.RECOVERED),
                is_recurrence=False,
                is_escalated=(observation.status == RecoveryStatus.ESCALATED),
                signals_verified=observation.expected_recovery_signals if observation.status == RecoveryStatus.RECOVERED else [],
                signals_failed=[] if observation.status == RecoveryStatus.RECOVERED else ["recovery_failed"],
                summary=observation.evaluation_summary or f"Incident is in terminal state '{observation.status.value}'.",
                evaluated_at=now,
            )
            return observation, cached_result


        # Run deterministic evaluation pass
        eval_result = self._evaluator.evaluate(observation, incident, current_time=now)

        # Handle Outcomes:
        if eval_result.status == RecoveryStatus.RECOVERED:
            # 1. SUSTAINED RECOVERY CONFIRMED
            updated_obs = self._recovery_repo.update_evaluation(
                observation.observation_id,
                tenant_id=tenant_id,
                status=RecoveryStatus.RECOVERED,
                summary=eval_result.summary,
                signals_verified=eval_result.signals_verified,
                signals_failed=eval_result.signals_failed,
            )

            # Mark incident RESOLVED
            incident.status = IncidentStatus.RESOLVED
            incident.resolved_at = now
            inc_meta = dict(incident.metadata)
            if "recovery" in inc_meta:
                inc_meta["recovery"]["status"] = RecoveryStatus.RECOVERED.value
                inc_meta["recovery"]["resolved_at"] = now.isoformat()
                inc_meta["recovery"]["summary"] = eval_result.summary
            incident.metadata = inc_meta
            self._incident_repo.update(incident)

            # Mark associated task SUCCESS if under observation
            if observation.task_id and self._tsm is not None:
                try:
                    task = self._tsm.get_task(observation.task_id, tenant_id=tenant_id)
                    if task and task.state == TaskState.VERIFYING:
                        self._tsm.transition(
                            observation.task_id,
                            TaskState.SUCCESS,
                            tenant_id=tenant_id,
                            reason="Background SRE observation confirmed sustained recovery",
                        )
                except Exception as task_err:
                    logger.warning(
                        "Could not update task %s to SUCCESS on recovery: %s",
                        observation.task_id,
                        task_err,
                    )

            # M4 Phase 2: Record timeline, outcomes, and finalize organizational learning record
            try:
                from jarvis.domain.memory import IncidentTimelineEventType
                from jarvis.memory.learning import get_post_incident_learning_service
                from jarvis.memory.outcomes import get_remediation_outcome_service
                from jarvis.memory.timeline import get_timeline_service

                elapsed = max(0.0, (now - observation.started_at).total_seconds())

                # 1. Update outcome record
                outcomes_svc = get_remediation_outcome_service()
                outcomes_svc.record_verification_result(
                    tenant_id=tenant_id,
                    proposal_id=observation.proposal_id,
                    verification_status="RECOVERED",
                    verification_result={"signals_verified": eval_result.signals_verified},
                    rollback_occurred=False,
                    recovery_duration_seconds=elapsed,
                )

                # 2. Record timeline resolution event
                timeline = get_timeline_service()
                timeline.record_event(
                    tenant_id=tenant_id,
                    incident_id=incident_id,
                    event_type=IncidentTimelineEventType.INCIDENT_RESOLVED,
                    source="self_healing_service",
                    task_id=observation.task_id,
                    proposal_id=observation.proposal_id,
                    payload={
                        "recovery_status": "RECOVERED",
                        "recovery_duration_seconds": elapsed,
                        "summary": eval_result.summary,
                    },
                )

                # 3. Finalize post-incident learning record
                latest_rca = self._rca_repo.get_latest_for_incident(tenant_id, incident_id)
                learning_svc = get_post_incident_learning_service()
                learning_svc.finalize_learning_record(
                    incident=incident,
                    rca_analysis=latest_rca,
                    recovery_duration_seconds=elapsed,
                )
            except Exception as _mem_exc:
                logger.warning("Could not finalize organizational memory on resolution: %s", _mem_exc)

            logger.info("INCIDENT_RESOLVED_AFTER_SUSTAINED_RECOVERY: incident=%s tenant=%s", incident_id, tenant_id)
            return updated_obs or observation, eval_result

        elif eval_result.status in (RecoveryStatus.RECURRENCE_DETECTED, RecoveryStatus.STILL_FAILING):
            # 2. FAILURE OR RECURRENCE DETECTED
            can_attempt, reason = self._loop_protection.can_attempt_remediation(observation, current_time=now)

            if not can_attempt:
                # Flapping protection triggered: escalate immediately
                escalation_reason = reason
                updated_obs = self._recovery_repo.update_evaluation(
                    observation.observation_id,
                    tenant_id=tenant_id,
                    status=RecoveryStatus.ESCALATED,
                    summary=eval_result.summary,
                    signals_verified=eval_result.signals_verified,
                    signals_failed=eval_result.signals_failed,
                    escalation_reason=escalation_reason,
                )

                incident.status = IncidentStatus.ESCALATED
                inc_meta = dict(incident.metadata)
                if "recovery" in inc_meta:
                    inc_meta["recovery"]["status"] = RecoveryStatus.ESCALATED.value
                    inc_meta["recovery"]["escalation_reason"] = escalation_reason
                    inc_meta["recovery"]["escalated_at"] = now.isoformat()
                incident.metadata = inc_meta
                self._incident_repo.update(incident)

                # Mark associated task FAILED if under observation
                if observation.task_id and self._tsm is not None:
                    try:
                        task = self._tsm.get_task(observation.task_id, tenant_id=tenant_id)
                        if task and task.state == TaskState.VERIFYING:
                            self._tsm.transition(
                                observation.task_id,
                                TaskState.FAILED,
                                tenant_id=tenant_id,
                                reason=f"Background SRE observation escalated: {escalation_reason}",
                            )
                    except Exception as task_err:
                        logger.warning(
                            "Could not update task %s to FAILED on escalation: %s",
                            observation.task_id,
                            task_err,
                        )

                eval_result.is_escalated = True
                eval_result.status = RecoveryStatus.ESCALATED
                eval_result.summary = f"Escalated: {escalation_reason}"

                logger.warning(
                    "INCIDENT_ESCALATED: incident=%s tenant=%s reason=%s",
                    incident_id,
                    tenant_id,
                    escalation_reason,
                )
                return updated_obs or observation, eval_result

            else:
                # Next attempt permitted: advance attempt and apply cooldown
                next_attempt = observation.attempt_number + 1
                cooldown_deadline = self._loop_protection.calculate_cooldown_deadline(observation, current_time=now)

                updated_obs = self._recovery_repo.update_evaluation(
                    observation.observation_id,
                    tenant_id=tenant_id,
                    status=eval_result.status,
                    summary=eval_result.summary,
                    signals_verified=eval_result.signals_verified,
                    signals_failed=eval_result.signals_failed,
                )

                return updated_obs or observation, eval_result

        else:
            # 3. RECOVERING (OBSERVATION ACTIVE) OR INSUFFICIENT EVIDENCE
            updated_obs = self._recovery_repo.update_evaluation(
                observation.observation_id,
                tenant_id=tenant_id,
                status=eval_result.status,
                summary=eval_result.summary,
                signals_verified=eval_result.signals_verified,
                signals_failed=eval_result.signals_failed,
            )
            return updated_obs or observation, eval_result

    def get_observation(self, *, tenant_id: str, incident_id: str) -> RecoveryObservation | None:
        """Fetch the durable recovery observation for an incident."""
        return self._recovery_repo.get_by_incident_id(incident_id, tenant_id=tenant_id)

    def get_recovery_status(self, *, tenant_id: str, incident_id: str) -> dict[str, Any]:
        """Fetch recovery status, signals, and observation metrics for an incident."""
        obs = self._recovery_repo.get_by_incident_id(incident_id, tenant_id=tenant_id)
        if not obs:
            return {"active": False, "status": "none"}

        now = datetime.now(timezone.utc)
        elapsed = max(0.0, (now - obs.started_at).total_seconds())
        remaining = max(0.0, (obs.deadline - now).total_seconds())

        return {
            "active": obs.status in (RecoveryStatus.OBSERVING, RecoveryStatus.RECOVERING),
            "observation_id": obs.observation_id,
            "incident_id": obs.incident_id,
            "tenant_id": obs.tenant_id,
            "status": obs.status.value,
            "attempt_number": obs.attempt_number,
            "max_attempts": obs.max_attempts,
            "observation_window_seconds": obs.observation_window_seconds,
            "elapsed_seconds": int(elapsed),
            "remaining_seconds": int(remaining),
            "is_window_elapsed": now >= obs.deadline,
            "recurrence_fingerprint": obs.recurrence_fingerprint,
            "expected_signals": obs.expected_recovery_signals,
            "signals_verified": obs.metadata.get("signals_verified", []),
            "signals_failed": obs.metadata.get("signals_failed", []),
            "evaluation_summary": obs.evaluation_summary,
            "escalation_reason": obs.escalation_reason,
            "started_at": obs.started_at.isoformat(),
            "deadline": obs.deadline.isoformat(),
            "cooldown_deadline": obs.cooldown_deadline.isoformat() if obs.cooldown_deadline else None,
            "last_evaluated_at": obs.last_evaluated_at.isoformat() if obs.last_evaluated_at else None,
        }

    def get_escalation_status(self, *, tenant_id: str, incident_id: str) -> dict[str, Any]:
        """Fetch escalation status and audit trail for an incident."""
        incident = self._incident_repo.get_by_id(incident_id, tenant_id=tenant_id)
        if not incident:
            raise IncidentNotFoundError(f"Incident '{incident_id}' not found.")

        obs = self._recovery_repo.get_by_incident_id(incident_id, tenant_id=tenant_id)

        is_escalated = (
            incident.status == IncidentStatus.ESCALATED
            or (obs is not None and obs.status == RecoveryStatus.ESCALATED)
        )

        return {
            "incident_id": incident_id,
            "tenant_id": tenant_id,
            "is_escalated": is_escalated,
            "incident_status": incident.status.value,
            "escalation_reason": obs.escalation_reason if obs else None,
            "attempts_completed": obs.attempt_number if obs else 0,
            "max_attempts": obs.max_attempts if obs else 3,
            "workload": incident.workload or incident.service,
            "environment": incident.environment,
            "namespace": incident.namespace,
            "severity": incident.severity.value,
            "summary": incident.summary,
        }
