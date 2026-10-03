"""
M3 Phase 4 — Continuous Autonomous SRE Control Loop Worker.

The ControlLoopWorker is the event-driven orchestrator that progresses an
operational event through the existing SRE pipeline without requiring a human
or frontend to manually advance each step.

CRITICAL ARCHITECTURAL INVARIANTS:
1. The worker ORCHESTRATES. It never replaces existing components.
2. Every stage passes through its existing authoritative service:
   - Correlation      → CorrelationService
   - RCA              → RCAService
   - Remediation      → RemediationService / RemediationBridge
   - Risk             → RiskEngine (via M1OrchestrationService)
   - Policy           → PolicyEngine (via M1OrchestrationService)
   - Approval         → ApprovalService
   - Simulation       → SimulationService (via M1OrchestrationService)
   - Execution        → ExecutionController (via M1OrchestrationService)
   - Verification     → M1OrchestrationService
   - Recovery         → RecoveryEvaluator / SelfHealingService
3. The worker CANNOT approve itself.
4. The worker CANNOT call Kubernetes APIs directly.
5. The worker CANNOT bypass loop protection.
6. Tenant isolation is enforced at every boundary.
7. Idempotency is enforced by the queue layer + task state machine.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventStatus,
    ControlLoopEventType,
)
from jarvis.control_loop.metrics import metrics
from jarvis.control_loop.queue import PostgresOperationalWorkQueue

logger = logging.getLogger("jarvis.control_loop.worker")


class ControlLoopWorker:
    """
    Durable event-driven worker for the M3 Phase 4 continuous SRE control loop.

    Lifecycle:
      claim event
      → verify tenant scope
      → verify idempotency (queue layer handles this via DB uniqueness)
      → process event (orchestrate existing capabilities)
      → persist resulting state
      → emit next event
      → mark event complete

    On failure:
      → record failure with sanitized error
      → schedule retry with backoff
      → dead-letter after MAX_ATTEMPTS

    Concurrency: multiple workers may run concurrently. Row-level locking in the
    queue (SELECT FOR UPDATE SKIP LOCKED) ensures each event is processed by
    exactly one worker.
    """

    def __init__(
        self,
        *,
        queue: PostgresOperationalWorkQueue | None = None,
        tenant_id: str | None = None,
        worker_id: str | None = None,
        poll_interval_seconds: float = 2.0,
        # Injected services (allow test overrides)
        correlation_service: Any = None,
        rca_service: Any = None,
        remediation_service: Any = None,
        m1_service: Any = None,
        approval_service: Any = None,
        self_healing_service: Any = None,
        observability_service: Any = None,
    ) -> None:
        self._queue = queue or PostgresOperationalWorkQueue()
        self._tenant_id = tenant_id  # None = process any tenant
        self._worker_id = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        self._poll_interval = poll_interval_seconds

        # Service references (lazy-loaded if not injected)
        self._correlation_service = correlation_service
        self._rca_service = rca_service
        self._remediation_service = remediation_service
        self._m1_service = m1_service
        self._approval_service = approval_service
        self._self_healing_service = self_healing_service
        self._observability_service = observability_service

        self._running = False
        self._stop_event = threading.Event()

    # ------------------------------------------------------------------
    # Service accessors (lazy load to avoid circular imports)
    # ------------------------------------------------------------------

    def _get_correlation_service(self):
        if self._correlation_service is None:
            from jarvis.api.dependencies import get_correlation_service
            self._correlation_service = get_correlation_service()
        return self._correlation_service

    def _get_rca_service(self):
        if self._rca_service is None:
            from jarvis.api.dependencies import get_rca_service
            self._rca_service = get_rca_service()
        return self._rca_service

    def _get_remediation_service(self):
        if self._remediation_service is None:
            from jarvis.api.dependencies import get_remediation_service
            self._remediation_service = get_remediation_service()
        return self._remediation_service

    def _get_m1_service(self):
        if self._m1_service is None:
            from jarvis.api.dependencies import get_m1_service
            self._m1_service = get_m1_service()
        return self._m1_service

    def _get_approval_service(self):
        if self._approval_service is None:
            from jarvis.api.dependencies import get_approval_service
            self._approval_service = get_approval_service()
        return self._approval_service

    def _get_self_healing_service(self):
        if self._self_healing_service is None:
            from jarvis.api.dependencies import get_self_healing_service
            self._self_healing_service = get_self_healing_service()
        return self._self_healing_service

    # ------------------------------------------------------------------
    # Main worker loop
    # ------------------------------------------------------------------

    def run_once(self) -> bool:
        """Process one pending event.  Returns True if an event was processed."""
        event = self._queue.claim_next(
            self._tenant_id,
            worker_id=self._worker_id,
        )
        if event is None:
            return False

        metrics.record_received()
        start_ms = time.monotonic() * 1000

        try:
            self._dispatch(event)
            self._queue.complete(event.event_id, tenant_id=event.tenant_id)
            elapsed = time.monotonic() * 1000 - start_ms
            metrics.record_processed(str(event.event_type), elapsed)
            logger.info(
                "Worker %s processed %s event=%s tenant=%s in %.1fms",
                self._worker_id,
                event.event_type,
                event.event_id,
                event.tenant_id,
                elapsed,
            )
        except Exception as exc:
            metrics.record_failed()
            error_msg = str(exc)
            updated = self._queue.fail(
                event.event_id,
                tenant_id=event.tenant_id,
                error=error_msg,
                worker_id=self._worker_id,
            )
            if updated.status == ControlLoopEventStatus.DEAD_LETTERED:
                metrics.record_dead_lettered()
                logger.error(
                    "Event %s dead-lettered (type=%s tenant=%s): %s",
                    event.event_id,
                    event.event_type,
                    event.tenant_id,
                    error_msg[:500],
                )
            else:
                metrics.record_retried()
                logger.warning(
                    "Event %s failed (attempt %d, type=%s tenant=%s): %s",
                    event.event_id,
                    updated.retry_count,
                    event.event_type,
                    event.tenant_id,
                    error_msg[:500],
                )

        return True

    def run_loop(self) -> None:
        """Run the worker poll loop until stop() is called."""
        self._running = True
        self._stop_event.clear()
        metrics.worker_started()
        logger.info("ControlLoopWorker %s started (tenant=%s)", self._worker_id, self._tenant_id or "ANY")

        # Crash recovery on startup
        recovered = self._queue.recover_stale_claims()
        if recovered:
            logger.warning("Crash recovery: %d stale events re-queued", recovered)

        try:
            while not self._stop_event.is_set():
                processed = self.run_once()
                if not processed:
                    # No events — wait before polling again
                    self._stop_event.wait(timeout=self._poll_interval)
        finally:
            self._running = False
            metrics.worker_stopped()
            logger.info("ControlLoopWorker %s stopped", self._worker_id)

    def stop(self) -> None:
        """Signal the worker to stop after the current event finishes."""
        self._stop_event.set()

    def start_background(self) -> threading.Thread:
        """Start the worker loop in a background daemon thread."""
        t = threading.Thread(
            target=self.run_loop,
            name=f"control-loop-worker-{self._worker_id}",
            daemon=True,
        )
        t.start()
        return t

    # ------------------------------------------------------------------
    # Event dispatch — route to the correct handler
    # ------------------------------------------------------------------

    def _dispatch(self, event: ControlLoopEvent) -> None:
        """Dispatch a claimed event to its handler.

        Security: tenant_id is verified before any operation.
        """
        # Tenant isolation check
        if self._tenant_id is not None and event.tenant_id != self._tenant_id:
            raise ValueError(
                f"Tenant isolation violation: worker is scoped to tenant "
                f"'{self._tenant_id}' but received event for tenant '{event.tenant_id}'."
            )

        et = event.event_type

        if et == ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED:
            self._handle_operational_event_received(event)
        elif et == ControlLoopEventType.INCIDENT_CREATED:
            self._handle_incident_created(event)
        elif et == ControlLoopEventType.INCIDENT_UPDATED:
            self._handle_incident_updated(event)
        elif et == ControlLoopEventType.RCA_REQUESTED:
            self._handle_rca_requested(event)
        elif et == ControlLoopEventType.RCA_COMPLETED:
            self._handle_rca_completed(event)
        elif et == ControlLoopEventType.REMEDIATION_PROPOSED:
            self._handle_remediation_proposed(event)
        elif et == ControlLoopEventType.APPROVAL_GRANTED:
            self._handle_approval_granted(event)
        elif et == ControlLoopEventType.EXECUTION_COMPLETED:
            self._handle_execution_completed(event)
        elif et == ControlLoopEventType.VERIFICATION_COMPLETED:
            self._handle_verification_completed(event)
        elif et == ControlLoopEventType.RECOVERY_OBSERVED:
            self._handle_recovery_observed(event)
        elif et in {
            ControlLoopEventType.EXECUTION_SUCCEEDED,
            ControlLoopEventType.RECOVERY_SUCCEEDED,
            ControlLoopEventType.FAILOVER_SUCCEEDED,
        }:
            self._handle_success_feedback(event)
        elif et in {
            ControlLoopEventType.EXECUTION_FAILED,
            ControlLoopEventType.RECOVERY_FAILED,
            ControlLoopEventType.FAILOVER_FAILED,
            ControlLoopEventType.REMEDIATION_REJECTED,
            ControlLoopEventType.SIMULATION_FAILED,
        }:
            self._handle_failure_feedback(event)
        elif et == ControlLoopEventType.LOOP_PROTECTION_TRIGGERED:
            self._handle_loop_protection(event)
        else:
            logger.info(
                "No handler for event type %s (event=%s) — marking complete.",
                et,
                event.event_id,
            )

    # ------------------------------------------------------------------
    # Capability 7 — OPERATIONAL_EVENT_RECEIVED → INCIDENT
    # ------------------------------------------------------------------

    def _handle_operational_event_received(self, event: ControlLoopEvent) -> None:
        """
        Capability 7: When a new operational event crosses correlation rules → Incident.

        Reuses the existing CorrelationService.  The worker does NOT reimplement
        correlation logic.
        """
        payload = event.payload
        op_event_id = payload.get("operational_event_id")
        tenant_id = event.tenant_id

        logger.info(
            "Processing OPERATIONAL_EVENT_RECEIVED event=%s op_event=%s tenant=%s",
            event.event_id, op_event_id, tenant_id,
        )

        svc = self._get_correlation_service()

        # Correlation uses existing lookback window over recent events
        incidents = svc.correlate_recent(tenant_id=tenant_id, lookback_minutes=30)

        for incident in incidents:
            if incident.root_cause_status == "pending":
                # Emit INCIDENT_CREATED/UPDATED with RCA trigger
                child_event_type = ControlLoopEventType.INCIDENT_CREATED
                child = event.make_child(
                    child_event_type,
                    aggregate_id=incident.incident_id,
                    payload={
                        "incident_id": incident.incident_id,
                        "severity": incident.severity.value if hasattr(incident.severity, "value") else str(incident.severity),
                        "status": incident.status.value if hasattr(incident.status, "value") else str(incident.status),
                        "trigger_rca": True,
                    },
                )
                self._queue.enqueue(child)
                logger.info(
                    "Enqueued INCIDENT_CREATED for incident %s tenant=%s",
                    incident.incident_id, tenant_id,
                )

    # ------------------------------------------------------------------
    # Capability 8 — INCIDENT_CREATED → RCA
    # ------------------------------------------------------------------

    def _handle_incident_created(self, event: ControlLoopEvent) -> None:
        """
        Capability 8: When an eligible incident is created → automatically invoke RCA.

        Reuses the existing RCAService. The worker does not reimplement RCA.
        """
        incident_id = event.payload.get("incident_id") or event.aggregate_id
        tenant_id = event.tenant_id
        trigger_rca = event.payload.get("trigger_rca", True)

        if not trigger_rca:
            logger.info("INCIDENT_CREATED: RCA trigger disabled for %s", incident_id)
            return

        logger.info(
            "INCIDENT_CREATED: triggering RCA for incident=%s tenant=%s",
            incident_id, tenant_id,
        )

        # Enqueue RCA_REQUESTED — the actual RCA runs in a separate handler
        # so the current event can be marked complete quickly
        rca_event = event.make_child(
            ControlLoopEventType.RCA_REQUESTED,
            aggregate_id=incident_id,
            payload={"incident_id": incident_id},
        )
        self._queue.enqueue(rca_event)

    def _handle_incident_updated(self, event: ControlLoopEvent) -> None:
        """Handle incident updates — re-trigger RCA if still pending."""
        incident_id = event.payload.get("incident_id") or event.aggregate_id
        if event.payload.get("root_cause_status") == "pending":
            rca_event = event.make_child(
                ControlLoopEventType.RCA_REQUESTED,
                aggregate_id=incident_id,
                payload={"incident_id": incident_id},
            )
            self._queue.enqueue(rca_event)

    def _handle_rca_requested(self, event: ControlLoopEvent) -> None:
        """Run RCA using existing RCAService and emit RCA_COMPLETED with proposal."""
        incident_id = event.payload.get("incident_id") or event.aggregate_id
        tenant_id = event.tenant_id

        logger.info("RCA_REQUESTED: running RCA for incident=%s tenant=%s", incident_id, tenant_id)

        rca_svc = self._get_rca_service()

        try:
            # Run async RCA synchronously (RCAService.analyze_incident is async)
            analysis = asyncio.get_event_loop().run_until_complete(
                rca_svc.analyze_incident(
                    tenant_id=tenant_id,
                    incident_id=incident_id,
                )
            )
        except RuntimeError:
            # If no event loop exists (in sync context), create one
            loop = asyncio.new_event_loop()
            try:
                analysis = loop.run_until_complete(
                    rca_svc.analyze_incident(
                        tenant_id=tenant_id,
                        incident_id=incident_id,
                    )
                )
            finally:
                loop.close()

        proposal = analysis.remediation_proposal
        payload: dict[str, Any] = {
            "incident_id": incident_id,
            "analysis_id": analysis.analysis_id,
            "primary_category": analysis.primary_category.value if hasattr(analysis.primary_category, "value") else str(analysis.primary_category),
            "confidence": analysis.confidence,
            "has_remediation_proposal": proposal is not None,
        }

        if proposal:
            payload["proposal_id"] = proposal.remediation_id
            payload["action_type"] = proposal.action_type

        completed = event.make_child(
            ControlLoopEventType.RCA_COMPLETED,
            aggregate_id=incident_id,
            payload=payload,
        )
        self._queue.enqueue(completed)
        logger.info("RCA_COMPLETED for incident=%s analysis=%s", incident_id, analysis.analysis_id)

    # ------------------------------------------------------------------
    # Capability 9 — RCA_COMPLETED → REMEDIATION_PROPOSED
    # ------------------------------------------------------------------

    def _handle_rca_completed(self, event: ControlLoopEvent) -> None:
        """
        Capability 9: If RCA produces a remediation proposal → enqueue REMEDIATION_PROPOSED.

        The worker does NOT execute.  It routes through RemediationService.
        """
        payload = event.payload
        incident_id = payload.get("incident_id") or event.aggregate_id
        proposal_id = payload.get("proposal_id")
        tenant_id = event.tenant_id

        if not payload.get("has_remediation_proposal") or not proposal_id:
            logger.info(
                "RCA_COMPLETED for incident=%s has no remediation proposal — loop ends here.",
                incident_id,
            )
            return

        logger.info(
            "RCA_COMPLETED: remediation proposal %s found for incident=%s tenant=%s — routing.",
            proposal_id, incident_id, tenant_id,
        )

        rem_event = event.make_child(
            ControlLoopEventType.REMEDIATION_PROPOSED,
            aggregate_id=incident_id,
            payload={
                "incident_id": incident_id,
                "proposal_id": proposal_id,
                "analysis_id": payload.get("analysis_id"),
            },
        )
        self._queue.enqueue(rem_event)

    # ------------------------------------------------------------------
    # Capabilities 10-15 — REMEDIATION_PROPOSED → full M1 pipeline
    # ------------------------------------------------------------------

    def _handle_remediation_proposed(self, event: ControlLoopEvent) -> None:
        """
        Capabilities 10-15: Route remediation through existing M1 control plane.

        Reuses RemediationService.evaluate_remediation() which internally uses:
        - RemediationBridge (validation/translation)
        - M1OrchestrationService (Risk → Policy → Approval → Simulation → Execution)
        - ExistingApprovalService
        - ExistingExecutionController

        The worker orchestrates but never executes directly.
        """
        payload = event.payload
        incident_id = payload.get("incident_id") or event.aggregate_id
        proposal_id = payload.get("proposal_id")
        tenant_id = event.tenant_id

        if not proposal_id:
            raise ValueError(f"REMEDIATION_PROPOSED missing proposal_id for incident {incident_id}")

        logger.info(
            "REMEDIATION_PROPOSED: evaluating proposal=%s incident=%s tenant=%s",
            proposal_id, incident_id, tenant_id,
        )

        rem_svc = self._get_remediation_service()

        # Check loop protection before attempting
        # The RemediationService / FailoverLoopProtection handles this internally
        result = rem_svc.evaluate_remediation(
            tenant_id=tenant_id,
            incident_id=incident_id,
            proposal_id=proposal_id,
            user_id="jarvis-autonomous-worker",
        )

        logger.info(
            "Remediation evaluation result: status=%s requires_approval=%s task=%s",
            result.status,
            result.requires_approval,
            result.task_id,
        )

        # Emit appropriate follow-up event based on result
        if result.requires_approval:
            # Task is in AWAITING_APPROVAL — emit APPROVAL_REQUIRED and wait
            approval_event = event.make_child(
                ControlLoopEventType.APPROVAL_REQUIRED,
                aggregate_id=incident_id,
                payload={
                    "incident_id": incident_id,
                    "proposal_id": proposal_id,
                    "task_id": result.task_id,
                    "approval_id": result.approval_id,
                    "risk_level": result.risk_level,
                    "message": "Remediation requires human approval before execution.",
                },
            )
            self._queue.enqueue(approval_event)
            # Do NOT enqueue EXECUTION_STARTED — worker must wait for approval
            logger.info(
                "Remediation %s AWAITING_APPROVAL (task=%s approval=%s)",
                proposal_id, result.task_id, result.approval_id,
            )

        elif not result.eligible or result.rejection_reason:
            rejection_event = event.make_child(
                ControlLoopEventType.REMEDIATION_REJECTED,
                aggregate_id=incident_id,
                payload={
                    "incident_id": incident_id,
                    "proposal_id": proposal_id,
                    "task_id": result.task_id,
                    "reason": result.rejection_reason or "Remediation rejected by control plane.",
                },
            )
            self._queue.enqueue(rejection_event)
            metrics.record_remediation_failure()

        else:
            # Execution has completed (success or failure) — emit feedback
            from jarvis.domain.rca import RemediationStatus
            status_str = result.status.value if hasattr(result.status, "value") else str(result.status)
            if status_str in {"succeeded", "SUCCEEDED"}:
                success_event = event.make_child(
                    ControlLoopEventType.EXECUTION_SUCCEEDED,
                    aggregate_id=incident_id,
                    payload={
                        "incident_id": incident_id,
                        "proposal_id": proposal_id,
                        "task_id": result.task_id,
                    },
                )
                self._queue.enqueue(success_event)
                metrics.record_remediation_success()
            else:
                failure_event = event.make_child(
                    ControlLoopEventType.EXECUTION_FAILED,
                    aggregate_id=incident_id,
                    payload={
                        "incident_id": incident_id,
                        "proposal_id": proposal_id,
                        "task_id": result.task_id,
                        "reason": result.rejection_reason or f"Remediation status: {status_str}",
                    },
                )
                self._queue.enqueue(failure_event)
                metrics.record_remediation_failure()

    # ------------------------------------------------------------------
    # Capability 12 — APPROVAL_GRANTED → resume task
    # ------------------------------------------------------------------

    def _handle_approval_granted(self, event: ControlLoopEvent) -> None:
        """
        Capability 12: When approval is granted → resume the existing task.

        The worker MUST resume the EXACT task/execution context using
        M1OrchestrationService.resume_approved_task().  It must NOT reroute,
        regenerate a plan, or select a different target.
        """
        payload = event.payload
        task_id = payload.get("task_id")
        tenant_id = event.tenant_id
        approval_id = payload.get("approval_id")
        incident_id = payload.get("incident_id") or event.aggregate_id

        if not task_id:
            raise ValueError("APPROVAL_GRANTED missing task_id")

        logger.info(
            "APPROVAL_GRANTED: resuming task=%s approval=%s tenant=%s",
            task_id, approval_id, tenant_id,
        )

        m1 = self._get_m1_service()

        # Resume from persisted ExecutionContext — NO re-routing, NO re-planning
        execution_result = m1.resume_approved_task(
            task_id=task_id,
            tenant_id=tenant_id,
        )

        from jarvis.domain.execution import ExecutionStatus
        if execution_result.status == ExecutionStatus.SUCCEEDED:
            success_event = event.make_child(
                ControlLoopEventType.EXECUTION_SUCCEEDED,
                aggregate_id=incident_id,
                payload={
                    "task_id": task_id,
                    "incident_id": incident_id,
                    "approval_id": approval_id,
                },
            )
            self._queue.enqueue(success_event)
            metrics.record_remediation_success()
        else:
            failure_event = event.make_child(
                ControlLoopEventType.EXECUTION_FAILED,
                aggregate_id=incident_id,
                payload={
                    "task_id": task_id,
                    "incident_id": incident_id,
                    "approval_id": approval_id,
                    "message": execution_result.message,
                },
            )
            self._queue.enqueue(failure_event)
            metrics.record_remediation_failure()

        # Sync remediation service state
        try:
            rem_svc = self._get_remediation_service()
            proposal_id = payload.get("proposal_id")
            analysis_id = payload.get("analysis_id")
            if proposal_id and incident_id:
                task_state = m1.task_state_machine.get_task(task_id, tenant_id=tenant_id).state
                rem_svc.sync_task_outcome(
                    tenant_id=tenant_id,
                    task_id=task_id,
                    incident_id=incident_id,
                    analysis_id=analysis_id,
                    proposal_id=proposal_id,
                    task_state=task_state,
                )
        except Exception as exc:
            logger.warning("Could not sync remediation outcome after approval: %s", exc)

    # ------------------------------------------------------------------
    # Capabilities 15-16 — Execution/Verification/Recovery feedback
    # ------------------------------------------------------------------

    def _handle_execution_completed(self, event: ControlLoopEvent) -> None:
        """Execution completed — trigger verification."""
        incident_id = event.payload.get("incident_id") or event.aggregate_id
        verification_event = event.make_child(
            ControlLoopEventType.VERIFICATION_COMPLETED,
            aggregate_id=incident_id,
            payload=event.payload,
        )
        self._queue.enqueue(verification_event)

    def _handle_verification_completed(self, event: ControlLoopEvent) -> None:
        """Verification completed — observe recovery."""
        incident_id = event.payload.get("incident_id") or event.aggregate_id
        recovery_event = event.make_child(
            ControlLoopEventType.RECOVERY_OBSERVED,
            aggregate_id=incident_id,
            payload=event.payload,
        )
        self._queue.enqueue(recovery_event)

    def _handle_recovery_observed(self, event: ControlLoopEvent) -> None:
        """
        Capability 16: Recovery observation — close the loop.

        Feeds back into observability/incident/health via SelfHealingService.
        The existing SelfHealingService handles the observation window.
        """
        incident_id = event.payload.get("incident_id") or event.aggregate_id
        task_id = event.payload.get("task_id")
        proposal_id = event.payload.get("proposal_id")
        tenant_id = event.tenant_id

        if not (incident_id and task_id and proposal_id):
            logger.info("RECOVERY_OBSERVED: missing context, skipping observation (event=%s)", event.event_id)
            return

        logger.info(
            "RECOVERY_OBSERVED: starting observation for incident=%s task=%s tenant=%s",
            incident_id, task_id, tenant_id,
        )

        try:
            svc = self._get_self_healing_service()
            svc.start_observation(
                tenant_id=tenant_id,
                incident_id=incident_id,
                proposal_id=proposal_id,
                task_id=task_id,
            )
            # Emit RECOVERY_SUCCEEDED to close the loop
            success_event = event.make_child(
                ControlLoopEventType.RECOVERY_SUCCEEDED,
                aggregate_id=incident_id,
                payload={
                    "incident_id": incident_id,
                    "task_id": task_id,
                    "proposal_id": proposal_id,
                },
            )
            self._queue.enqueue(success_event)
        except Exception as exc:
            logger.warning("Could not start recovery observation: %s", exc)
            failure_event = event.make_child(
                ControlLoopEventType.RECOVERY_FAILED,
                aggregate_id=incident_id,
                payload={
                    "incident_id": incident_id,
                    "task_id": task_id,
                    "proposal_id": proposal_id,
                    "reason": str(exc)[:500],
                },
            )
            self._queue.enqueue(failure_event)

    def _handle_success_feedback(self, event: ControlLoopEvent) -> None:
        """Handle terminal success events — log and update health/incident feedback."""
        incident_id = event.payload.get("incident_id") or event.aggregate_id
        logger.info(
            "SUCCESS feedback: %s for incident=%s tenant=%s",
            event.event_type, incident_id, event.tenant_id,
        )
        # Feedback is complete — no further events needed in the happy path.
        # Observability/health updates are handled by SelfHealingService.

    def _handle_failure_feedback(self, event: ControlLoopEvent) -> None:
        """Handle terminal failure events — log and check loop protection."""
        incident_id = event.payload.get("incident_id") or event.aggregate_id
        reason = event.payload.get("reason", "")
        logger.warning(
            "FAILURE feedback: %s for incident=%s tenant=%s reason=%s",
            event.event_type, incident_id, event.tenant_id, reason[:200],
        )
        # Capability 17: Loop protection — existing services already track
        # attempt counts.  Do not re-trigger remediation here automatically.
        # A human operator or the recovery observer will decide next steps.

    def _handle_loop_protection(self, event: ControlLoopEvent) -> None:
        """Loop protection triggered — escalation signal."""
        logger.warning(
            "LOOP_PROTECTION_TRIGGERED for incident=%s tenant=%s: %s",
            event.aggregate_id, event.tenant_id, event.payload.get("reason", ""),
        )


# ---------------------------------------------------------------------------
# Module-level singleton for the background worker
# ---------------------------------------------------------------------------

_background_worker: ControlLoopWorker | None = None
_background_thread: threading.Thread | None = None
_worker_lock = threading.Lock()


def get_worker() -> ControlLoopWorker:
    """Return the module-level singleton worker (for injection into API layer)."""
    global _background_worker
    if _background_worker is None:
        with _worker_lock:
            if _background_worker is None:
                _background_worker = ControlLoopWorker()
    return _background_worker


def start_background_worker() -> None:
    """Start the singleton background worker thread (called from app lifespan)."""
    global _background_thread
    worker = get_worker()
    if _background_thread is None or not _background_thread.is_alive():
        with _worker_lock:
            if _background_thread is None or not _background_thread.is_alive():
                _background_thread = worker.start_background()
                logger.info("ControlLoopWorker background thread started.")


def stop_background_worker() -> None:
    """Signal the background worker to stop gracefully."""
    global _background_worker, _background_thread
    if _background_worker is not None:
        _background_worker.stop()
    if _background_thread is not None:
        _background_thread.join(timeout=10)
    logger.info("ControlLoopWorker stopped.")
