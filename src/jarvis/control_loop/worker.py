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
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy.exc import DBAPIError, OperationalError

from jarvis.control_loop.config import DEFAULT_CONFIG
from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventStatus,
    ControlLoopEventType,
)
from jarvis.control_loop.health import WorkerState, worker_registry
from jarvis.control_loop.metrics import metrics
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.control_loop.slo import slo_tracker
from jarvis.domain.recovery import RecoveryStatus

logger = logging.getLogger("jarvis.control_loop.worker")


class ControlLoopWorker:
    """
    Durable event-driven worker for M4 Phase 1 continuous SRE control loop.

    Lifecycle:
      claim event (with durable lease)
      → verify tenant scope
      → record queue-wait latency
      → start periodic heartbeat thread
      → verify idempotency (queue layer handles this via DB uniqueness)
      → process event (orchestrate existing capabilities)
      → stop heartbeat
      → complete event (idempotent acknowledgement)
      → record processing latency & SLOs

    On failure:
      → record failure with sanitized error
      → schedule retry with backoff or dead-letter after MAX_ATTEMPTS
      → update worker health & metrics

    Concurrency & Crash Safety:
      - Uses SELECT FOR UPDATE SKIP LOCKED
      - Leases expire automatically if worker crashes
      - Reclaiming workers resume cleanly without duplicate execution
      - Graceful shutdown relinquishes leases immediately
    """

    def __init__(
        self,
        *,
        queue: PostgresOperationalWorkQueue | None = None,
        tenant_id: str | None = None,
        worker_id: str | None = None,
        poll_interval_seconds: float | None = None,
        lease_duration_seconds: int | None = None,
        heartbeat_interval_seconds: int | None = None,
        max_processing_seconds: int | None = None,
        # Injected services (allow test overrides)
        correlation_service: Any = None,
        rca_service: Any = None,
        remediation_service: Any = None,
        m1_service: Any = None,
        approval_service: Any = None,
        self_healing_service: Any = None,
        observability_service: Any = None,
        learning_lifecycle_service: Any = None,
        canary_coordinator: Any = None,
        multi_cluster_coordinator: Any = None,
        reconciliation_service: Any = None,
        reconciliation_interval_seconds: float = 30.0,
    ) -> None:
        self._queue = queue or PostgresOperationalWorkQueue()
        self._tenant_id = tenant_id  # None = process any tenant
        self._worker_id = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        self._poll_interval = (
            poll_interval_seconds
            if poll_interval_seconds is not None
            else DEFAULT_CONFIG.queue.poll_interval_seconds
        )
        self._lease_duration = (
            lease_duration_seconds
            if lease_duration_seconds is not None
            else DEFAULT_CONFIG.lease.lease_duration_seconds
        )
        self._heartbeat_interval = (
            heartbeat_interval_seconds
            if heartbeat_interval_seconds is not None
            else DEFAULT_CONFIG.lease.heartbeat_interval_seconds
        )
        self._max_processing_seconds = (
            max_processing_seconds
            if max_processing_seconds is not None
            else DEFAULT_CONFIG.lease.max_processing_seconds
        )

        # Service references (lazy-loaded if not injected)
        self._correlation_service = correlation_service
        self._rca_service = rca_service
        self._remediation_service = remediation_service
        self._m1_service = m1_service
        self._approval_service = approval_service
        self._self_healing_service = self_healing_service
        self._observability_service = observability_service
        self._learning_lifecycle_service = learning_lifecycle_service
        self._canary_coordinator = canary_coordinator
        self._multi_cluster_coordinator = multi_cluster_coordinator
        self._reconciliation_service = reconciliation_service
        self._reconciliation_interval = reconciliation_interval_seconds
        self._last_reconciliation_time: float = 0.0

        self._running = False
        self._stop_event = threading.Event()
        self._current_event: ControlLoopEvent | None = None

        # Register in worker health registry (Capability 14)
        worker_registry.register(self._worker_id, self._tenant_id)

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

    def _get_incident_repository(self):
        from jarvis.correlation.repository import PostgresIncidentRepository
        return PostgresIncidentRepository()

    def _get_rca_repository(self):
        from jarvis.rca.repository import PostgresRCARepository
        return PostgresRCARepository()

    def _get_learning_lifecycle_service(self):
        if self._learning_lifecycle_service is None:
            from jarvis.learning.service import get_post_change_learning_lifecycle_service

            self._learning_lifecycle_service = get_post_change_learning_lifecycle_service()
        return self._learning_lifecycle_service

    def _get_canary_coordinator(self):
        if self._canary_coordinator is None:
            from jarvis.canary.coordinator import CanaryRolloutCoordinator

            m1_svc = self._get_m1_service()
            exec_ctrl = getattr(m1_svc, "_execution_controller", None)
            tsm = getattr(m1_svc, "_task_state_machine", None)

            self._canary_coordinator = CanaryRolloutCoordinator(
                queue=self._queue,
                execution_controller=exec_ctrl,
                task_state_machine=tsm,
            )
        return self._canary_coordinator

    def _get_multi_cluster_coordinator(self):
        if self._multi_cluster_coordinator is None:
            try:
                from jarvis.api.dependencies import get_multi_cluster_canary_coordinator

                self._multi_cluster_coordinator = get_multi_cluster_canary_coordinator()
            except Exception:
                from jarvis.canary.multi_cluster import MultiClusterCanaryCoordinator

                canary_coord = self._get_canary_coordinator()
                self._multi_cluster_coordinator = MultiClusterCanaryCoordinator(
                    coordinator=canary_coord,
                    rollout_repo=getattr(canary_coord, "_rollout_repo", None),
                )
        return self._multi_cluster_coordinator

    def _get_reconciliation_service(self):
        if self._reconciliation_service is None:
            from jarvis.control_loop.reconciliation import WorkflowReconciliationService

            self._reconciliation_service = WorkflowReconciliationService(
                queue=self._queue,
                canary_coordinator=self._get_canary_coordinator(),
                multi_cluster_coordinator=self._get_multi_cluster_coordinator(),
                self_healing_service=self._get_self_healing_service(),
                approval_service=self._get_approval_service(),
            )
        return self._reconciliation_service

    def run_reconciliation_tick(self) -> Any:
        """Run a single bounded periodic reconciliation tick (M9 Phase 3 Workstream C)."""
        recon_svc = self._get_reconciliation_service()
        return recon_svc.reconcile_periodic_tick(tenant_id=self._tenant_id)

    # ------------------------------------------------------------------
    # Main worker loop
    # ------------------------------------------------------------------

    def run_once(self) -> bool:
        """Process one pending event. Returns True if an event was processed."""
        try:
            event = self._queue.claim_next(
                self._tenant_id,
                worker_id=self._worker_id,
                lease_duration_seconds=self._lease_duration,
            )
        except (OperationalError, DBAPIError) as exc:
            metrics.record_database_failure()
            logger.warning("Worker %s DB error during claim: %s", self._worker_id, exc)
            return False

        if event is None:
            return False

        metrics.record_received()
        start_ms = time.monotonic() * 1000

        # Record queue wait latency (SLO Capability 11)
        now_utc = datetime.now(timezone.utc)
        enqueued = event.enqueued_at or event.created_at
        if enqueued:
            if enqueued.tzinfo is None:
                enqueued = enqueued.replace(tzinfo=timezone.utc)
            queue_wait_sec = max(0.0, (now_utc - enqueued).total_seconds())
            slo_tracker.record_stage_latency(
                "queue_wait",
                queue_wait_sec,
                correlation_id=event.correlation_id,
            )

        # Worker state tracking (Capability 14)
        self._current_event = event
        worker_registry.update_state(
            self._worker_id,
            WorkerState.PROCESSING,
            current_event_id=event.event_id,
            current_event_type=str(event.event_type),
            lease_expires_at=event.lease_expires_at,
        )

        # Periodic heartbeat thread for long-running work (Capability 2)
        stop_hb = threading.Event()
        lease_lost = threading.Event()

        def _heartbeat_worker() -> None:
            while not stop_hb.wait(timeout=self._heartbeat_interval):
                try:
                    renewed = self._queue.heartbeat(
                        event.event_id,
                        tenant_id=event.tenant_id,
                        worker_id=self._worker_id,
                        lease_duration_seconds=self._lease_duration,
                        max_processing_seconds=self._max_processing_seconds,
                    )
                    if not renewed:
                        logger.warning(
                            "Heartbeat failed for worker %s event %s (lease lost or expired)",
                            self._worker_id,
                            event.event_id,
                        )
                        lease_lost.set()
                        break
                    worker_registry.record_heartbeat(
                        self._worker_id,
                        datetime.now(timezone.utc) + timedelta(seconds=self._lease_duration),
                    )
                except Exception as hb_exc:
                    logger.warning("Heartbeat exception on worker %s: %s", self._worker_id, hb_exc)

        hb_thread = threading.Thread(
            target=_heartbeat_worker,
            name=f"hb-{self._worker_id}-{event.event_id[:6]}",
            daemon=True,
        )
        hb_thread.start()

        try:
            self._dispatch(event)

            if lease_lost.is_set():
                raise RuntimeError(f"Lease for event {event.event_id} was lost during processing")

            self._queue.complete(
                event.event_id,
                tenant_id=event.tenant_id,
                worker_id=self._worker_id,
            )
            elapsed = time.monotonic() * 1000 - start_ms
            metrics.record_processed(str(event.event_type), elapsed)
            slo_tracker.record_stage_latency(
                "event_processing",
                elapsed / 1000.0,
                correlation_id=event.correlation_id,
            )
            worker_registry.record_event_finished(self._worker_id, success=True)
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
            worker_registry.record_event_finished(self._worker_id, success=False)
            error_msg = str(exc)
            try:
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
            except Exception as fail_exc:
                logger.error("Failed to record failure for event %s: %s", event.event_id, fail_exc)
        finally:
            self._current_event = None
            stop_hb.set()
            hb_thread.join(timeout=0.5)

        return True

    def run_loop(self) -> None:
        """Run the worker poll loop until stop() is called."""
        self._running = True
        self._stop_event.clear()
        metrics.worker_started()
        worker_registry.update_state(self._worker_id, WorkerState.IDLE)
        logger.info("ControlLoopWorker %s started (tenant=%s)", self._worker_id, self._tenant_id or "ANY")

        # Crash recovery & M9 Phase 3 Startup Reconciliation
        try:
            recon_svc = self._get_reconciliation_service()
            startup_res = recon_svc.reconcile_startup(tenant_id=self._tenant_id)
            if startup_res.candidates_discovered > 0:
                logger.info(
                    "Startup reconciliation: %d candidates discovered (resumed=%d, completed=%d, deferred=%d, awaiting=%d, retried=%d, intervention=%d, failures=%d)",
                    startup_res.candidates_discovered,
                    startup_res.operations_resumed,
                    startup_res.operations_already_completed,
                    startup_res.operations_deferred_active,
                    startup_res.operations_awaiting_approval,
                    startup_res.operations_retried,
                    startup_res.operations_intervention_required,
                    startup_res.reconciliation_failures,
                )
        except Exception as rec_exc:
            logger.warning("Startup reconciliation encountered exception: %s", rec_exc)

        self._last_reconciliation_time = time.monotonic()

        try:
            while not self._stop_event.is_set():
                try:
                    # M9 Phase 3 Periodic reconciliation tick
                    now_mono = time.monotonic()
                    if (
                        now_mono - self._last_reconciliation_time
                        >= self._reconciliation_interval
                    ):
                        self._last_reconciliation_time = now_mono
                        try:
                            self.run_reconciliation_tick()
                        except Exception as recon_err:
                            logger.warning(
                                "Periodic reconciliation error in worker %s: %s",
                                self._worker_id,
                                recon_err,
                            )

                    processed = self.run_once()
                    if not processed:
                        worker_registry.update_state(self._worker_id, WorkerState.IDLE)
                        self._stop_event.wait(timeout=self._poll_interval)
                except (OperationalError, DBAPIError) as db_exc:
                    metrics.record_database_failure()
                    logger.warning(
                        "Worker %s temporary database failure during poll, retrying in %.1fs: %s",
                        self._worker_id,
                        self._poll_interval,
                        db_exc,
                    )
                    self._stop_event.wait(timeout=self._poll_interval)
                except Exception as exc:
                    logger.error("Unexpected error in worker loop %s: %s", self._worker_id, exc)
                    self._stop_event.wait(timeout=self._poll_interval)
        finally:
            self._running = False
            metrics.worker_stopped()
            worker_registry.update_state(self._worker_id, WorkerState.STOPPED)
            logger.info("ControlLoopWorker %s stopped", self._worker_id)

    def stop(self, timeout: float = 5.0) -> None:
        """Signal the worker to stop gracefully (Capability 5)."""
        self._stop_event.set()
        worker_registry.update_state(self._worker_id, WorkerState.STOPPING)
        t_end = time.time() + timeout
        while self._current_event is not None and time.time() < t_end:
            time.sleep(0.05)

        if self._current_event is not None:
            try:
                self._queue.relinquish_lease(
                    self._current_event.event_id,
                    tenant_id=self._current_event.tenant_id,
                    worker_id=self._worker_id,
                )
            except Exception as e:
                logger.warning("Failed to relinquish lease on stop: %s", e)
        worker_registry.update_state(self._worker_id, WorkerState.STOPPED)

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
        elif et == ControlLoopEventType.HEALTH_SCAN_REQUESTED:
            self._handle_health_scan_requested(event)
        elif et == ControlLoopEventType.HEALTH_FINDING_DETECTED:
            self._handle_health_finding_detected(event)
        elif et == ControlLoopEventType.DRIFT_FINDING_DETECTED:
            self._handle_drift_finding_detected(event)
        elif et == ControlLoopEventType.POST_CHANGE_OBSERVATION_SCHEDULED:
            self._handle_post_change_observation(event)
        elif et == ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED:
            self._handle_canary_observation_scheduled(event)
        elif et == ControlLoopEventType.CANARY_STAGE_EVALUATED:
            self._handle_canary_stage_evaluated(event)
        elif et == ControlLoopEventType.CANARY_RECOVERY_REQUESTED:
            self._handle_canary_recovery_requested(event)
        elif et == ControlLoopEventType.CANARY_ROLLOUT_COMPLETED:
            self._handle_canary_rollout_completed(event)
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

        # Record INCIDENT_CREATED on timeline
        try:
            from jarvis.domain.memory import IncidentTimelineEventType
            from jarvis.memory.timeline import get_timeline_service
            get_timeline_service().record_event(
                tenant_id=tenant_id,
                incident_id=incident_id,
                event_type=IncidentTimelineEventType.INCIDENT_CREATED,
                source="control_loop_worker",
                correlation_id=event.correlation_id,
                causation_id=event.causation_id,
                payload=event.payload,
            )
        except Exception as _t_exc:
            logger.warning("Could not record timeline event for INCIDENT_CREATED: %s", _t_exc)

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
        try:
            from jarvis.domain.memory import IncidentTimelineEventType
            from jarvis.memory.timeline import get_timeline_service
            get_timeline_service().record_event(
                tenant_id=event.tenant_id,
                incident_id=incident_id,
                event_type=IncidentTimelineEventType.EXECUTION_COMPLETED,
                source="control_loop_worker",
                correlation_id=event.correlation_id,
                causation_id=event.causation_id,
                payload=event.payload,
            )
        except Exception:
            pass

        verification_event = event.make_child(
            ControlLoopEventType.VERIFICATION_COMPLETED,
            aggregate_id=incident_id,
            payload=event.payload,
        )
        self._queue.enqueue(verification_event)

        # M6 Phase 3: Schedule post-change prediction accuracy observation windows
        try:
            assessment_id = event.payload.get("assessment_id")
            task_id = event.payload.get("task_id")
            incident_id = event.payload.get("incident_id") or event.aggregate_id
            action_id = event.payload.get("action_id")
            if not assessment_id and task_id:
                from jarvis.pre_change.repository import PostgresPreChangeRepository
                pca_repo = PostgresPreChangeRepository()
                assessments = pca_repo.list_assessments_by_task(event.tenant_id, task_id)
                if assessments:
                    assessment_id = assessments[0].assessment_id

            if assessment_id:
                lifecycle_svc = self._get_learning_lifecycle_service()
                lifecycle_svc.schedule_observation(
                    tenant_id=event.tenant_id,
                    assessment_id=assessment_id,
                    completed_at=event.timestamp,
                    deployment_execution_succeeded=True,
                    rollback_occurred=False,
                    incident_id=incident_id,
                    task_id=task_id,
                    action_id=action_id,
                )
        except Exception as _m6_exc:
            logger.warning("Could not schedule M6 post-change observation from EXECUTION_COMPLETED: %s", _m6_exc)

    def _handle_verification_completed(self, event: ControlLoopEvent) -> None:
        """Verification completed — observe recovery."""
        incident_id = event.payload.get("incident_id") or event.aggregate_id
        try:
            from jarvis.domain.memory import IncidentTimelineEventType
            from jarvis.memory.timeline import get_timeline_service
            get_timeline_service().record_event(
                tenant_id=event.tenant_id,
                incident_id=incident_id,
                event_type=IncidentTimelineEventType.VERIFICATION_COMPLETED,
                source="control_loop_worker",
                correlation_id=event.correlation_id,
                causation_id=event.causation_id,
                payload=event.payload,
            )
        except Exception:
            pass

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
            # Evaluate observation state
            obs, eval_result = svc.evaluate_incident_recovery(
                tenant_id=tenant_id,
                incident_id=incident_id,
            )
            if eval_result.status == RecoveryStatus.RECOVERED:
                success_event = event.make_child(
                    ControlLoopEventType.RECOVERY_SUCCEEDED,
                    aggregate_id=incident_id,
                    payload={
                        "incident_id": incident_id,
                        "task_id": task_id,
                        "proposal_id": proposal_id,
                        "signals_verified": eval_result.signals_verified,
                    },
                )
                self._queue.enqueue(success_event)
            elif eval_result.status == RecoveryStatus.ESCALATED:
                failure_event = event.make_child(
                    ControlLoopEventType.RECOVERY_FAILED,
                    aggregate_id=incident_id,
                    payload={
                        "incident_id": incident_id,
                        "task_id": task_id,
                        "proposal_id": proposal_id,
                        "reason": eval_result.summary,
                    },
                )
                self._queue.enqueue(failure_event)
            else:
                logger.info(
                    "RECOVERY_OBSERVED: observation active (status=%s) for incident=%s task=%s",
                    eval_result.status.value if hasattr(eval_result.status, "value") else str(eval_result.status),
                    incident_id,
                    task_id,
                )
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
        """Handle terminal success events — log, record timeline, and finalize learning record."""
        incident_id = event.payload.get("incident_id") or event.aggregate_id
        logger.info(
            "SUCCESS feedback: %s for incident=%s tenant=%s",
            event.event_type, incident_id, event.tenant_id,
        )

        # M4 Phase 2: On RECOVERY_SUCCEEDED, ensure learning record and timeline are recorded
        if event.event_type == ControlLoopEventType.RECOVERY_SUCCEEDED:
            try:
                from jarvis.domain.memory import IncidentTimelineEventType
                from jarvis.memory.learning import get_post_incident_learning_service
                from jarvis.memory.timeline import get_timeline_service

                timeline = get_timeline_service()
                timeline.record_event(
                    tenant_id=event.tenant_id,
                    incident_id=incident_id,
                    event_type=IncidentTimelineEventType.INCIDENT_RESOLVED,
                    source="control_loop_worker",
                    correlation_id=event.correlation_id,
                    causation_id=event.causation_id,
                    payload=event.payload,
                )

                learning_svc = get_post_incident_learning_service()
                existing_learning = learning_svc.get_learning_record(tenant_id=event.tenant_id, incident_id=incident_id)
                if not existing_learning:
                    inc_repo = self._get_incident_repository()
                    rca_repo = self._get_rca_repository()
                    inc = inc_repo.get_by_id(tenant_id=event.tenant_id, incident_id=incident_id)
                    if inc:
                        latest_rca = rca_repo.get_latest_for_incident(tenant_id=event.tenant_id, incident_id=incident_id)
                        learning_svc.finalize_learning_record(
                            incident=inc,
                            rca_analysis=latest_rca,
                        )
            except Exception as _learn_exc:
                logger.warning("Could not finalize organizational memory on RECOVERY_SUCCEEDED: %s", _learn_exc)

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
            event.aggregate_id, event.payload.get("reason", ""),
            event.tenant_id,
        )

    # ------------------------------------------------------------------
    # M4 Phase 3 — Health Intelligence handlers
    # ------------------------------------------------------------------

    def _handle_health_scan_requested(self, event: ControlLoopEvent) -> None:
        """
        Phase 3: On-demand health scan for a specific cluster.

        Loads the HealthIntelligenceService and runs a scan using available
        K8s state snapshots.  Critical findings are automatically enqueued
        as HEALTH_FINDING_DETECTED / DRIFT_FINDING_DETECTED by the service.

        The worker does NOT mutate infrastructure.  This is observation only.
        """
        payload = event.payload
        cluster_id = payload.get("cluster_id", "minikube")
        tenant_id = event.tenant_id

        logger.info(
            "HEALTH_SCAN_REQUESTED: cluster=%s tenant=%s event=%s",
            cluster_id, tenant_id, event.event_id,
        )

        try:
            from jarvis.health.service import HealthIntelligenceService, WorkloadSnapshot
            svc = HealthIntelligenceService(queue=self._queue)

            # Attempt to gather live workload state from the existing cluster
            # health collector (read-only, no direct CLI/shell)
            workload_snapshots: list[WorkloadSnapshot] = []
            try:
                from jarvis.api.dependencies import get_cluster_health_collector
                collector = get_cluster_health_collector()
                raw_health = collector.collect_health(
                    cluster_id=cluster_id, tenant_id=tenant_id
                )
                if raw_health and hasattr(raw_health, "workload_states"):
                    for ws in (raw_health.workload_states or []):
                        workload_snapshots.append(
                            WorkloadSnapshot(
                                namespace=getattr(ws, "namespace", "default"),
                                workload_name=getattr(ws, "name", "unknown"),
                                workload_kind=getattr(ws, "kind", "Deployment"),
                                desired_replicas=getattr(ws, "desired_replicas", 0),
                                ready_replicas=getattr(ws, "ready_replicas", 0),
                                available_replicas=getattr(ws, "available_replicas", 0),
                                crash_loop_pods=getattr(ws, "crash_loop_pods", 0),
                                oom_killed_pods=getattr(ws, "oom_killed_pods", 0),
                                pending_pods=getattr(ws, "pending_pods", 0),
                                total_restarts=getattr(ws, "total_restarts", 0),
                            )
                        )
            except Exception as collect_exc:
                logger.info(
                    "Live workload state unavailable for scan (cluster=%s): %s — running with empty snapshot.",
                    cluster_id, collect_exc,
                )

            result = svc.run_scan(
                tenant_id=tenant_id,
                cluster_id=cluster_id,
                workload_snapshots=workload_snapshots,
                emit_events=True,
            )
            logger.info(
                "HEALTH_SCAN_REQUESTED complete: scan=%s findings=%d drift=%d status=%s",
                result.scan_id,
                len(result.health_findings),
                len(result.drift_findings),
                result.status,
            )
        except Exception as exc:
            logger.error(
                "HEALTH_SCAN_REQUESTED failed: cluster=%s tenant=%s: %s",
                cluster_id, tenant_id, exc,
            )
            raise

    def _handle_health_finding_detected(self, event: ControlLoopEvent) -> None:
        """
        Phase 3: A critical health finding was detected by the scanner.

        Decision gate: should this finding be promoted to an Incident?

        Promotion criteria (deterministic, not ML):
        - severity is 'critical' or 'error'
        - the workload is in a namespace that is within the correlation scope
        - no existing open incident has the same fingerprint (deduplication)

        If promoted → enqueue INCIDENT_CREATED to enter the existing pipeline.
        INVARIANT: The worker never creates an incident without going through
        CorrelationService.  Direct incident creation is forbidden here.
        """
        payload = event.payload
        finding_id = payload.get("finding_id") or event.aggregate_id
        severity = payload.get("severity", "")
        tenant_id = event.tenant_id
        fingerprint = payload.get("fingerprint", "")
        workload_name = payload.get("workload_name") or "unknown"
        namespace = payload.get("namespace") or "default"
        cluster_id = payload.get("cluster_id", "minikube")
        title = payload.get("title", f"Health finding {finding_id[:8]}")
        kind = payload.get("kind", "unknown")

        logger.info(
            "HEALTH_FINDING_DETECTED: finding=%s kind=%s severity=%s tenant=%s",
            finding_id, kind, severity, tenant_id,
        )

        if severity not in {"critical", "error"}:
            # Informational/warning findings are recorded but not promoted
            logger.debug(
                "Health finding %s (severity=%s) is below incident threshold — no promotion.",
                finding_id, severity,
            )
            return

        # Synthesize an OperationalEvent so CorrelationService can correlate it
        # using the existing pipeline (do not bypass correlation)
        try:
            from datetime import datetime, timezone

            from jarvis.domain.observability import (
                EventSeverity,
                OperationalEvent,
                OperationalEventType,
            )
            from jarvis.observability.service import ObservabilityService

            sev_map = {"critical": EventSeverity.CRITICAL, "error": EventSeverity.ERROR}
            op_event = OperationalEvent(
                tenant_id=tenant_id,
                timestamp=datetime.now(timezone.utc),
                source="health_intelligence_scanner",
                event_type=OperationalEventType.KUBERNETES_EVENT,
                severity=sev_map.get(severity, EventSeverity.ERROR),
                environment="production",
                cluster_id=cluster_id,
                namespace=namespace,
                workload=workload_name,
                message=title,
                labels={"finding_id": finding_id, "kind": kind, "fingerprint": fingerprint},
                attributes={"source": "health_intelligence", "finding_id": finding_id},
            )
            obs_svc = ObservabilityService()
            obs_svc.ingest_event(op_event, tenant_id=tenant_id)

            # Trigger correlation → if correlation produces an incident,
            # the existing OPERATIONAL_EVENT_RECEIVED path will handle it
            child = event.make_child(
                ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED,
                aggregate_id=op_event.event_id,
                payload={
                    "operational_event_id": op_event.event_id,
                    "source": "health_intelligence",
                    "finding_id": finding_id,
                },
            )
            self._queue.enqueue(child)
            logger.info(
                "Health finding %s promoted via OPERATIONAL_EVENT_RECEIVED (op_event=%s)",
                finding_id, op_event.event_id,
            )
        except Exception as exc:
            logger.warning(
                "Could not promote health finding %s to incident pipeline: %s",
                finding_id, exc,
            )

    def _handle_drift_finding_detected(self, event: ControlLoopEvent) -> None:
        """
        Phase 3: A critical drift finding was detected.

        CRITICAL and HIGH severity drift findings are injected into the
        OperationalEvent pipeline as KUBERNETES_EVENT so CorrelationService
        can assess whether an incident should be opened.

        INVARIANT: Drift findings never bypass the Incident → RCA → Remediation
        pipeline.  The worker observes and routes; it does not remediate.
        """
        payload = event.payload
        drift_id = payload.get("drift_id") or event.aggregate_id
        severity = payload.get("severity", "")
        tenant_id = event.tenant_id
        cluster_id = payload.get("cluster_id", "minikube")
        namespace = payload.get("namespace") or "default"
        workload_name = payload.get("workload_name") or "unknown"
        drift_kind = payload.get("drift_kind", "drift")
        field_path = payload.get("field_path", "")
        desired = payload.get("desired_value", "?")
        observed = payload.get("observed_value", "?")

        logger.info(
            "DRIFT_FINDING_DETECTED: drift=%s kind=%s severity=%s tenant=%s",
            drift_id, drift_kind, severity, tenant_id,
        )

        if severity not in {"critical", "high"}:
            logger.debug(
                "Drift finding %s (severity=%s) is below incident threshold.",
                drift_id, severity,
            )
            return

        try:
            from datetime import datetime, timezone

            from jarvis.domain.observability import (
                EventSeverity,
                OperationalEvent,
                OperationalEventType,
            )
            from jarvis.observability.service import ObservabilityService

            sev_map = {"critical": EventSeverity.CRITICAL, "high": EventSeverity.ERROR}
            title = (
                f"Drift detected: {drift_kind} in {namespace}/{workload_name} — "
                f"{field_path}: desired={desired} observed={observed}"
            )
            op_event = OperationalEvent(
                tenant_id=tenant_id,
                timestamp=datetime.now(timezone.utc),
                source="health_intelligence_drift_detector",
                event_type=OperationalEventType.KUBERNETES_EVENT,
                severity=sev_map.get(severity, EventSeverity.ERROR),
                environment="production",
                cluster_id=cluster_id,
                namespace=namespace,
                workload=workload_name,
                message=title[:500],
                labels={"drift_id": drift_id, "drift_kind": drift_kind},
                attributes={"source": "drift_detection", "drift_id": drift_id},
            )
            obs_svc = ObservabilityService()
            obs_svc.ingest_event(op_event, tenant_id=tenant_id)

            child = event.make_child(
                ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED,
                aggregate_id=op_event.event_id,
                payload={
                    "operational_event_id": op_event.event_id,
                    "source": "drift_detection",
                    "drift_id": drift_id,
                },
            )
            self._queue.enqueue(child)
            logger.info(
                "Drift finding %s promoted via OPERATIONAL_EVENT_RECEIVED (op_event=%s)",
                drift_id, op_event.event_id,
            )
        except Exception as exc:
            logger.warning(
                "Could not promote drift finding %s to incident pipeline: %s",
                drift_id, exc,
            )

    # ------------------------------------------------------------------
    # M6 Phase 3 — Post-Change Learning & Observation handler
    # ------------------------------------------------------------------

    def _handle_post_change_observation(self, event: ControlLoopEvent) -> None:
        """
        Capability M6 Phase 3: Post-change observation window evaluation.
        Collects telemetry for the scheduled horizon, evaluates prediction accuracy,
        and integrates verified findings into organizational memory.
        """
        payload = event.payload or {}
        assessment_id = payload.get("assessment_id") or event.aggregate_id
        horizon = payload.get("horizon")
        tenant_id = event.tenant_id
        deployment_succeeded = payload.get("deployment_execution_succeeded", True)
        rollback_occurred = payload.get("rollback_occurred", False)
        incident_id = payload.get("incident_id")
        task_id = payload.get("task_id")
        action_id = payload.get("action_id")

        if not (assessment_id and horizon):
            logger.warning(
                "POST_CHANGE_OBSERVATION_SCHEDULED: Missing assessment_id or horizon in event=%s",
                event.event_id,
            )
            return

        lifecycle_svc = self._get_learning_lifecycle_service()
        result = lifecycle_svc.process_horizon(
            tenant_id=tenant_id,
            assessment_id=assessment_id,
            horizon=horizon,
            deployment_execution_succeeded=deployment_succeeded,
            rollback_occurred=rollback_occurred,
            incident_id=incident_id,
            task_id=task_id,
            action_id=action_id,
        )

        evaluated_event = event.make_child(
            ControlLoopEventType.POST_CHANGE_HORIZON_EVALUATED,
            aggregate_id=assessment_id,
            payload={
                "assessment_id": assessment_id,
                "horizon": horizon,
                "verification_id": result.verification.verification_id,
                "calibration_id": result.calibration.calibration_id,
                "overall_accuracy_score": result.calibration.accuracy_score.overall_accuracy_score,
                "accuracy_tier": result.calibration.accuracy_score.accuracy_tier.value,
                "is_provisional": result.is_provisional,
                "memory_integrated": result.memory_integrated,
                "incident_id": incident_id,
            },
        )
        self._queue.enqueue(evaluated_event)
        logger.info(
            "POST_CHANGE_HORIZON_EVALUATED: assessment=%s horizon=%s tier=%s score=%.2f provisional=%s",
            assessment_id,
            horizon,
            result.calibration.accuracy_score.accuracy_tier.value,
            result.calibration.accuracy_score.overall_accuracy_score,
            result.is_provisional,
        )

    # ------------------------------------------------------------------
    # M7 Phase 3 — Governed Progressive Delivery & Rollout Handlers
    # ------------------------------------------------------------------

    def _handle_canary_observation_scheduled(self, event: ControlLoopEvent) -> None:
        """Capability M7 Phase 3: Rollout stage observation job."""
        coordinator = self._get_canary_coordinator()
        coordinator.process_observation_job(event)

    def _handle_canary_stage_evaluated(self, event: ControlLoopEvent) -> None:
        """
        Capability M9 Phase 1: Governed autonomous stage advancement.

        Processes a CANARY_STAGE_EVALUATED event when a rollout has satisfied
        its stage observation dwell, sample sufficiency, and health metrics.

        Invariants:
        1. Tenant-isolated lookup.
        2. Validates event payload (rollout_id, stage, decision).
        3. Stale event rejection: drops event if rollout is terminal or not in ELIGIBLE_PROGRESSION.
        4. Stage match check: drops event if stage in payload does not match rollout.current_stage.
        5. Policy / Approval gate check: if advancing requires human supervision, transitions
           to AWAITING_SUPERVISION instead of advancing.
        6. Governed actuation: dispatches advance_stage via CanaryRolloutCoordinator,
           which uses ExecutionController for live infrastructure mutations.
           Never calls Kubernetes directly.
        7. Fail-safe: logs warnings and persists outcomes on any violation.
        """
        payload = event.payload or {}
        rollout_id = payload.get("rollout_id")
        if not rollout_id:
            logger.warning("CANARY_STAGE_EVALUATED event %s missing rollout_id", event.event_id)
            return

        coordinator = self._get_canary_coordinator()
        rollout = coordinator._rollout_repo.get_rollout(rollout_id, tenant_id=event.tenant_id)
        if rollout is None:
            logger.warning(
                "Rollout '%s' not found for tenant '%s' in event %s (dropping).",
                rollout_id,
                event.tenant_id,
                event.event_id,
            )
            return

        # 1. Stale / terminal event check
        if rollout.current_state.is_terminal:
            logger.info(
                "Rollout '%s' is in terminal state '%s'. Dropping stale CANARY_STAGE_EVALUATED event.",
                rollout.rollout_id,
                rollout.current_state.value,
            )
            return

        # 2. Eligibility check
        from jarvis.domain.canary import RolloutState, StageDecision
        if rollout.current_state != RolloutState.ELIGIBLE_PROGRESSION:
            logger.info(
                "Rollout '%s' is in state '%s' (not ELIGIBLE_PROGRESSION). Dropping event %s.",
                rollout.rollout_id,
                rollout.current_state.value,
                event.event_id,
            )
            return

        # 3. Stage consistency check
        payload_stage = payload.get("stage")
        if payload_stage and payload_stage != rollout.current_stage.value:
            logger.info(
                "CANARY_STAGE_EVALUATED stage '%s' does not match rollout current stage '%s'. Dropping stale event.",
                payload_stage,
                rollout.current_stage.value,
            )
            return

        # 4. Decision consistency check
        decision_val = payload.get("decision")
        if decision_val and decision_val != StageDecision.SAFE_TO_PROGRESS.value:
            logger.warning(
                "CANARY_STAGE_EVALUATED decision '%s' is not SAFE_TO_PROGRESS. Cannot advance rollout '%s'.",
                decision_val,
                rollout.rollout_id,
            )
            return

        if rollout.latest_decision != StageDecision.SAFE_TO_PROGRESS:
            logger.warning(
                "Rollout '%s' latest decision '%s' is not SAFE_TO_PROGRESS. Cannot advance.",
                rollout.rollout_id,
                rollout.latest_decision,
            )
            return

        # Coordinated multi-cluster delegation: advance in lockstep across all clusters
        plan_id = rollout.metadata.get("multi_cluster_plan_id")
        strategy = rollout.metadata.get("strategy")
        if plan_id and strategy == "coordinated":
            mc_coordinator = self._get_multi_cluster_coordinator()
            if mc_coordinator is not None:
                logger.info(
                    "Rollout '%s' is part of coordinated plan '%s'; triggering multi-cluster lockstep progression.",
                    rollout.rollout_id,
                    plan_id,
                )
                mc_coordinator.progress_multi_cluster_rollout(
                    plan_id, rollout.tenant_id, operator_id=payload.get("operator_id")
                )
                return

        # 5. Policy & Human Supervision Check
        from jarvis.canary.policy import RolloutPolicyConfig
        policy = RolloutPolicyConfig.default_for_environment(
            rollout.tenant_id,
            rollout.environment,
        )
        next_stage = rollout.current_stage.next_stage()
        if (
            policy.require_human_approval_above_weight is not None
            and next_stage is not None
            and next_stage.target_weight >= policy.require_human_approval_above_weight
        ):
            logger.info(
                "Stage progression for rollout '%s' to %s requires human supervision (>= %s%%).",
                rollout.rollout_id,
                next_stage.value,
                policy.require_human_approval_above_weight,
            )
            rollout, trans = coordinator._state_machine.transition(
                rollout,
                RolloutState.AWAITING_SUPERVISION,
                idempotency_key=f"supervise-worker-{rollout.rollout_id}-{next_stage.value}",
                reason=(
                    f"Stage progression to {next_stage.value} requires human supervision "
                    f"(threshold: >= {policy.require_human_approval_above_weight}%)."
                ),
            )
            coordinator._rollout_repo.save_rollout(rollout)
            coordinator._rollout_repo.save_transition(trans)
            return

        # 6. Dwell time re-verification
        now = datetime.now(timezone.utc)
        stage_started = rollout.stage_started_at or rollout.created_at
        elapsed_seconds = (now - stage_started).total_seconds()
        if elapsed_seconds < rollout.observation_config.dwell_seconds:
            logger.warning(
                "Rollout '%s' dwell time not yet satisfied (%.1fs < %ds). Dropping advancement.",
                rollout.rollout_id,
                elapsed_seconds,
                rollout.observation_config.dwell_seconds,
            )
            return

        # 7. Governed stage advancement dispatch
        operator_id = payload.get("operator_id")
        try:
            advanced = coordinator.advance_stage(rollout, operator_id=operator_id)
            logger.info(
                "Autonomous stage advancement completed for rollout '%s': stage=%s, state=%s",
                rollout.rollout_id,
                advanced.current_stage.value,
                advanced.current_state.value,
            )
        except Exception as exc:
            logger.error(
                "Autonomous stage advancement failed for rollout '%s': %s",
                rollout.rollout_id,
                exc,
            )

    def _handle_canary_recovery_requested(self, event: ControlLoopEvent) -> None:
        """Capability M7 Phase 3: Governed canary recovery job."""
        coordinator = self._get_canary_coordinator()
        coordinator.process_recovery_job(event)

    def _handle_canary_rollout_completed(self, event: ControlLoopEvent) -> None:
        """
        M9 Phase 5 Slice C.3: Event-driven sequential and multi-cluster progression.

        Processes a CANARY_ROLLOUT_COMPLETED event emitted when a child canary rollout
        finishes full promotion (COMPLETED).

        Invariants & Verification:
        1. Validate required event fields (plan_id, tenant_id, rollout_id).
        2. Resolve authoritative plan and tenant from multi-cluster coordinator / repository.
        3. Verify the child rollout actually belongs to the resolved plan and tenant.
        4. Revalidate plan fingerprint against authoritative plan (fail-closed if tampered/stale).
        5. Safe no-op if aggregate is already terminal (COMPLETED, ABORTED, PARTIAL_FAILURE_ABORTED).
        6. Delegate to WorkflowReconciliationService.reconcile_multi_cluster_rollout()
           to acquire the distributed lease, enforce monotonic fencing tokens, and progress
           the next sequential wave or terminal aggregate safely under distributed lock.
        7. Never mutate rollouts directly from this event handler.
        8. Defer safely if another worker holds the distributed lease.
        """
        payload = event.payload or {}
        plan_id = payload.get("plan_id") or event.aggregate_id
        rollout_id = payload.get("rollout_id")
        tenant_id = event.tenant_id

        # 1. Validate required fields
        if not plan_id or not rollout_id or not tenant_id:
            logger.warning(
                "CANARY_ROLLOUT_COMPLETED event %s missing required fields (plan_id=%s, rollout_id=%s, tenant_id=%s). Dropping.",
                event.event_id,
                plan_id,
                rollout_id,
                tenant_id,
            )
            return

        payload_tenant = payload.get("tenant_id")
        if payload_tenant and payload_tenant != tenant_id:
            logger.warning(
                "Tenant mismatch in event %s: payload tenant '%s' != event tenant '%s'. Dropping.",
                event.event_id,
                payload_tenant,
                tenant_id,
            )
            return

        # 2. Resolve authoritative plan and tenant
        mc_coord = self._get_multi_cluster_coordinator()
        if mc_coord is None:
            logger.warning("MultiClusterCanaryCoordinator unavailable to handle event %s", event.event_id)
            return

        aggregate = mc_coord.get_multi_cluster_rollout(plan_id, tenant_id=tenant_id)
        if aggregate is None:
            logger.warning(
                "Multi-cluster plan '%s' not found for tenant '%s' in event %s (dropping).",
                plan_id,
                tenant_id,
                event.event_id,
            )
            return

        # 3. Verify child rollout belongs to this plan
        child_statuses = aggregate.cluster_statuses or {}
        matching_status = next(
            (s for s in child_statuses.values() if s.rollout_id == rollout_id),
            None,
        )
        if matching_status is None:
            coordinator = self._get_canary_coordinator()
            child_ro = coordinator._rollout_repo.get_rollout(rollout_id, tenant_id=tenant_id)
            if child_ro is None or child_ro.metadata.get("multi_cluster_plan_id") != plan_id:
                logger.warning(
                    "Child rollout '%s' does not belong to plan '%s' for tenant '%s' in event %s (dropping).",
                    rollout_id,
                    plan_id,
                    tenant_id,
                    event.event_id,
                )
                return

        # 4. Revalidate current plan fingerprint
        payload_fp = payload.get("plan_fingerprint")
        if payload_fp and aggregate.plan_fingerprint and payload_fp != aggregate.plan_fingerprint:
            logger.warning(
                "Plan fingerprint mismatch for plan '%s' in event %s (event fp=%s, authoritative fp=%s). Dropping stale/tampered event.",
                plan_id,
                event.event_id,
                payload_fp,
                aggregate.plan_fingerprint,
            )
            return

        # 5. Terminal check: safe no-op if plan is already terminal
        from jarvis.domain.canary import MultiClusterRolloutState
        if aggregate.state in (
            MultiClusterRolloutState.COMPLETED,
            MultiClusterRolloutState.ABORTED,
            MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED,
            MultiClusterRolloutState.FAILED,
        ):
            logger.info(
                "Plan '%s' is already in terminal state '%s'. Dropping duplicate/delayed completion event %s.",
                plan_id,
                aggregate.state.value,
                event.event_id,
            )
            return

        # 6. Delegate to WorkflowReconciliationService under distributed lease
        recon_svc = self._get_reconciliation_service()
        if recon_svc is None:
            logger.warning("WorkflowReconciliationService unavailable to reconcile plan %s", plan_id)
            return

        rec = recon_svc.reconcile_multi_cluster_rollout(plan_id, tenant_id=tenant_id)
        logger.info(
            "Event-driven multi-cluster reconciliation completed for plan '%s' (event=%s): outcome=%s, action=%s",
            plan_id,
            event.event_id,
            rec.outcome.value,
            rec.action_taken,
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
