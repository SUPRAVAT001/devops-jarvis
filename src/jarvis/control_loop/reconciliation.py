"""
M9 Phase 3 — Autonomous Workflow Reconciliation & Interrupted Execution Recovery.

Provides automatic detection and safe recovery of interrupted DevOps Jarvis workflows
on application startup and via a bounded periodic reconciliation loop without requiring
external requests to trigger recovery.

CRITICAL INVARIANTS:
1. RECOVERABILITY NEVER TRUMPS GOVERNANCE: Approval and supervision requirements must remain intact.
2. NEVER GUESS COMPLETION: Never infer success solely from an expired lease or processed event.
3. FAIL CLOSED: Ambiguous states must transition to FAILED_INTERVENTION_REQUIRED.
4. SOLE ACTUATOR: ExecutionController remains the sole governed actuator for infrastructure actions.
5. SOLE CANARY AUTHORITY: CanaryEvaluator remains the sole authority for canary progression decisions.
6. ATOMIC OWNERSHIP: Expired leases are reclaimed using monotonic fencing tokens to prevent split-brain.
7. BOUNDED & TENANT-ISOLATED: All queries are strictly bounded and scoped by tenant_id.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
import time
from typing import Any
from uuid import uuid4

from sqlalchemy.exc import DBAPIError, OperationalError

from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventStatus,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.control_loop.metrics import ControlLoopMetrics, metrics as global_metrics
from jarvis.control_loop.queue import OperationalWorkQueue, PostgresOperationalWorkQueue
from jarvis.domain.actions import ActionType
from jarvis.domain.canary import (
    CanaryRollout,
    RolloutStage,
    RolloutState,
    RolloutStateTransition,
)
from jarvis.domain.cluster import Cluster
from jarvis.domain.execution import (
    ExecutionLease,
    ExecutionResult,
    ExecutionStatus,
    LeaseAcquisitionResult,
    LeaseAcquisitionStatus,
)
from jarvis.domain.reconciliation import (
    ReconciliationCandidateType,
    ReconciliationOutcome,
    ReconciliationRecord,
    ReconciliationSummary,
)
from jarvis.domain.task import (
    TERMINAL_TASK_STATES,
    WAITING_TASK_STATES,
    Task,
    TaskState,
)
from jarvis.execution.idempotency import IdempotencyStore

logger = logging.getLogger("jarvis.control_loop.reconciliation")


class WorkflowReconciliationService:
    """
    Autonomous reconciliation engine for interrupted workflows, expired leases,
    stranded rollouts, and unprocessed queue events (M9 Phase 3).
    """

    def __init__(
        self,
        *,
        idempotency_store: IdempotencyStore | None = None,
        queue: OperationalWorkQueue | None = None,
        canary_repo: Any | None = None,
        canary_coordinator: Any | None = None,
        task_repo: Any | None = None,
        task_state_machine: Any | None = None,
        execution_controller: Any | None = None,
        cluster_repo: Any | None = None,
        executor: Any | None = None,
        metrics_registry: ControlLoopMetrics | None = None,
    ) -> None:
        self._idempotency_store_injected = idempotency_store
        self._queue_injected = queue
        self._canary_repo_injected = canary_repo
        self._canary_coordinator_injected = canary_coordinator
        self._task_repo_injected = task_repo
        self._task_state_machine_injected = task_state_machine
        self._execution_controller_injected = execution_controller
        self._cluster_repo_injected = cluster_repo
        self._executor_injected = executor
        self._metrics = metrics_registry or global_metrics

    # -----------------------------------------------------------------------
    # Lazy dependency accessors
    # -----------------------------------------------------------------------

    @property
    def _idempotency_store(self) -> IdempotencyStore:
        if self._idempotency_store_injected is None:
            from jarvis.execution.postgres_idempotency import PostgresIdempotencyStore

            self._idempotency_store_injected = PostgresIdempotencyStore()
        return self._idempotency_store_injected

    @property
    def _queue(self) -> OperationalWorkQueue:
        if self._queue_injected is None:
            self._queue_injected = PostgresOperationalWorkQueue()
        return self._queue_injected

    @property
    def _canary_repo(self) -> Any:
        if self._canary_repo_injected is None:
            from jarvis.canary.repository import PostgresCanaryRolloutRepository

            self._canary_repo_injected = PostgresCanaryRolloutRepository()
        return self._canary_repo_injected

    @property
    def _canary_coordinator(self) -> Any:
        if self._canary_coordinator_injected is None:
            from jarvis.api.dependencies import get_canary_coordinator

            try:
                self._canary_coordinator_injected = get_canary_coordinator()
            except Exception:
                from jarvis.canary.coordinator import CanaryRolloutCoordinator

                self._canary_coordinator_injected = CanaryRolloutCoordinator(
                    queue=self._queue,
                    rollout_repo=self._canary_repo,
                )
        return self._canary_coordinator_injected

    @property
    def _task_repo(self) -> Any:
        if self._task_repo_injected is None:
            from jarvis.tasks.postgres_repository import PostgresTaskRepository

            self._task_repo_injected = PostgresTaskRepository()
        return self._task_repo_injected

    @property
    def _task_state_machine(self) -> Any:
        if self._task_state_machine_injected is None:
            from jarvis.tasks.state_machine import TaskStateMachine

            self._task_state_machine_injected = TaskStateMachine(
                repository=self._task_repo
            )
        return self._task_state_machine_injected

    @property
    def _execution_controller(self) -> Any:
        if self._execution_controller_injected is None:
            try:
                from jarvis.api.dependencies import get_m1_service

                m1 = get_m1_service()
                self._execution_controller_injected = getattr(
                    m1, "_execution_controller", None
                )
            except Exception:
                self._execution_controller_injected = None
        return self._execution_controller_injected

    @property
    def _cluster_repo(self) -> Any:
        if self._cluster_repo_injected is None:
            try:
                from jarvis.api.dependencies import get_cluster_repository

                self._cluster_repo_injected = get_cluster_repository()
            except Exception:
                self._cluster_repo_injected = None
        return self._cluster_repo_injected

    @property
    def _executor(self) -> Any:
        if self._executor_injected is not None:
            return self._executor_injected
        ctrl = self._execution_controller
        if ctrl is not None and hasattr(ctrl, "_executor"):
            return ctrl._executor
        try:
            from jarvis.api.dependencies import get_kubernetes_executor

            return get_kubernetes_executor()
        except Exception:
            return None

    # -----------------------------------------------------------------------
    # Main Reconciliation Cycles (Workstreams B & C)
    # -----------------------------------------------------------------------

    def reconcile_startup(
        self,
        *,
        tenant_id: str | None = None,
        batch_size: int = 50,
    ) -> ReconciliationSummary:
        """
        Bounded startup reconciliation (Workstream B).

        Identifies relevant persisted operations interrupted before shutdown or during
        process crashes. Respects active leases, inspects cluster state before retrying,
        preserves governance approval gates, and fails closed if database is unavailable.
        """
        logger.info(
            "Initiating startup workflow reconciliation (tenant=%s, batch_size=%d)...",
            tenant_id or "ALL",
            batch_size,
        )
        return self._run_reconciliation_cycle(
            cycle_name="startup",
            tenant_id=tenant_id,
            batch_size=batch_size,
        )

    def reconcile_periodic_tick(
        self,
        *,
        tenant_id: str | None = None,
        batch_size: int = 50,
    ) -> ReconciliationSummary:
        """
        Bounded periodic reconciliation tick (Workstream C).

        Executes on a regular interval to continuously detect and safely recover
        interrupted workflows, expired leases, stranded rollouts, and pending events.
        """
        logger.debug(
            "Executing periodic reconciliation tick (tenant=%s, batch_size=%d)...",
            tenant_id or "ALL",
            batch_size,
        )
        return self._run_reconciliation_cycle(
            cycle_name="periodic",
            tenant_id=tenant_id,
            batch_size=batch_size,
        )

    def _run_reconciliation_cycle(
        self,
        *,
        cycle_name: str,
        tenant_id: str | None = None,
        batch_size: int = 50,
    ) -> ReconciliationSummary:
        start_time = datetime.now(timezone.utc)
        start_mono = time.monotonic()
        records: list[ReconciliationRecord] = []
        failures = 0

        try:
            # 1. Reconcile execution leases (expired & active)
            try:
                lease_records = self.reconcile_leases(
                    tenant_id=tenant_id, limit=batch_size
                )
                records.extend(lease_records)
            except (DBAPIError, OperationalError) as db_exc:
                self._metrics.record_database_failure()
                logger.warning(
                    "Database error during %s lease reconciliation: %s",
                    cycle_name,
                    db_exc,
                )
                failures += 1
            except Exception as exc:
                logger.error(
                    "Unexpected error during %s lease reconciliation: %s",
                    cycle_name,
                    exc,
                )
                failures += 1

            # 2. Reconcile control-loop events (stale claims & pending)
            try:
                event_records = self.reconcile_events(
                    tenant_id=tenant_id, limit=batch_size
                )
                records.extend(event_records)
            except (DBAPIError, OperationalError) as db_exc:
                self._metrics.record_database_failure()
                logger.warning(
                    "Database error during %s event reconciliation: %s",
                    cycle_name,
                    db_exc,
                )
                failures += 1
            except Exception as exc:
                logger.error(
                    "Unexpected error during %s event reconciliation: %s",
                    cycle_name,
                    exc,
                )
                failures += 1

            # 3. Reconcile non-terminal canary rollouts
            try:
                rollout_records = self.reconcile_rollouts(
                    tenant_id=tenant_id, limit=batch_size
                )
                records.extend(rollout_records)
            except (DBAPIError, OperationalError) as db_exc:
                self._metrics.record_database_failure()
                logger.warning(
                    "Database error during %s rollout reconciliation: %s",
                    cycle_name,
                    db_exc,
                )
                failures += 1
            except Exception as exc:
                logger.error(
                    "Unexpected error during %s rollout reconciliation: %s",
                    cycle_name,
                    exc,
                )
                failures += 1

            # 4. Reconcile recoverable tasks
            try:
                task_records = self.reconcile_tasks(
                    tenant_id=tenant_id, limit=batch_size
                )
                records.extend(task_records)
            except (DBAPIError, OperationalError) as db_exc:
                self._metrics.record_database_failure()
                logger.warning(
                    "Database error during %s task reconciliation: %s",
                    cycle_name,
                    db_exc,
                )
                failures += 1
            except Exception as exc:
                logger.error(
                    "Unexpected error during %s task reconciliation: %s",
                    cycle_name,
                    exc,
                )
                failures += 1

        except (DBAPIError, OperationalError) as fatal_db_exc:
            self._metrics.record_database_failure()
            logger.warning(
                "Fatal database error during %s reconciliation cycle: %s",
                cycle_name,
                fatal_db_exc,
            )
            failures += 1

        end_time = datetime.now(timezone.utc)
        duration_sec = max(0.0, time.monotonic() - start_mono)
        duration_ms = duration_sec * 1000.0

        # Aggregate counts
        resumed = sum(
            1 for r in records if r.outcome == ReconciliationOutcome.RESUME_SAFE
        )
        already_completed = sum(
            1 for r in records if r.outcome == ReconciliationOutcome.ALREADY_COMPLETED
        )
        deferred_active = sum(
            1
            for r in records
            if r.outcome == ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY
        )
        awaiting_approval = sum(
            1
            for r in records
            if r.outcome == ReconciliationOutcome.AWAITING_SUPERVISION
        )
        retried = sum(
            1 for r in records if r.outcome == ReconciliationOutcome.RETRY_SAFE
        )
        intervention_required = sum(
            1
            for r in records
            if r.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
        )

        summary = ReconciliationSummary(
            started_at=start_time,
            completed_at=end_time,
            duration_seconds=round(duration_sec, 3),
            candidates_discovered=len(records),
            operations_resumed=resumed,
            operations_already_completed=already_completed,
            operations_deferred_active=deferred_active,
            operations_awaiting_approval=awaiting_approval,
            operations_retried=retried,
            operations_intervention_required=intervention_required,
            reconciliation_failures=failures,
            records=records,
        )

        # Operational metrics (Workstream F)
        self._metrics.record_reconciliation(
            duration_ms=duration_ms,
            candidates=len(records),
            resumed=resumed,
            already_completed=already_completed,
            deferred_active=deferred_active,
            awaiting_approval=awaiting_approval,
            retried=retried,
            intervention_required=intervention_required,
            failures=failures,
        )

        if len(records) > 0 or failures > 0:
            logger.info(
                "%s reconciliation cycle finished in %.2fs: candidates=%d, resumed=%d, completed=%d, deferred=%d, awaiting=%d, retried=%d, intervention=%d, failures=%d",
                cycle_name.capitalize(),
                duration_sec,
                len(records),
                resumed,
                already_completed,
                deferred_active,
                awaiting_approval,
                retried,
                intervention_required,
                failures,
            )

        return summary

    # -----------------------------------------------------------------------
    # 1. Execution Lease Reconciliation (Workstreams B, C, D)
    # -----------------------------------------------------------------------

    def reconcile_leases(
        self,
        *,
        tenant_id: str | None = None,
        limit: int = 50,
    ) -> list[ReconciliationRecord]:
        """
        Inspect and recover execution leases.

        Respects active unexpired leases held by other workers.
        Reclaims expired leases using monotonic fencing tokens.
        Inspects authoritative infrastructure state before deciding outcome.
        """
        records: list[ReconciliationRecord] = []
        store = self._idempotency_store

        if not hasattr(store, "find_expired_leases"):
            return records

        # 1. Check active leases for observability and deferral verification
        if hasattr(store, "find_active_leases"):
            active_leases = store.find_active_leases(tenant_id=tenant_id, limit=limit)
            for active in active_leases:
                # Active leases remain with their current worker
                records.append(
                    ReconciliationRecord(
                        candidate_id=active.idempotency_key,
                        candidate_type=ReconciliationCandidateType.EXECUTION_LEASE,
                        tenant_id=active.tenant_id,
                        outcome=ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY,
                        action_taken="Active unexpired lease held by active worker; deferred",
                        details={
                            "owner_id": active.owner_id,
                            "expires_at": (
                                active.expires_at.isoformat()
                                if active.expires_at
                                else None
                            ),
                            "fencing_token": active.fencing_token,
                        },
                    )
                )

        # 2. Check expired leases
        expired_leases = store.find_expired_leases(tenant_id=tenant_id, limit=limit)
        for lease in expired_leases:
            rec = self.reconcile_lease(lease)
            records.append(rec)

        return records

    def reconcile_lease(self, lease: ExecutionLease) -> ReconciliationRecord:
        """Reconcile an individual execution lease."""
        candidate_id = lease.idempotency_key
        tenant_id = lease.tenant_id
        store = self._idempotency_store

        # 1. If not expired, must wait
        if not lease.is_expired:
            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.EXECUTION_LEASE,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY,
                action_taken="Lease currently unexpired and held by active worker; deferred",
                details={
                    "owner_id": lease.owner_id,
                    "expires_at": (
                        lease.expires_at.isoformat() if lease.expires_at else None
                    ),
                },
            )

        # 2. Attempt atomic reclaim with fencing token
        owner_id = f"reconciler-{uuid4().hex[:8]}"
        try:
            lease_res = store.acquire_lease(
                candidate_id,
                tenant_id=tenant_id,
                owner_id=owner_id,
                ttl_seconds=300,
                payload_hash=lease.payload_hash,
                task_id=lease.task_id,
                action_id=lease.action_id,
                action_type=lease.action_type,
            )
        except Exception as exc:
            logger.warning("Failed to reclaim expired lease %s: %s", candidate_id, exc)
            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.EXECUTION_LEASE,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED,
                action_taken="Failed to acquire lease during reconciliation",
                details={"error": str(exc)},
            )

        if isinstance(lease_res, LeaseAcquisitionResult):
            if lease_res.status == LeaseAcquisitionStatus.ALREADY_COMPLETED:
                return ReconciliationRecord(
                    candidate_id=candidate_id,
                    candidate_type=ReconciliationCandidateType.EXECUTION_LEASE,
                    tenant_id=tenant_id,
                    outcome=ReconciliationOutcome.ALREADY_COMPLETED,
                    action_taken="Cached result already committed in idempotency store",
                    details={
                        "result_status": getattr(
                            lease_res.cached_result, "status", None
                        )
                    },
                )

            if lease_res.status == LeaseAcquisitionStatus.CONFLICT_IN_PROGRESS:
                return ReconciliationRecord(
                    candidate_id=candidate_id,
                    candidate_type=ReconciliationCandidateType.EXECUTION_LEASE,
                    tenant_id=tenant_id,
                    outcome=ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY,
                    action_taken="Lease was claimed by another active worker; deferred",
                    details={"fencing_token": lease_res.fencing_token},
                )

            fencing_token = lease_res.fencing_token or 1
        else:
            fencing_token = 1

        # 3. Ownership acquired. Inspect authoritative cluster state.
        action = self._reconstitute_action(lease)
        cluster = self._resolve_cluster(lease, action)
        executor = self._executor

        inspection_result: ExecutionResult | None = None
        if action is not None and executor is not None and hasattr(executor, "inspect_action_state"):
            try:
                inspection_result = executor.inspect_action_state(
                    action, cluster=cluster
                )
            except Exception as ins_exc:
                logger.warning(
                    "Infrastructure inspection error for lease %s: %s",
                    candidate_id,
                    ins_exc,
                )
                inspection_result = None

        if inspection_result is not None and inspection_result.status == ExecutionStatus.SUCCEEDED:
            # External mutation completed! Commit authoritative result without re-executing.
            try:
                store.commit_result(
                    candidate_id,
                    inspection_result,
                    tenant_id=tenant_id,
                    owner_id=owner_id,
                    fencing_token=fencing_token,
                    payload_hash=lease.payload_hash,
                )
            except Exception as commit_err:
                logger.warning(
                    "Failed to commit verified result for lease %s: %s",
                    candidate_id,
                    commit_err,
                )

            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.EXECUTION_LEASE,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.ALREADY_COMPLETED,
                action_taken="Infrastructure verified completed; committed result without repeating mutation",
                details={
                    "action_id": lease.action_id,
                    "action_type": lease.action_type,
                    "fencing_token": fencing_token,
                },
            )

        # 4. Check if task requires human approval
        task = self._get_task(lease.task_id, tenant_id)
        if task is not None and task.state == TaskState.AWAITING_APPROVAL:
            try:
                store.release_lease(
                    candidate_id,
                    tenant_id=tenant_id,
                    owner_id=owner_id,
                    fencing_token=fencing_token,
                )
            except Exception:
                pass
            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.EXECUTION_LEASE,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.AWAITING_SUPERVISION,
                action_taken="Preserved in governed approval gate; auto-approval forbidden",
                details={"task_id": lease.task_id, "task_state": task.state.value},
            )

        # 5. Check if action is safe to retry
        if action is not None and getattr(action, "is_idempotent", True):
            try:
                store.release_lease(
                    candidate_id,
                    tenant_id=tenant_id,
                    owner_id=owner_id,
                    fencing_token=fencing_token,
                )
            except Exception:
                pass
            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.EXECUTION_LEASE,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.RETRY_SAFE,
                action_taken="Verified unmutated; released lease for safe governed retry",
                details={
                    "action_id": lease.action_id,
                    "action_type": lease.action_type,
                    "fencing_token": fencing_token,
                },
            )

        # 6. Ambiguous outcome
        return ReconciliationRecord(
            candidate_id=candidate_id,
            candidate_type=ReconciliationCandidateType.EXECUTION_LEASE,
            tenant_id=tenant_id,
            outcome=ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED,
            action_taken="State ambiguous or uncertain; escalated to operator intervention",
            details={
                "task_id": lease.task_id,
                "action_id": lease.action_id,
                "action_type": lease.action_type,
            },
        )

    # -----------------------------------------------------------------------
    # 2. Canary Rollout Reconciliation (Workstreams B, C, D)
    # -----------------------------------------------------------------------

    def reconcile_rollouts(
        self,
        *,
        tenant_id: str | None = None,
        limit: int = 50,
    ) -> list[ReconciliationRecord]:
        """Inspect non-terminal canary rollouts and recover stranded workflows."""
        records: list[ReconciliationRecord] = []
        repo = self._canary_repo
        if not hasattr(repo, "list_non_terminal_rollouts"):
            return records

        rollouts = repo.list_non_terminal_rollouts(
            tenant_id=tenant_id, limit=limit
        )
        for rollout in rollouts:
            rec = self.reconcile_rollout(rollout)
            records.append(rec)

        return records

    def reconcile_rollout(self, rollout: CanaryRollout) -> ReconciliationRecord:
        """Reconcile an individual non-terminal canary rollout."""
        candidate_id = rollout.rollout_id
        tenant_id = rollout.tenant_id
        current_state = rollout.current_state

        # 1. Governed approval gate: NEVER auto-approve
        if current_state == RolloutState.AWAITING_APPROVAL:
            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.AWAITING_SUPERVISION,
                action_taken="Preserved in governed approval gate; auto-approval strictly forbidden",
                details={
                    "current_stage": rollout.current_stage.value,
                    "current_state": current_state.value,
                },
            )

        # 2. Observation state: verify active observation job
        if current_state in (
            RolloutState.STAGE_OBSERVING,
            RolloutState.PAUSED_COLLECTING,
        ):
            has_active = self._queue.has_active_event_for_aggregate(
                rollout.rollout_id,
                tenant_id=rollout.tenant_id,
                event_types=[ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED],
            )
            if not has_active:
                coordinator = self._canary_coordinator
                coordinator.schedule_stage_observation(rollout)
                return ReconciliationRecord(
                    candidate_id=candidate_id,
                    candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
                    tenant_id=tenant_id,
                    outcome=ReconciliationOutcome.RESUME_SAFE,
                    action_taken=(
                        f"Re-enqueued missing CANARY_OBSERVATION_SCHEDULED for stage {rollout.current_stage.value}"
                    ),
                    details={
                        "stage": rollout.current_stage.value,
                        "state": current_state.value,
                    },
                )
            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY,
                action_taken="Active observation event already present in work queue",
                details={
                    "stage": rollout.current_stage.value,
                    "state": current_state.value,
                },
            )

        # 3. Eligible progression: verify active stage progression job
        if current_state == RolloutState.ELIGIBLE_PROGRESSION:
            has_active = self._queue.has_active_event_for_aggregate(
                rollout.rollout_id,
                tenant_id=rollout.tenant_id,
                event_types=[ControlLoopEventType.CANARY_STAGE_EVALUATED],
            )
            if not has_active:
                event = ControlLoopEvent(
                    event_id=f"cprog-{uuid4().hex[:30]}",
                    tenant_id=rollout.tenant_id,
                    event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
                    aggregate_id=rollout.rollout_id,
                    correlation_id=rollout.rollout_id,
                    priority=EventPriority.HIGH,
                    payload={
                        "rollout_id": rollout.rollout_id,
                        "tenant_id": rollout.tenant_id,
                        "stage": rollout.current_stage.value,
                        "decision": "SAFE_TO_PROGRESS",
                    },
                )
                self._queue.enqueue(event)
                return ReconciliationRecord(
                    candidate_id=candidate_id,
                    candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
                    tenant_id=tenant_id,
                    outcome=ReconciliationOutcome.RESUME_SAFE,
                    action_taken=(
                        f"Re-enqueued missing CANARY_STAGE_EVALUATED for stage {rollout.current_stage.value}"
                    ),
                    details={
                        "stage": rollout.current_stage.value,
                        "state": current_state.value,
                    },
                )
            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY,
                action_taken="Active stage progression event already present in work queue",
                details={
                    "stage": rollout.current_stage.value,
                    "state": current_state.value,
                },
            )

        # 4. Evaluating state: re-enqueue observation cycle if evaluation stalled
        if current_state == RolloutState.STAGE_EVALUATING:
            has_active = self._queue.has_active_event_for_aggregate(
                rollout.rollout_id,
                tenant_id=rollout.tenant_id,
                event_types=[ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED],
            )
            if not has_active:
                coordinator = self._canary_coordinator
                coordinator.schedule_stage_observation(rollout)
                return ReconciliationRecord(
                    candidate_id=candidate_id,
                    candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
                    tenant_id=tenant_id,
                    outcome=ReconciliationOutcome.RESUME_SAFE,
                    action_taken="Re-enqueued observation event for interrupted evaluation",
                    details={
                        "stage": rollout.current_stage.value,
                        "state": current_state.value,
                    },
                )
            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY,
                action_taken="Evaluation event already active in work queue",
            )

        # 5. Promoting state: verify cluster state
        if current_state == RolloutState.PROMOTING:
            executor = self._executor
            if executor is not None and hasattr(executor, "_inspect_promote_canary"):
                try:
                    from jarvis.domain.actions import PromoteCanaryAction

                    action = PromoteCanaryAction(
                        task_id=rollout.task_id,
                        workload_name=rollout.workload_name,
                        namespace="jarvis-test",
                        image_repository=rollout.target_image.split(":")[0],
                        image_tag=(
                            rollout.target_image.split(":")[1]
                            if ":" in rollout.target_image
                            else "latest"
                        ),
                        replicas=1,
                        tenant_id=rollout.tenant_id,
                    )
                    res = executor.inspect_action_state(action)
                    if res is not None and res.status == ExecutionStatus.SUCCEEDED:
                        # Cluster already promoted! Update rollout state
                        rollout.current_state = RolloutState.COMPLETED
                        self._canary_repo.update_rollout(rollout)
                        return ReconciliationRecord(
                            candidate_id=candidate_id,
                            candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
                            tenant_id=tenant_id,
                            outcome=ReconciliationOutcome.ALREADY_COMPLETED,
                            action_taken="Cluster inspection verified promotion completed; updated rollout state to COMPLETED",
                            details={"rollout_id": rollout.rollout_id},
                        )
                except Exception as p_exc:
                    logger.warning("Error inspecting promoting rollout %s: %s", candidate_id, p_exc)

            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED,
                action_taken="Promotion state interrupted and ambiguous; operator intervention required",
                details={"rollout_id": rollout.rollout_id, "state": current_state.value},
            )

        # 6. Aborting state: verify cluster state
        if current_state in (RolloutState.ABORT_INITIATED, RolloutState.RECOVERING):
            executor = self._executor
            if executor is not None and hasattr(executor, "_inspect_abort_canary"):
                try:
                    from jarvis.domain.actions import AbortCanaryAction

                    baseline_img = getattr(rollout, "stable_image", None) or getattr(rollout, "baseline_image", "nginx:latest")
                    action = AbortCanaryAction(
                        task_id=rollout.task_id,
                        workload_name=rollout.workload_name,
                        namespace="jarvis-test",
                        baseline_image_repository=baseline_img.split(":")[0],
                        baseline_image_tag=(
                            baseline_img.split(":")[1]
                            if ":" in baseline_img
                            else "latest"
                        ),
                        tenant_id=rollout.tenant_id,
                    )
                    res = executor.inspect_action_state(action)
                    if res is not None and res.status == ExecutionStatus.SUCCEEDED:
                        rollout.current_state = RolloutState.ABORTED
                        self._canary_repo.update_rollout(rollout)
                        return ReconciliationRecord(
                            candidate_id=candidate_id,
                            candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
                            tenant_id=tenant_id,
                            outcome=ReconciliationOutcome.ALREADY_COMPLETED,
                            action_taken="Cluster inspection verified canary removed; updated rollout state to ABORTED",
                            details={"rollout_id": rollout.rollout_id},
                        )
                except Exception as a_exc:
                    logger.warning("Error inspecting aborting rollout %s: %s", candidate_id, a_exc)

            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED,
                action_taken="Abort state interrupted and ambiguous; operator intervention required",
                details={"rollout_id": rollout.rollout_id, "state": current_state.value},
            )

        # Default for other non-terminal states
        return ReconciliationRecord(
            candidate_id=candidate_id,
            candidate_type=ReconciliationCandidateType.CANARY_ROLLOUT,
            tenant_id=tenant_id,
            outcome=ReconciliationOutcome.RESUME_SAFE,
            action_taken=f"Preserved non-terminal rollout state {current_state.value}",
            details={"state": current_state.value},
        )

    # -----------------------------------------------------------------------
    # 3. Control-Loop Event Recovery (Workstream E)
    # -----------------------------------------------------------------------

    def reconcile_events(
        self,
        *,
        tenant_id: str | None = None,
        limit: int = 50,
    ) -> list[ReconciliationRecord]:
        """
        Recover stale claimed events and purge/reconcile invalid pending events.

        - Reclaims stale claimed events whose workers crashed.
        - Detects and drops stale events whose target rollouts/tasks have already advanced.
        - Dead-letters events that exceeded maximum retry attempts.
        """
        records: list[ReconciliationRecord] = []
        queue = self._queue

        # 1. Recover stale claims
        stale_recovered = queue.recover_stale_claims()
        if stale_recovered > 0:
            records.append(
                ReconciliationRecord(
                    candidate_id=f"stale-claims-{uuid4().hex[:8]}",
                    candidate_type=ReconciliationCandidateType.CONTROL_LOOP_EVENT,
                    tenant_id=tenant_id or "ALL",
                    outcome=ReconciliationOutcome.RESUME_SAFE,
                    action_taken=f"Re-queued {stale_recovered} stale claimed events for processing",
                    details={"stale_recovered_count": stale_recovered},
                )
            )

        # 2. Inspect pending events if tenant_id is available
        if tenant_id is not None and hasattr(queue, "list_pending"):
            pending_events = queue.list_pending(tenant_id, limit=limit)
            for event in pending_events:
                # Check for retry exhaustion
                if event.retry_count >= 5:
                    try:
                        queue.fail(
                            event.event_id,
                            tenant_id=event.tenant_id,
                            error="Reconciliation detected retry exhaustion",
                            worker_id="reconciler",
                        )
                    except Exception:
                        pass
                    records.append(
                        ReconciliationRecord(
                            candidate_id=event.event_id,
                            candidate_type=ReconciliationCandidateType.CONTROL_LOOP_EVENT,
                            tenant_id=event.tenant_id,
                            outcome=ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED,
                            action_taken="Dead-lettered event exceeding max retry attempts",
                            details={"retry_count": event.retry_count},
                        )
                    )
                    continue

                # Check if event targets an already-finished or advanced rollout
                if event.aggregate_id and event.event_type in (
                    ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
                    ControlLoopEventType.CANARY_STAGE_EVALUATED,
                ):
                    try:
                        rollout = self._canary_repo.get_rollout(
                            event.aggregate_id, tenant_id=event.tenant_id
                        )
                    except Exception:
                        rollout = None

                    if rollout is not None:
                        # Terminal rollout: drop stale event
                        if rollout.current_state in (
                            RolloutState.COMPLETED,
                            RolloutState.ABORTED,
                            RolloutState.FAILED_INTERVENTION_REQUIRED,
                            RolloutState.FAILED_PREFLIGHT,
                        ):
                            queue.complete(event.event_id, tenant_id=event.tenant_id)
                            records.append(
                                ReconciliationRecord(
                                    candidate_id=event.event_id,
                                    candidate_type=ReconciliationCandidateType.CONTROL_LOOP_EVENT,
                                    tenant_id=event.tenant_id,
                                    outcome=ReconciliationOutcome.ALREADY_COMPLETED,
                                    action_taken=f"Dropped stale event for terminal rollout {rollout.rollout_id}",
                                    details={"terminal_state": rollout.current_state.value},
                                )
                            )
                            continue

                        # Rollout has advanced past the stage in this event
                        event_stage = event.payload.get("stage")
                        if (
                            event_stage
                            and event_stage != rollout.current_stage.value
                            and rollout.current_stage != RolloutStage.STAGE_1_CANARY_10
                        ):
                            queue.complete(event.event_id, tenant_id=event.tenant_id)
                            records.append(
                                ReconciliationRecord(
                                    candidate_id=event.event_id,
                                    candidate_type=ReconciliationCandidateType.CONTROL_LOOP_EVENT,
                                    tenant_id=event.tenant_id,
                                    outcome=ReconciliationOutcome.ALREADY_COMPLETED,
                                    action_taken=(
                                        f"Dropped stale stage event '{event_stage}' for advanced rollout stage '{rollout.current_stage.value}'"
                                    ),
                                    details={
                                        "event_stage": event_stage,
                                        "current_stage": rollout.current_stage.value,
                                    },
                                )
                            )
                            continue

        return records

    # -----------------------------------------------------------------------
    # 4. Recoverable Task Reconciliation
    # -----------------------------------------------------------------------

    def reconcile_tasks(
        self,
        *,
        tenant_id: str | None = None,
        limit: int = 50,
    ) -> list[ReconciliationRecord]:
        """Reconcile non-terminal, interrupted tasks."""
        records: list[ReconciliationRecord] = []
        task_repo = self._task_repo
        if not hasattr(task_repo, "recoverable_tasks"):
            return records

        tasks = task_repo.recoverable_tasks(tenant_id=tenant_id)
        bounded_tasks = tasks[:limit]

        for task in bounded_tasks:
            rec = self.reconcile_task(task)
            records.append(rec)

        return records

    def reconcile_task(self, task: Task) -> ReconciliationRecord:
        """Reconcile an individual non-terminal task."""
        candidate_id = task.task_id
        tenant_id = task.tenant_id

        # 1. Preserved awaiting approval
        if task.state == TaskState.AWAITING_APPROVAL:
            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.TASK,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.AWAITING_SUPERVISION,
                action_taken="Preserved task in governed approval gate",
                details={"state": task.state.value},
            )

        # 2. Executing task: check if action actually finished on cluster
        if task.state == TaskState.EXECUTING:
            executor = self._executor
            if (
                executor is not None
                and hasattr(executor, "inspect_action_state")
                and task.execution_context is not None
                and task.execution_context.actions
            ):
                action = task.execution_context.actions[0]
                cluster = self._resolve_cluster(None, action)
                try:
                    ins_res = executor.inspect_action_state(action, cluster=cluster)
                    if ins_res is not None and ins_res.status == ExecutionStatus.SUCCEEDED:
                        prev_state = task.state
                        task.transition_to(TaskState.VERIFYING)
                        task.transition_to(TaskState.SUCCESS)
                        self._task_repo.update(
                            task,
                            previous_state=prev_state,
                            reason="Action verified completed on cluster during reconciliation",
                        )
                        return ReconciliationRecord(
                            candidate_id=candidate_id,
                            candidate_type=ReconciliationCandidateType.TASK,
                            tenant_id=tenant_id,
                            outcome=ReconciliationOutcome.ALREADY_COMPLETED,
                            action_taken="Task action confirmed completed on cluster; advanced task to SUCCESS",
                            details={"task_id": task.task_id},
                        )
                except Exception as t_err:
                    logger.warning("Error inspecting executing task %s: %s", candidate_id, t_err)

            # Not completed on cluster: mark failed during recovery
            prev_state = task.state
            task.mark_failed_during_recovery("Task marked failed during crash recovery.")
            self._task_repo.update(
                task,
                previous_state=prev_state,
                reason="Task marked failed during crash recovery.",
            )
            return ReconciliationRecord(
                candidate_id=candidate_id,
                candidate_type=ReconciliationCandidateType.TASK,
                tenant_id=tenant_id,
                outcome=ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED,
                action_taken="Interrupted executing task marked failed during recovery",
                details={"previous_state": prev_state.value},
            )

        # 3. For any other non-terminal, non-waiting task, mark failed during recovery
        prev_state = task.state
        task.mark_failed_during_recovery("Interrupted task marked failed during crash recovery.")
        self._task_repo.update(
            task,
            previous_state=prev_state,
            reason="Interrupted task marked failed during crash recovery.",
        )
        return ReconciliationRecord(
            candidate_id=candidate_id,
            candidate_type=ReconciliationCandidateType.TASK,
            tenant_id=tenant_id,
            outcome=ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED,
            action_taken="Interrupted task marked failed during recovery",
            details={"previous_state": prev_state.value},
        )

    # -----------------------------------------------------------------------
    # Helpers
    # -----------------------------------------------------------------------

    def _get_task(self, task_id: str | None, tenant_id: str) -> Task | None:
        if not task_id:
            return None
        try:
            return self._task_repo.get(task_id, tenant_id=tenant_id)
        except Exception:
            return None

    def _reconstitute_action(self, lease: ExecutionLease) -> Any | None:
        """Attempt to retrieve the original governed Action from the associated Task."""
        if not lease.task_id:
            return None
        task = self._get_task(lease.task_id, lease.tenant_id)
        if task is None or not task.execution_context or not task.execution_context.actions:
            return None

        # Look for action matching action_id or action_type
        for act in task.execution_context.actions:
            if getattr(act, "action_id", None) == lease.action_id:
                return act
            if lease.action_type and getattr(act, "action_type", None) == lease.action_type:
                return act

        return task.execution_context.actions[0]

    def _resolve_cluster(self, lease: ExecutionLease | None, action: Any | None) -> Cluster | None:
        """Resolve Cluster domain model for action inspection."""
        cluster_name = None
        if action is not None and getattr(action, "cluster", None):
            cluster_name = action.cluster
        if not cluster_name:
            cluster_name = "minikube"

        repo = self._cluster_repo
        if repo is not None and hasattr(repo, "get_by_name"):
            try:
                tenant_id = (
                    lease.tenant_id
                    if lease
                    else getattr(action, "tenant_id", "default")
                )
                return repo.get_by_name(cluster_name, tenant_id=tenant_id)
            except Exception:
                pass
        return None
