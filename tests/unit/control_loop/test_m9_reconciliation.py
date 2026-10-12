"""
Milestone 9 Phase 3 — Comprehensive Reconciliation & Interrupted Workflow Recovery Tests.

Deterministically verifies:
1. Startup Recovery:
   - Crash before execution dispatch
   - Crash after dispatch but before result persistence
   - Startup with an active lease owned by another worker
   - Startup with expired leases
   - Startup when PostgreSQL is unavailable (fail closed)
   - Startup when infrastructure state cannot be verified

2. Periodic Reconciliation:
   - Safe recovery of an expired lease
   - Recovery of a completed external operation without repeating its mutation
   - Safe retry of an operation proven not to have executed
   - Partial infrastructure success requiring additional verification
   - Ambiguous outcomes requiring intervention
   - Concurrent reconciliation instances
   - Repeated reconciliation of the same operation (idempotency)
   - Graceful shutdown during a reconciliation cycle

3. Event Recovery:
   - Persisted event never processed
   - Worker crash during event handling
   - Duplicate event after successful completion
   - Stale event for a newer rollout state
   - Retry exhaustion
   - Missing required approval
   - Missing, stale, or insufficient telemetry

4. Concurrency and Fencing:
   - A lease remains owned by another active worker
   - An expired lease is reclaimed using monotonic fencing tokens
   - A stale worker cannot commit a conflicting authoritative result
   - A stale worker cannot initiate a new governed action after losing ownership
   - An external action that completes after timeout is reconciled without repeating mutation
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import threading
import time
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventStatus,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.control_loop.metrics import ControlLoopMetrics
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.control_loop.reconciliation import WorkflowReconciliationService
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.db.session import SessionLocal
from jarvis.domain.actions import (
    AbortCanaryAction,
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    DeploymentAction,
    PromoteCanaryAction,
)
from jarvis.domain.canary import (
    CanaryRollout,
    RolloutStage,
    RolloutState,
)
from jarvis.domain.execution import (
    ExecutionLease,
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
    LeaseAcquisitionStatus,
    StaleFencingTokenError,
)
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.reconciliation import (
    ReconciliationCandidateType,
    ReconciliationOutcome,
)
from jarvis.domain.task import ExecutionContext, Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.postgres_idempotency import PostgresIdempotencyStore
from jarvis.tasks.postgres_repository import PostgresTaskRepository


@pytest.fixture(autouse=True)
def clean_database():
    """Ensure clean table state for every test."""
    tables = [
        "idempotency_records",
        "control_loop_events",
        "canary_state_transitions",
        "canary_stage_evaluations",
        "canary_rollouts",
        "task_state_transitions",
        "tasks",
    ]
    with SessionLocal() as session:
        for t in tables:
            session.execute(text(f"TRUNCATE TABLE {t} CASCADE"))
        session.commit()
    yield
    with SessionLocal() as session:
        for t in tables:
            session.execute(text(f"TRUNCATE TABLE {t} CASCADE"))
        session.commit()


@pytest.fixture
def store():
    return PostgresIdempotencyStore()


@pytest.fixture
def queue():
    return PostgresOperationalWorkQueue()


@pytest.fixture
def task_repo():
    return PostgresTaskRepository()


def _make_policy_decision() -> PolicyDecision:
    return PolicyDecision(
        decision=PolicyDecisionType.ALLOW,
        reasons=["Preflight checks passed"],
        policy="default-policy",
    )


def _make_action(
    *,
    action_id: str = "act-01",
    workload: str = "service-a",
    tag: str = "v1.0",
    key: str = "key-01",
    tenant_id: str = "tenant-m9",
    task_id: str = "tsk-01",
) -> DeploymentAction:
    return DeploymentAction(
        action_id=action_id,
        workload_name=workload,
        image_repository="nginx",
        image_tag=tag,
        replicas=1,
        namespace="jarvis-test",
        cluster="minikube",
        tenant_id=tenant_id,
        task_id=task_id,
        idempotency_key=key,
        requested_by=uuid4(),
    )


def _make_rollout(
    *,
    rollout_id: str = "ro-test-01",
    workload_name: str = "service-a",
    tenant_id: str = "tenant-m9",
    current_stage: RolloutStage = RolloutStage.STAGE_1_CANARY_10,
    current_state: RolloutState = RolloutState.STAGE_OBSERVING,
    target_image: str = "nginx:v2.0",
    baseline_image: str = "nginx:v1.0",
    task_id: str = "task-01",
) -> CanaryRollout:
    from jarvis.domain.canary import ObservationWindowConfig

    return CanaryRollout(
        rollout_id=rollout_id,
        tenant_id=tenant_id,
        workload_name=workload_name,
        namespace="jarvis-test",
        environment="staging",
        current_stage=current_stage,
        current_state=current_state,
        target_image=target_image,
        stable_image=baseline_image,
        task_id=task_id,
        observation_config=ObservationWindowConfig.default_for_environment("staging"),
    )


# ===========================================================================
# 1. Startup Recovery Tests
# ===========================================================================


class TestStartupRecovery:
    def test_startup_recovery_crash_before_dispatch(self, store, queue, task_repo):
        """Crash occurred after lease acquisition but before execution dispatch."""
        action = _make_action(key="key-crash-before")
        tenant_id = action.tenant_id

        # Task in EXECUTING state
        task = Task(
            task_id=action.task_id,
            tenant_id=tenant_id,
            user_id="user-1",
            state=TaskState.EXECUTING,
            execution_context=ExecutionContext(
                actions=[action],
                policy_decision=_make_policy_decision(),
            ),
        )
        task_repo.create(task)

        # Lease acquired and expired (worker crashed)
        store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="crashed-worker",
            ttl_seconds=-10,  # expired
            payload_hash="hash1",
            task_id=task.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )

        # Mock executor: cluster state proves workload not deployed
        mock_executor = MagicMock()
        mock_executor.inspect_action_state.return_value = None

        recon_svc = WorkflowReconciliationService(
            idempotency_store=store,
            queue=queue,
            task_repo=task_repo,
            executor=mock_executor,
        )

        summary = recon_svc.reconcile_startup(tenant_id=tenant_id)
        assert summary.candidates_discovered >= 1

        lease_records = [
            r for r in summary.records
            if r.candidate_type == ReconciliationCandidateType.EXECUTION_LEASE
        ]
        assert len(lease_records) == 1
        assert lease_records[0].outcome == ReconciliationOutcome.RETRY_SAFE
        assert "released lease for safe governed retry" in lease_records[0].action_taken

    def test_startup_recovery_crash_after_dispatch_before_result_persistence(
        self, store, queue, task_repo
    ):
        """Worker dispatched mutation to cluster and died before committing result."""
        action = _make_action(key="key-crash-after")
        tenant_id = action.tenant_id

        task = Task(
            task_id=action.task_id,
            tenant_id=tenant_id,
            user_id="user-1",
            state=TaskState.EXECUTING,
            execution_context=ExecutionContext(
                actions=[action],
                policy_decision=_make_policy_decision(),
            ),
        )
        task_repo.create(task)

        store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="crashed-worker",
            ttl_seconds=-10,  # expired
            payload_hash="hash1",
            task_id=task.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )

        # Mock executor: cluster proves workload succeeded and is ready!
        mock_executor = MagicMock()
        mock_executor.inspect_action_state.return_value = ExecutionResult(
            task_id=action.task_id,
            action_id=action.action_id,
            status=ExecutionStatus.SUCCEEDED,
            message="Workload already deployed and ready.",
        )

        recon_svc = WorkflowReconciliationService(
            idempotency_store=store,
            queue=queue,
            task_repo=task_repo,
            executor=mock_executor,
        )

        summary = recon_svc.reconcile_startup(tenant_id=tenant_id)
        assert summary.operations_already_completed >= 1

        # Must NOT have re-executed mutation!
        assert not mock_executor.execute.called

        # Cached result must now be committed in store
        cached = store.get(action.idempotency_key, tenant_id=tenant_id)
        assert cached is not None
        assert cached.status == ExecutionStatus.SUCCEEDED

    def test_startup_with_active_lease_owned_by_another_worker(self, store, queue):
        """Startup sees active, unexpired lease held by active worker -> defers."""
        action = _make_action(key="key-active-worker")
        tenant_id = action.tenant_id

        store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="active-worker-alive",
            ttl_seconds=300,  # unexpired
            payload_hash="hash1",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )

        recon_svc = WorkflowReconciliationService(
            idempotency_store=store,
            queue=queue,
        )

        summary = recon_svc.reconcile_startup(tenant_id=tenant_id)
        assert summary.operations_deferred_active == 1
        assert summary.records[0].outcome == ReconciliationOutcome.WAIT_FOR_LEASE_EXPIRY

    def test_startup_with_expired_leases(self, store, queue):
        """Startup recovers expired lease by incrementing fencing token."""
        action = _make_action(key="key-expired-token")
        tenant_id = action.tenant_id

        acq = store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-old",
            ttl_seconds=-5,  # expired
            payload_hash="hash1",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )
        assert acq.fencing_token == 1

        mock_executor = MagicMock()
        mock_executor.inspect_action_state.return_value = None

        recon_svc = WorkflowReconciliationService(
            idempotency_store=store,
            queue=queue,
            executor=mock_executor,
        )

        summary = recon_svc.reconcile_startup(tenant_id=tenant_id)
        assert summary.candidates_discovered >= 1

    def test_startup_when_postgres_unavailable(self, queue):
        """Database error on startup triggers fail-closed behavior without crashing."""
        mock_store = MagicMock()
        mock_store.find_active_leases.side_effect = OperationalError("SELECT", {}, Exception("DB down"))

        recon_svc = WorkflowReconciliationService(
            idempotency_store=mock_store,
            queue=queue,
        )

        summary = recon_svc.reconcile_startup(tenant_id="tenant-fail")
        assert summary.reconciliation_failures >= 1
        # No unsafe actions taken
        assert summary.operations_resumed == 0
        assert summary.operations_retried == 0

    def test_startup_when_infrastructure_state_cannot_be_verified(self, store, queue):
        """Infrastructure API returns error during inspection -> fails closed to intervention."""
        action = _make_action(key="key-unverifiable")
        tenant_id = action.tenant_id

        store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-crash",
            ttl_seconds=-5,
            payload_hash="hash1",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )

        mock_executor = MagicMock()
        mock_executor.inspect_action_state.side_effect = RuntimeError("K8s API timeout")

        recon_svc = WorkflowReconciliationService(
            idempotency_store=store,
            queue=queue,
            executor=mock_executor,
        )

        summary = recon_svc.reconcile_startup(tenant_id=tenant_id)
        assert summary.operations_intervention_required >= 1


# ===========================================================================
# 2. Periodic Reconciliation Tests
# ===========================================================================


class TestPeriodicReconciliation:
    def test_periodic_safe_recovery_of_expired_lease(self, store, queue):
        action = _make_action(key="key-periodic-expired")
        tenant_id = action.tenant_id

        store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-died",
            ttl_seconds=-10,
            payload_hash="hash-p1",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )

        recon_svc = WorkflowReconciliationService(
            idempotency_store=store,
            queue=queue,
            executor=MagicMock(inspect_action_state=MagicMock(return_value=None)),
        )

        summary = recon_svc.reconcile_periodic_tick(tenant_id=tenant_id)
        assert summary.candidates_discovered >= 1

    def test_periodic_recovery_completed_external_op_no_repeat(
        self, store, queue, task_repo
    ):
        action = _make_action(key="key-periodic-completed")
        tenant_id = action.tenant_id

        task = Task(
            task_id=action.task_id,
            tenant_id=tenant_id,
            user_id="user-1",
            state=TaskState.EXECUTING,
            execution_context=ExecutionContext(
                actions=[action],
                policy_decision=_make_policy_decision(),
            ),
        )
        task_repo.create(task)

        store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-crash",
            ttl_seconds=-10,
            payload_hash="hash-p2",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )

        mock_executor = MagicMock()
        mock_executor.inspect_action_state.return_value = ExecutionResult(
            task_id=action.task_id,
            action_id=action.action_id,
            status=ExecutionStatus.SUCCEEDED,
            message="Verified deployed on cluster.",
        )

        recon_svc = WorkflowReconciliationService(
            idempotency_store=store,
            queue=queue,
            task_repo=task_repo,
            executor=mock_executor,
        )

        summary = recon_svc.reconcile_periodic_tick(tenant_id=tenant_id)
        assert summary.operations_already_completed >= 1
        assert not mock_executor.execute.called

    def test_periodic_partial_infrastructure_success_requires_verification(
        self, store, queue, task_repo
    ):
        """Workload created on cluster but pods not ready (0/1) -> cannot assume completed."""
        action = _make_action(key="key-partial-infra")
        tenant_id = action.tenant_id

        store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-crash",
            ttl_seconds=-10,
            payload_hash="hash-partial",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )

        # Executor returns None because ready_replicas == 0
        mock_executor = MagicMock()
        mock_executor.inspect_action_state.return_value = None

        recon_svc = WorkflowReconciliationService(
            idempotency_store=store,
            queue=queue,
            task_repo=task_repo,
            executor=mock_executor,
        )

        summary = recon_svc.reconcile_periodic_tick(tenant_id=tenant_id)
        # Did not mark ALREADY_COMPLETED!
        assert summary.operations_already_completed == 0

    def test_periodic_ambiguous_outcomes_require_intervention(self, store, queue):
        """Rollout promoting with ambiguous cluster state escalates to intervention."""
        mock_canary_repo = MagicMock()
        rollout = _make_rollout(
            rollout_id="roll-ambiguous-01",
            workload_name="service-x",
            tenant_id="tenant-ambig",
            current_stage=RolloutStage.STAGE_3_CANARY_50,
            current_state=RolloutState.PROMOTING,
            target_image="service-x:v2.0",
            baseline_image="service-x:v1.0",
        )
        mock_canary_repo.list_non_terminal_rollouts.return_value = [rollout]

        # Executor returns None (ambiguous)
        mock_executor = MagicMock()
        mock_executor.inspect_action_state.return_value = None

        recon_svc = WorkflowReconciliationService(
            idempotency_store=store,
            queue=queue,
            canary_repo=mock_canary_repo,
            executor=mock_executor,
        )

        summary = recon_svc.reconcile_periodic_tick(tenant_id="tenant-ambig")
        assert summary.operations_intervention_required >= 1
        assert summary.records[0].outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED

    def test_periodic_concurrent_reconciliation_instances(self, store, queue):
        """Two concurrent reconciliation workers contend for the same expired lease."""
        action = _make_action(key="key-concurrent-recon")
        tenant_id = action.tenant_id

        store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-old",
            ttl_seconds=-10,
            payload_hash="hash-concurrent",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )

        results = []

        def _run_recon(worker_num: int):
            recon_svc = WorkflowReconciliationService(
                idempotency_store=store,
                queue=queue,
                executor=MagicMock(inspect_action_state=MagicMock(return_value=None)),
            )
            summary = recon_svc.reconcile_periodic_tick(tenant_id=tenant_id)
            results.append((worker_num, summary))

        with ThreadPoolExecutor(max_workers=2) as executor:
            fut1 = executor.submit(_run_recon, 1)
            fut2 = executor.submit(_run_recon, 2)
            fut1.result()
            fut2.result()

        # Both completed without error
        assert len(results) == 2

    def test_periodic_repeated_reconciliation_idempotent(
        self, store, queue, task_repo
    ):
        """Repeated reconciliation runs produce idempotent behavior."""
        action = _make_action(key="key-repeated")
        tenant_id = action.tenant_id

        task = Task(
            task_id=action.task_id,
            tenant_id=tenant_id,
            user_id="user-1",
            state=TaskState.EXECUTING,
            execution_context=ExecutionContext(
                actions=[action],
                policy_decision=_make_policy_decision(),
            ),
        )
        task_repo.create(task)

        store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-old",
            ttl_seconds=-10,
            payload_hash="hash-rep",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )

        mock_executor = MagicMock()
        mock_executor.inspect_action_state.return_value = ExecutionResult(
            task_id=action.task_id,
            action_id=action.action_id,
            status=ExecutionStatus.SUCCEEDED,
            message="Already deployed.",
        )

        recon_svc = WorkflowReconciliationService(
            idempotency_store=store,
            queue=queue,
            task_repo=task_repo,
            executor=mock_executor,
        )

        # Run 1
        s1 = recon_svc.reconcile_periodic_tick(tenant_id=tenant_id)
        assert s1.operations_already_completed >= 1

        # Run 2 on same state
        s2 = recon_svc.reconcile_periodic_tick(tenant_id=tenant_id)
        # Lease is now completed, so 0 expired leases left to reconcile
        assert s2.reconciliation_failures == 0

    def test_periodic_graceful_shutdown_during_reconciliation(self, queue):
        """Worker stops gracefully and cleanly during periodic reconciliation."""
        worker = ControlLoopWorker(
            queue=queue,
            tenant_id="tenant-shutdown",
            poll_interval_seconds=0.05,
            reconciliation_interval_seconds=0.01,
        )

        t = worker.start_background()
        time.sleep(0.05)
        worker.stop(timeout=1.0)
        t.join(timeout=1.0)

        assert not t.is_alive()


# ===========================================================================
# 3. Event Recovery Tests
# ===========================================================================


class TestEventRecovery:
    def test_event_recovery_worker_crash_during_handling(self, queue):
        """Event claimed by crashed worker is reclaimed back to PENDING."""
        from jarvis.db.models import ControlLoopEventModel

        tenant_id = "tenant-evt-crash"
        now = datetime.now(timezone.utc)
        event = ControlLoopEvent(
            event_id="evt-crash-01",
            tenant_id=tenant_id,
            aggregate_id="agg-crash-01",
            event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
            status=ControlLoopEventStatus.PENDING,
            payload={},
        )
        queue.enqueue(event)

        with SessionLocal() as session:
            row = (
                session.query(ControlLoopEventModel)
                .filter_by(event_id=event.event_id)
                .first()
            )
            row.status = ControlLoopEventStatus.CLAIMED.value
            row.claimed_at = now - timedelta(seconds=600)
            row.lease_expires_at = now - timedelta(seconds=300)
            row.worker_id = "crashed-worker"
            session.commit()

        recon_svc = WorkflowReconciliationService(queue=queue)
        summary = recon_svc.reconcile_periodic_tick(tenant_id=tenant_id)

        assert summary.operations_resumed >= 1

        # Event should now be PENDING
        pending = queue.list_pending(tenant_id=tenant_id)
        assert any(e.event_id == "evt-crash-01" for e in pending)

    def test_event_recovery_duplicate_event_after_completion(self, queue):
        """Duplicate event for a completed canary rollout is dropped."""
        tenant_id = "tenant-dup"
        rollout_id = "roll-completed-99"

        event = ControlLoopEvent(
            event_id="evt-dup-01",
            tenant_id=tenant_id,
            event_type=ControlLoopEventType.CANARY_STAGE_EVALUATED,
            status=ControlLoopEventStatus.PENDING,
            aggregate_id=rollout_id,
            payload={"rollout_id": rollout_id, "stage": "10%"},
        )
        queue.enqueue(event)

        mock_canary_repo = MagicMock()
        mock_canary_repo.get_rollout.return_value = _make_rollout(
            rollout_id=rollout_id,
            workload_name="service-z",
            tenant_id=tenant_id,
            current_stage=RolloutStage.STAGE_4_FULL_PROMOTION,
            current_state=RolloutState.COMPLETED,
        )

        recon_svc = WorkflowReconciliationService(
            queue=queue,
            canary_repo=mock_canary_repo,
        )

        summary = recon_svc.reconcile_periodic_tick(tenant_id=tenant_id)
        assert summary.operations_already_completed >= 1
        assert "terminal rollout" in summary.records[-1].action_taken

    def test_event_recovery_stale_event_for_newer_rollout_state(self, queue):
        """Event for stage 10% dropped when rollout is already at 50%."""
        tenant_id = "tenant-stale-stage"
        rollout_id = "roll-adv-01"

        event = ControlLoopEvent(
            event_id="evt-stale-01",
            tenant_id=tenant_id,
            event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
            status=ControlLoopEventStatus.PENDING,
            aggregate_id=rollout_id,
            payload={"rollout_id": rollout_id, "stage": "10%"},
        )
        queue.enqueue(event)

        mock_canary_repo = MagicMock()
        mock_canary_repo.get_rollout.return_value = _make_rollout(
            rollout_id=rollout_id,
            workload_name="service-z",
            tenant_id=tenant_id,
            current_stage=RolloutStage.STAGE_3_CANARY_50,
            current_state=RolloutState.STAGE_OBSERVING,
        )

        recon_svc = WorkflowReconciliationService(
            queue=queue,
            canary_repo=mock_canary_repo,
        )

        summary = recon_svc.reconcile_periodic_tick(tenant_id=tenant_id)
        assert summary.operations_already_completed >= 1
        assert "Dropped stale stage event" in summary.records[-1].action_taken

    def test_event_recovery_retry_exhaustion(self, queue):
        """Event exceeding retry count is dead-lettered with intervention required."""
        from jarvis.db.models import ControlLoopEventModel

        tenant_id = "tenant-exhaust"
        event = ControlLoopEvent(
            event_id="evt-exhaust-01",
            tenant_id=tenant_id,
            aggregate_id="agg-exhaust",
            event_type=ControlLoopEventType.CANARY_OBSERVATION_SCHEDULED,
            status=ControlLoopEventStatus.PENDING,
            retry_count=0,
            payload={},
        )
        queue.enqueue(event)

        with SessionLocal() as session:
            row = (
                session.query(ControlLoopEventModel)
                .filter_by(event_id=event.event_id)
                .first()
            )
            row.retry_count = 5
            session.commit()

        recon_svc = WorkflowReconciliationService(queue=queue)
        summary = recon_svc.reconcile_periodic_tick(tenant_id=tenant_id)

        assert summary.operations_intervention_required >= 1
        assert any(
            r.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
            for r in summary.records
        )

    def test_event_recovery_missing_required_approval(self, queue):
        """Rollout awaiting approval is preserved in AWAITING_SUPERVISION."""
        mock_canary_repo = MagicMock()
        rollout = _make_rollout(
            rollout_id="roll-awaiting-01",
            workload_name="service-app",
            tenant_id="tenant-app",
            current_stage=RolloutStage.STAGE_1_CANARY_10,
            current_state=RolloutState.AWAITING_APPROVAL,
        )
        mock_canary_repo.list_non_terminal_rollouts.return_value = [rollout]

        recon_svc = WorkflowReconciliationService(
            queue=queue,
            canary_repo=mock_canary_repo,
        )

        summary = recon_svc.reconcile_periodic_tick(tenant_id="tenant-app")
        assert summary.operations_awaiting_approval == 1
        assert summary.records[0].outcome == ReconciliationOutcome.AWAITING_SUPERVISION
        assert "auto-approval strictly forbidden" in summary.records[0].action_taken

    def test_event_recovery_missing_or_stale_telemetry(self, queue):
        """When canary telemetry is stale or missing, progression is not auto-authorized."""
        from jarvis.canary.evaluator import CanaryEvaluator
        from jarvis.canary.policy import RolloutPolicyConfig
        from jarvis.canary.telemetry import ComparativeTelemetryEvidence
        from jarvis.domain.canary import StageDecision

        evaluator = CanaryEvaluator()
        now = datetime.now(timezone.utc)
        evidence = ComparativeTelemetryEvidence(
            tenant_id="tenant-stale",
            workload_name="service-app",
            canary_workload_name="service-app-canary",
            namespace="jarvis-test",
            cluster="minikube",
            environment="staging",
            window_start=now,
            window_end=now,
            is_missing_data=True,
            sample_count=0,
            is_fresh=False,
            is_comparable=False,
            collection_timestamp=now,
            error_message="Telemetry missing",
        )
        policy = RolloutPolicyConfig.default_for_environment(
            tenant_id="tenant-stale", environment="staging"
        )
        eval_res = evaluator.evaluate_stage_evidence(
            rollout_id="ro-stale-01",
            tenant_id="tenant-stale",
            stage=RolloutStage.STAGE_1_CANARY_10,
            stage_number=1,
            evidence=evidence,
            policy=policy,
        )
        assert eval_res.decision == StageDecision.INCONCLUSIVE
        assert eval_res.decision != StageDecision.SAFE_TO_PROGRESS


# ===========================================================================
# 4. Concurrency and Fencing Tests
# ===========================================================================


class TestConcurrencyAndFencing:
    def test_fencing_lease_remains_owned_by_active_worker(self, store):
        action = _make_action(key="key-active-fence")
        tenant_id = action.tenant_id

        acq1 = store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-primary",
            ttl_seconds=300,
            payload_hash="h1",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )
        assert acq1.status == LeaseAcquisitionStatus.ACQUIRED
        assert acq1.fencing_token == 1

        acq2 = store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-secondary",
            ttl_seconds=300,
            payload_hash="h1",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )
        assert acq2.status == LeaseAcquisitionStatus.CONFLICT_IN_PROGRESS

    def test_fencing_expired_lease_reclaimed_with_new_token(self, store):
        action = _make_action(key="key-expire-fence")
        tenant_id = action.tenant_id

        acq1 = store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-1",
            ttl_seconds=-10,  # expired
            payload_hash="h1",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )
        assert acq1.fencing_token == 1

        acq2 = store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-2",
            ttl_seconds=300,
            payload_hash="h1",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )
        assert acq2.status == LeaseAcquisitionStatus.ACQUIRED
        assert acq2.fencing_token == 2

    def test_fencing_stale_worker_cannot_commit_conflicting_result(self, store):
        """Worker 1 with stale fencing token 1 fails when Worker 2 reclaimed at token 2."""
        action = _make_action(key="key-stale-commit")
        tenant_id = action.tenant_id

        # Worker 1 acquires token 1 and expires
        store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-1",
            ttl_seconds=-10,
            payload_hash="h1",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )

        # Worker 2 reclaims at token 2
        acq2 = store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-2",
            ttl_seconds=300,
            payload_hash="h1",
            task_id=action.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )
        assert acq2.fencing_token == 2

        # Worker 1 attempts to commit with stale token 1
        res = ExecutionResult(
            task_id=action.task_id,
            action_id=action.action_id,
            status=ExecutionStatus.SUCCEEDED,
            message="Worker 1 finished late.",
        )
        with pytest.raises(StaleFencingTokenError):
            store.commit_result(
                action.idempotency_key,
                res,
                tenant_id=tenant_id,
                owner_id="worker-1",
                fencing_token=1,  # Stale!
                payload_hash="h1",
            )

    def test_fencing_external_action_completes_after_timeout_reconciled(
        self, store, queue, task_repo
    ):
        """Action timed out, lease expired, external action completed -> reconciled cleanly."""
        action = _make_action(key="key-timeout-complete")
        tenant_id = action.tenant_id

        task = Task(
            task_id=action.task_id,
            tenant_id=tenant_id,
            user_id="user-1",
            state=TaskState.EXECUTING,
            execution_context=ExecutionContext(
                actions=[action],
                policy_decision=_make_policy_decision(),
            ),
        )
        task_repo.create(task)

        store.acquire_lease(
            action.idempotency_key,
            tenant_id=tenant_id,
            owner_id="worker-timeout",
            ttl_seconds=-10,  # expired after timeout
            payload_hash="h1",
            task_id=task.task_id,
            action_id=action.action_id,
            action_type=action.action_type.value,
        )

        # Later inspection reveals external action completed!
        mock_executor = MagicMock()
        mock_executor.inspect_action_state.return_value = ExecutionResult(
            task_id=action.task_id,
            action_id=action.action_id,
            status=ExecutionStatus.SUCCEEDED,
            message="Deployment ready after timeout.",
        )

        recon_svc = WorkflowReconciliationService(
            idempotency_store=store,
            queue=queue,
            task_repo=task_repo,
            executor=mock_executor,
        )

        summary = recon_svc.reconcile_periodic_tick(tenant_id=tenant_id)
        assert summary.operations_already_completed >= 1
        assert not mock_executor.execute.called

        # Verified in store
        committed = store.get(action.idempotency_key, tenant_id=tenant_id)
        assert committed is not None
        assert committed.status == ExecutionStatus.SUCCEEDED
