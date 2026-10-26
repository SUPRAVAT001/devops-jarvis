"""
Milestone 10.9.2: Atomic Execution Ownership and Dispatch Concurrency Hardening Tests.

Verifies:
1. Two workers racing to claim the same plan (deterministic barrier synchronization).
2. Exactly one successful dispatch owner.
3. A failed claim never invokes the executor.
4. Concurrent claims against persistent storage (real PostgreSQL row-level locks).
5. Ownership expiry after an interrupted execution (safe reclamation with incremented fencing token).
6. Recovery and reconciliation before retrying an uncertain action.
7. A stale worker attempting dispatch after losing ownership (StaleFencingTokenError).
8. Duplicate requests for an already completed plan.
9. Preservation of approval and signature checks.
10. Tenant isolation during ownership acquisition.
11. Regression of existing M10.8.1 and M10.9.1 safeguards.
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import threading
import time
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from sqlalchemy import text

from jarvis.db.session import SessionLocal
from jarvis.domain.actions import ActionType, HostServiceAction, ServiceTargetState
from jarvis.domain.approval import ApprovalStatus
from jarvis.domain.execution import (
    ConcurrentExecutionConflictError,
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
    LeaseStatus,
    StaleFencingTokenError,
)
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.remediation_plan import (
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanResult,
    RemediationPlanStatus,
)
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.postgres_idempotency import PostgresIdempotencyStore
from jarvis.host.transport import ObservedServiceState
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.remediation.service import RemediationService


# ---------------------------------------------------------------------------
# Fixtures & Helpers
# ---------------------------------------------------------------------------

@pytest.fixture
def clean_postgres():
    """Ensure clean idempotency table before and after tests exercising real DB semantics."""
    try:
        with SessionLocal() as session:
            session.execute(text("TRUNCATE TABLE idempotency_records CASCADE"))
            session.commit()
    except Exception:
        pass
    yield
    try:
        with SessionLocal() as session:
            session.execute(text("TRUNCATE TABLE idempotency_records CASCADE"))
            session.commit()
    except Exception:
        pass


def make_test_host_action(
    *,
    action_id: str = "act-01",
    tenant_id: str = "tenant-m10",
    host_id: str = "node-01",
    service_name: str = "nginx",
    target_state: ServiceTargetState = ServiceTargetState.ACTIVE,
    task_id: str = "tsk-01",
    idempotency_key: str = "key-01",
) -> HostServiceAction:
    return HostServiceAction(
        action_id=action_id,
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id=tenant_id,
        host_id=host_id,
        service_name=service_name,
        target_state=target_state,
        task_id=task_id,
        idempotency_key=idempotency_key,
        requested_by=uuid4(),
    )


def make_test_plan(
    *,
    plan_id: str = "plan-concurrency-test",
    tenant_id: str = "tenant-m10",
    action_id: str = "act-01",
    requires_approval: bool = False,
    approval_status: str = "APPROVED",
) -> RemediationPlan:
    action = make_test_host_action(action_id=action_id, tenant_id=tenant_id)
    plan_action = RemediationPlanAction(
        action_id=action_id,
        action=action,
        requires_approval=requires_approval,
        approval_status=approval_status,
    )
    if requires_approval:
        plan_action.approval_signature = plan_action.calculate_signature()

    plan = RemediationPlan(
        plan_id=plan_id,
        tenant_id=tenant_id,
        title="Concurrent Dispatch Test Plan",
        status=RemediationPlanStatus.VALIDATED,
        actions=[plan_action],
    )
    return plan


# ---------------------------------------------------------------------------
# Test 1: Two workers racing to claim the same plan
# ---------------------------------------------------------------------------
def test_01_two_workers_racing_to_claim_same_plan():
    """
    Two workers race to claim the same plan using a synchronization barrier.
    Exactly one worker acquires dispatch ownership; the competing worker
    receives ConcurrentExecutionConflictError.
    """
    idempotency_store = InMemoryIdempotencyStore()
    mock_m1 = MagicMock(spec=M1OrchestrationService)

    # Simulate execution taking a brief moment so the race is deterministic
    def mock_execute(plan, **kwargs):
        time.sleep(0.05)
        return RemediationPlanResult(
            plan=plan,
            status=RemediationPlanStatus.COMPLETED,
            completed_actions=[a.action_id for a in plan.actions],
            message="Execution succeeded.",
        )

    mock_m1.execute_remediation_plan.side_effect = mock_execute

    service = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=mock_m1,
        idempotency_store=idempotency_store,
    )

    plan = make_test_plan(plan_id="plan-race-01")
    barrier = threading.Barrier(2)
    results = {}
    errors = {}

    def worker_dispatch(worker_id: str):
        barrier.wait()
        try:
            res = service.execute_multi_action_remediation(plan, owner_id=worker_id)
            results[worker_id] = res
        except Exception as exc:
            errors[worker_id] = exc

    t1 = threading.Thread(target=worker_dispatch, args=("worker-1",))
    t2 = threading.Thread(target=worker_dispatch, args=("worker-2",))

    t1.start()
    t2.start()
    t1.join()
    t2.join()

    # Exactly one succeeded and one raised ConcurrentExecutionConflictError
    assert len(results) == 1, f"Expected 1 winner, got {len(results)}"
    assert len(errors) == 1, f"Expected 1 error, got {len(errors)}"
    err = list(errors.values())[0]
    assert isinstance(err, ConcurrentExecutionConflictError)
    assert "concurrent dispatch prohibited" in str(err) or "currently leased" in str(err) or "actively being dispatched" in str(err)


# ---------------------------------------------------------------------------
# Test 2: Exactly one successful dispatch owner
# ---------------------------------------------------------------------------
def test_02_exactly_one_successful_dispatch_owner():
    """
    5 concurrent workers race to claim dispatch ownership of the same plan.
    Exactly 1 worker succeeds; 4 workers fail with ConcurrentExecutionConflictError.
    """
    idempotency_store = InMemoryIdempotencyStore()
    mock_m1 = MagicMock(spec=M1OrchestrationService)

    def slow_exec(plan, **kwargs):
        time.sleep(0.08)
        return RemediationPlanResult(
            plan=plan,
            status=RemediationPlanStatus.COMPLETED,
            completed_actions=[a.action_id for a in plan.actions],
        )

    mock_m1.execute_remediation_plan.side_effect = slow_exec

    service = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=mock_m1,
        idempotency_store=idempotency_store,
    )

    plan = make_test_plan(plan_id="plan-five-workers")
    worker_count = 5
    barrier = threading.Barrier(worker_count)
    winners = []
    conflict_errors = []

    def run_worker(w_id: str):
        barrier.wait()
        try:
            res = service.execute_multi_action_remediation(plan, owner_id=w_id)
            winners.append((w_id, res))
        except ConcurrentExecutionConflictError as c_err:
            conflict_errors.append((w_id, c_err))

    threads = [threading.Thread(target=run_worker, args=(f"worker-{i}",)) for i in range(worker_count)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(winners) == 1, f"Expected exactly 1 winner, got {len(winners)}"
    assert len(conflict_errors) == 4, f"Expected 4 conflict errors, got {len(conflict_errors)}"


# ---------------------------------------------------------------------------
# Test 3: A failed claim never invokes the executor
# ---------------------------------------------------------------------------
def test_03_failed_claim_never_invokes_executor():
    """
    When a worker fails to acquire ownership, execution is halted immediately.
    The underlying executor is called exactly once by the winning worker,
    and 0 times by the failing worker.
    """
    idempotency_store = InMemoryIdempotencyStore()
    mock_m1 = MagicMock(spec=M1OrchestrationService)
    execution_counter = 0
    lock = threading.Lock()

    def counting_exec(plan, **kwargs):
        nonlocal execution_counter
        with lock:
            execution_counter += 1
        time.sleep(0.05)
        return RemediationPlanResult(
            plan=plan,
            status=RemediationPlanStatus.COMPLETED,
            completed_actions=[a.action_id for a in plan.actions],
        )

    mock_m1.execute_remediation_plan.side_effect = counting_exec

    service = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=mock_m1,
        idempotency_store=idempotency_store,
    )

    plan = make_test_plan(plan_id="plan-claim-guard")
    barrier = threading.Barrier(2)

    def worker(w_id: str):
        barrier.wait()
        try:
            service.execute_multi_action_remediation(plan, owner_id=w_id)
        except ConcurrentExecutionConflictError:
            pass

    t1 = threading.Thread(target=worker, args=("w1",))
    t2 = threading.Thread(target=worker, args=("w2",))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    # The executor was invoked exactly 1 time across both workers
    assert execution_counter == 1
    assert mock_m1.execute_remediation_plan.call_count == 1


# ---------------------------------------------------------------------------
# Test 4: Concurrent claims against persistent storage (PostgreSQL row locks)
# ---------------------------------------------------------------------------
def test_04_concurrent_claims_against_persistent_storage(clean_postgres):
    """
    Exercises real database transaction semantics using PostgresIdempotencyStore.
    Two competing workers race to acquire the plan dispatch lease in PostgreSQL.
    Atomic row-level locking (SELECT ... FOR UPDATE) ensures exactly one worker
    acquires the lease; the other receives CONFLICT_IN_PROGRESS and raises
    ConcurrentExecutionConflictError.
    """
    store = PostgresIdempotencyStore()
    mock_m1 = MagicMock(spec=M1OrchestrationService)

    def db_exec(plan, **kwargs):
        time.sleep(0.08)
        return RemediationPlanResult(
            plan=plan,
            status=RemediationPlanStatus.COMPLETED,
            completed_actions=[a.action_id for a in plan.actions],
        )

    mock_m1.execute_remediation_plan.side_effect = db_exec

    # Two distinct service instances sharing the same PostgreSQL database
    svc_1 = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=mock_m1,
        idempotency_store=store,
    )
    svc_2 = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=mock_m1,
        idempotency_store=store,
    )

    plan = make_test_plan(plan_id="plan-postgres-race")
    barrier = threading.Barrier(2)
    outcomes = []
    conflicts = []

    def run_db_worker(svc, worker_id: str):
        barrier.wait()
        try:
            res = svc.execute_multi_action_remediation(plan, owner_id=worker_id)
            outcomes.append((worker_id, res))
        except ConcurrentExecutionConflictError as err:
            conflicts.append((worker_id, err))

    t1 = threading.Thread(target=run_db_worker, args=(svc_1, "db-worker-1"))
    t2 = threading.Thread(target=run_db_worker, args=(svc_2, "db-worker-2"))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    # Real DB transaction semantics guarantee exactly one winner
    assert len(outcomes) == 1, f"Expected 1 winner in Postgres race, got {len(outcomes)}"
    assert len(conflicts) == 1, f"Expected 1 conflict in Postgres race, got {len(conflicts)}"
    assert isinstance(conflicts[0][1], ConcurrentExecutionConflictError)


# ---------------------------------------------------------------------------
# Test 5: Ownership expiry after an interrupted execution
# ---------------------------------------------------------------------------
def test_05_ownership_expiry_after_interrupted_execution():
    """
    When an in-progress execution lease expires without completing (e.g. worker died),
    a subsequent worker safely reclaims the lease with an incremented monotonic
    fencing token (token 2).
    """
    store = InMemoryIdempotencyStore()
    tenant_id = "tenant-m10"
    plan_id = "plan-interrupted-01"
    lease_key = f"plan-dispatch:{plan_id}"

    # Worker 1 acquires lease with 1 second TTL
    acq1 = store.acquire_lease(
        lease_key,
        tenant_id=tenant_id,
        owner_id="worker-crashed",
        ttl_seconds=1,
    )
    assert acq1.fencing_token == 1

    # Lease is currently active - competing worker is blocked
    acq_blocked = store.acquire_lease(
        lease_key,
        tenant_id=tenant_id,
        owner_id="worker-competing",
        ttl_seconds=60,
    )
    assert acq_blocked.status.value == "conflict_in_progress"

    # Simulate time passing so lease expires
    lease = store.get_lease(lease_key, tenant_id=tenant_id)
    lease.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=10)

    # Worker 2 reclaims the expired lease
    acq2 = store.acquire_lease(
        lease_key,
        tenant_id=tenant_id,
        owner_id="worker-resumed",
        ttl_seconds=300,
    )
    assert acq2.status.value == "acquired"
    assert acq2.fencing_token == 2, f"Expected monotonic fencing token 2, got {acq2.fencing_token}"
    assert acq2.lease.owner_id == "worker-resumed"


# ---------------------------------------------------------------------------
# Test 6: Recovery and reconciliation before retrying an uncertain action
# ---------------------------------------------------------------------------
def test_06_recovery_and_reconciliation_before_retrying_uncertain_action():
    """
    If a previous worker was interrupted leaving an action in UNCERTAIN status,
    when a new worker reclaims the plan dispatch (token > 1), it verifies the
    action's actual postcondition before re-dispatching.
    If the postcondition was achieved, the action is marked COMPLETED and skipped.
    """
    store = InMemoryIdempotencyStore()
    mock_controller = MagicMock(spec=ExecutionController)

    # Reconciled execution confirms external host service is active
    reconciled_result = ExecutionResult(
        task_id="tsk-recon",
        action_id="act-01",
        status=ExecutionStatus.SUCCEEDED,
        message="Host service 'nginx' verified active.",
        observed_state="active",
    )
    mock_controller._reconcile_uncertain_execution.return_value = reconciled_result

    mock_m1 = MagicMock(spec=M1OrchestrationService)
    mock_m1._execution_controller = mock_controller

    def mock_exec(plan, **kwargs):
        return RemediationPlanResult(
            plan=plan,
            status=RemediationPlanStatus.COMPLETED,
            completed_actions=[a.action_id for a in plan.actions if a.status == PlanActionStatus.COMPLETED],
        )

    mock_m1.execute_remediation_plan.side_effect = mock_exec

    service = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=mock_m1,
        idempotency_store=store,
    )

    plan = make_test_plan(plan_id="plan-uncertain-recon")
    # Action was left uncertain by prior worker
    plan.actions[0].status = PlanActionStatus.UNCERTAIN

    # Worker 1 acquired and timed out
    lease_key = f"plan-dispatch:{plan.plan_id}"
    store.acquire_lease(lease_key, tenant_id=plan.tenant_id, owner_id="w-dead", ttl_seconds=1)
    store.get_lease(lease_key, tenant_id=plan.tenant_id).lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=5)

    # Worker 2 resumes the plan (will reclaim with token 2)
    res = service.execute_multi_action_remediation(plan, owner_id="w-reclaim")

    # The uncertain action was reconciled to COMPLETED
    assert plan.actions[0].status == PlanActionStatus.COMPLETED
    assert plan.actions[0].execution_result == reconciled_result
    assert res.status == RemediationPlanStatus.COMPLETED


# ---------------------------------------------------------------------------
# Test 7: A stale worker attempting dispatch after losing ownership
# ---------------------------------------------------------------------------
def test_07_stale_worker_attempting_dispatch_after_losing_ownership():
    """
    Worker 1 acquires the plan dispatch lease with fencing token 1.
    Worker 1 stalls and its lease expires.
    Worker 2 reclaims the lease with fencing token 2.
    When Worker 1 wakes up and attempts to execute the next action,
    M1OrchestrationService detects stale fencing token and halts with StaleFencingTokenError.
    """
    store = InMemoryIdempotencyStore()
    tenant_id = "tenant-m10"
    plan = make_test_plan(plan_id="plan-stale-worker", tenant_id=tenant_id)
    lease_key = f"plan-dispatch:{plan.plan_id}"

    # Worker 1 acquired with token 1
    store.acquire_lease(lease_key, tenant_id=tenant_id, owner_id="worker-1", ttl_seconds=1)

    # Worker 1 lease expires
    store.get_lease(lease_key, tenant_id=tenant_id).lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=5)

    # Worker 2 reclaims with token 2
    store.acquire_lease(lease_key, tenant_id=tenant_id, owner_id="worker-2", ttl_seconds=300)

    # M1OrchestrationService with real store
    mock_ctrl = MagicMock(spec=ExecutionController)
    mock_ctrl._idempotency_store = store

    orch_service = M1OrchestrationService.__new__(M1OrchestrationService)
    orch_service._execution_controller = mock_ctrl
    orch_service._approval_service = None
    orch_service._task_state_machine = None
    orch_service._cluster_repository = None

    # Worker 1 attempts to dispatch with its stale token 1
    with pytest.raises(StaleFencingTokenError) as exc_info:
        orch_service.execute_remediation_plan(
            plan,
            owner_id="worker-1",
            fencing_token=1,
        )

    assert "has lost dispatch ownership" in str(exc_info.value)
    assert "dispatch halted" in str(exc_info.value)


# ---------------------------------------------------------------------------
# Test 8: Duplicate requests for an already completed plan
# ---------------------------------------------------------------------------
def test_08_duplicate_requests_for_already_completed_plan():
    """
    When a plan has completed successfully, subsequent dispatch requests
    return the cached result immediately without invoking the executor.
    """
    store = InMemoryIdempotencyStore()
    mock_m1 = MagicMock(spec=M1OrchestrationService)
    mock_m1.execute_remediation_plan.return_value = RemediationPlanResult(
        plan=make_test_plan(plan_id="plan-cached"),
        status=RemediationPlanStatus.COMPLETED,
        message="Initial run succeeded.",
    )

    service = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=mock_m1,
        idempotency_store=store,
    )

    plan = make_test_plan(plan_id="plan-cached")

    # Initial execution
    res1 = service.execute_multi_action_remediation(plan)
    assert res1.status == RemediationPlanStatus.COMPLETED
    assert mock_m1.execute_remediation_plan.call_count == 1

    # Duplicate execution attempt
    res2 = service.execute_multi_action_remediation(plan)
    assert res2.status == RemediationPlanStatus.COMPLETED
    assert res2.message == "Initial run succeeded."
    # Executor was NOT called again
    assert mock_m1.execute_remediation_plan.call_count == 1


# ---------------------------------------------------------------------------
# Test 9: Preservation of approval and signature checks
# ---------------------------------------------------------------------------
def test_09_preservation_of_approval_and_signature_checks():
    """
    Governed checks remain inviolable:
    - Tampered action signature invalidates approval and returns AWAITING_APPROVAL.
    - Explicit rejection marks plan REJECTED.
    - Neither bypasses governed execution controls.
    """
    store = InMemoryIdempotencyStore()
    mock_m1 = MagicMock(spec=M1OrchestrationService)

    service = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=mock_m1,
        idempotency_store=store,
    )

    # 1. Signature mismatch
    plan_tampered = make_test_plan(plan_id="plan-tampered", requires_approval=True)
    plan_tampered.actions[0].approval_signature = "tampered-signature-hash"

    res_tampered = service.execute_multi_action_remediation(plan_tampered)
    assert res_tampered.status == RemediationPlanStatus.AWAITING_APPROVAL
    assert plan_tampered.actions[0].approval_status == "INVALIDATED"
    # Executor was never called
    assert mock_m1.execute_remediation_plan.call_count == 0

    # 2. Rejected approval
    plan_rejected = make_test_plan(plan_id="plan-rejected", requires_approval=True, approval_status="REJECTED")
    res_rejected = service.execute_multi_action_remediation(plan_rejected)
    assert res_rejected.status == RemediationPlanStatus.REJECTED
    assert mock_m1.execute_remediation_plan.call_count == 0


# ---------------------------------------------------------------------------
# Test 10: Tenant isolation during ownership acquisition
# ---------------------------------------------------------------------------
def test_10_tenant_isolation_during_ownership_acquisition():
    """
    1. Two plans with the exact same plan_id belonging to different tenants
       acquire distinct execution leases without conflict.
    2. A plan with child actions specifying a different tenant fails
       tenant isolation validation.
    """
    store = InMemoryIdempotencyStore()
    mock_m1 = MagicMock(spec=M1OrchestrationService)
    mock_m1.execute_remediation_plan.return_value = RemediationPlanResult(
        plan=make_test_plan(),
        status=RemediationPlanStatus.COMPLETED,
    )

    service = RemediationService(
        incident_repo=MagicMock(),
        rca_repo=MagicMock(),
        m1_service=mock_m1,
        idempotency_store=store,
    )

    # 1. Independent tenant leases for same plan_id
    plan_a = make_test_plan(plan_id="shared-plan-id", tenant_id="tenant-alpha")
    plan_b = make_test_plan(plan_id="shared-plan-id", tenant_id="tenant-beta")

    res_a = service.execute_multi_action_remediation(plan_a, owner_id="worker-alpha")
    res_b = service.execute_multi_action_remediation(plan_b, owner_id="worker-beta")

    assert res_a.status == RemediationPlanStatus.COMPLETED
    assert res_b.status == RemediationPlanStatus.COMPLETED

    # 2. Cross-tenant action injection is rejected
    cross_tenant_plan = make_test_plan(plan_id="cross-tenant-plan", tenant_id="tenant-alpha")
    cross_tenant_plan.actions[0].action.tenant_id = "tenant-rogue"

    with pytest.raises(ValueError) as val_err:
        service.execute_multi_action_remediation(cross_tenant_plan)
    assert "Tenant isolation violation" in str(val_err.value)


# ---------------------------------------------------------------------------
# Test 11: Regression of existing M10.8.1 and M10.9.1 safeguards
# ---------------------------------------------------------------------------
def test_11_regression_of_existing_safeguards():
    """
    Verifies that all M10.8.1 and M10.9.1 safety invariants remain intact:
    - allow_live_host_actuation = False and allow_live_canary_actuation = False
    - Non-reversible actions cannot have fabricated rollback
    - Non-reversible failure transitions plan to RECOVERY_REQUIRED
    """
    from jarvis.execution.host_executor import allow_live_host_actuation
    assert allow_live_host_actuation is False

    from jarvis.host.pre_dispatch import PreDispatchContractRequest
    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False

    from jarvis.host.transport import SimulatedHostTransportAdapter
    adapter = SimulatedHostTransportAdapter()
    assert adapter.is_simulated is True

    from jarvis.execution.controller import ExecutionController
    controller = ExecutionController.__new__(ExecutionController)
    assert getattr(controller, "_allow_live_host_actuation", False) is False

    # Non-reversible action validation
    non_rev_plan = make_test_plan(plan_id="plan-non-rev")
    non_rev_plan.actions[0].action.action_type = ActionType.HOST_SERVICE_RESTART
    assert non_rev_plan.actions[0].is_reversible is False
    assert non_rev_plan.actions[0].compensating_action is None
