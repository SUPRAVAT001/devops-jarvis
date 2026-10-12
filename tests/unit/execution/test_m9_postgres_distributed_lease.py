"""
Milestone 9 Phase 2 — PostgreSQL Distributed Lease Locking & Concurrent Execution Safety Tests.

Verifies:
1. Concurrency:
   - Two independent workers competing for the same lease (only one wins).
   - Concurrent requests with the same idempotency key (one executes, other rejected).
   - Concurrent requests with different keys and independent operations (both proceed).
   - Same idempotency key with conflicting payloads (raises ConflictingIdempotencyPayloadError).
   - Duplicate canary event dispatch concurrency safety.

2. Lease Lifecycle:
   - Successful acquisition with fencing token 1.
   - Acquisition conflict when lease is actively held.
   - Renewal by current owner extends expiration.
   - Renewal by stale owner rejected.
   - Expiration and safe reacquisition with monotonic fencing token increment.
   - Release by current owner transitions to FAILED.
   - Release by stale owner rejected.
   - Stale owner attempting commit_result raises StaleFencingTokenError.

3. Execution Recovery:
   - Reclaiming expired lease after crash before dispatch.
   - Reclaiming expired lease and reconciling uncertain execution after crash after dispatch.
   - Completed-operation replay returns cached result.
   - Active in-progress operation replay blocked with ConcurrentExecutionConflictError.
   - Tenant isolation: identical keys for different tenants do not conflict.
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import threading
import time
from uuid import uuid4

import pytest
from sqlalchemy import text

from jarvis.db.session import SessionLocal
from jarvis.domain.actions import DeploymentAction
from jarvis.domain.execution import (
    ConcurrentExecutionConflictError,
    ConflictingIdempotencyPayloadError,
    ExecutionLease,
    ExecutionLeaseError,
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
    LeaseAcquisitionResult,
    LeaseAcquisitionStatus,
    LeaseStatus,
    StaleFencingTokenError,
)
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.postgres_idempotency import PostgresIdempotencyStore
from jarvis.tasks.repository import InMemoryTaskRepository


@pytest.fixture(autouse=True)
def clean_database():
    """Ensure clean table state for every test."""
    with SessionLocal() as session:
        session.execute(text("TRUNCATE TABLE idempotency_records CASCADE"))
        session.commit()
    yield
    with SessionLocal() as session:
        session.execute(text("TRUNCATE TABLE idempotency_records CASCADE"))
        session.commit()


@pytest.fixture
def store():
    return PostgresIdempotencyStore()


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


def _make_request(
    action: DeploymentAction,
    *,
    tenant_id: str | None = None,
    task_id: str | None = None,
) -> ExecutionRequest:
    return ExecutionRequest(
        task_id=task_id or action.task_id,
        tenant_id=tenant_id or action.tenant_id,
        action=action,
        policy_decision=PolicyDecision(
            decision=PolicyDecisionType.ALLOW,
            reasons=["M9 test authorization"],
            policy="test_policy",
        ),
    )


class BarrierExecutor:
    """Mock executor synchronizing concurrent workers using threading.Barrier."""

    def __init__(self, barrier: threading.Barrier | None = None, delay_seconds: float = 0.0):
        self._barrier = barrier
        self._delay = delay_seconds
        self.calls = 0
        self._lock = threading.Lock()

    def execute(self, action, *, cluster=None) -> ExecutionResult:
        with self._lock:
            self.calls += 1

        if self._barrier:
            try:
                self._barrier.wait(timeout=5.0)
            except threading.BrokenBarrierError:
                pass

        if self._delay > 0:
            time.sleep(self._delay)

        return ExecutionResult(
            task_id=action.task_id,
            action_id=action.action_id,
            status=ExecutionStatus.SUCCEEDED,
            message="Action executed successfully.",
        )


# ===========================================================================
# 1. Lease Lifecycle Tests
# ===========================================================================


def test_lease_acquisition_success(store):
    res = store.acquire_lease(
        "test-key-01",
        tenant_id="tenant-01",
        owner_id="worker-01",
        ttl_seconds=30,
        payload_hash="hash-abc",
        task_id="tsk-01",
        action_id="act-01",
        action_type="deploy",
    )
    assert res.status == LeaseAcquisitionStatus.ACQUIRED
    assert res.fencing_token == 1
    assert res.lease is not None
    assert res.lease.status == LeaseStatus.IN_PROGRESS
    assert res.lease.owner_id == "worker-01"


def test_lease_acquisition_conflict_while_active(store):
    store.acquire_lease(
        "test-key-conflict",
        tenant_id="tenant-01",
        owner_id="worker-01",
        ttl_seconds=30,
        payload_hash="hash-abc",
    )

    # Second worker attempts acquisition for the same key
    res2 = store.acquire_lease(
        "test-key-conflict",
        tenant_id="tenant-01",
        owner_id="worker-02",
        ttl_seconds=30,
        payload_hash="hash-abc",
    )
    assert res2.status == LeaseAcquisitionStatus.CONFLICT_IN_PROGRESS
    assert "worker-01" in res2.message


def test_lease_renewal_success_and_stale_rejection(store):
    res = store.acquire_lease(
        "test-key-renew",
        tenant_id="tenant-01",
        owner_id="worker-01",
        ttl_seconds=10,
    )
    assert res.status == LeaseAcquisitionStatus.ACQUIRED

    # Valid renewal by owner
    renewed = store.renew_lease(
        "test-key-renew",
        tenant_id="tenant-01",
        owner_id="worker-01",
        fencing_token=1,
        ttl_seconds=60,
    )
    assert renewed is True

    # Renewal by wrong owner rejected
    wrong_owner = store.renew_lease(
        "test-key-renew",
        tenant_id="tenant-01",
        owner_id="worker-02",
        fencing_token=1,
        ttl_seconds=60,
    )
    assert wrong_owner is False

    # Renewal with stale fencing token rejected
    stale_token = store.renew_lease(
        "test-key-renew",
        tenant_id="tenant-01",
        owner_id="worker-01",
        fencing_token=99,
        ttl_seconds=60,
    )
    assert stale_token is False


def test_lease_release_success_and_stale_rejection(store):
    store.acquire_lease(
        "test-key-release",
        tenant_id="tenant-01",
        owner_id="worker-01",
        ttl_seconds=30,
    )

    # Stale owner release rejected
    stale_rel = store.release_lease(
        "test-key-release",
        tenant_id="tenant-01",
        owner_id="worker-02",
        fencing_token=1,
    )
    assert stale_rel is False

    # Valid owner release
    rel = store.release_lease(
        "test-key-release",
        tenant_id="tenant-01",
        owner_id="worker-01",
        fencing_token=1,
    )
    assert rel is True

    # Lease status is now FAILED
    lease = store.get_lease("test-key-release", tenant_id="tenant-01")
    assert lease.status == LeaseStatus.FAILED


def test_lease_commit_result_and_stale_token_rejection(store):
    store.acquire_lease(
        "test-key-commit",
        tenant_id="tenant-01",
        owner_id="worker-01",
        ttl_seconds=30,
    )

    result = ExecutionResult(
        task_id="tsk-01",
        action_id="act-01",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployed.",
    )

    # Wrong token raises StaleFencingTokenError
    with pytest.raises(StaleFencingTokenError):
        store.commit_result(
            "test-key-commit",
            result,
            tenant_id="tenant-01",
            owner_id="worker-01",
            fencing_token=5,
        )

    # Valid commit succeeds
    committed = store.commit_result(
        "test-key-commit",
        result,
        tenant_id="tenant-01",
        owner_id="worker-01",
        fencing_token=1,
    )
    assert committed is True

    # Cached result is now available
    cached = store.get("test-key-commit", tenant_id="tenant-01")
    assert cached == result


def test_lease_expiration_and_safe_reacquisition_with_incremented_token(store):
    # Acquire with 1-second TTL
    res1 = store.acquire_lease(
        "test-key-expire",
        tenant_id="tenant-01",
        owner_id="worker-01",
        ttl_seconds=1,
    )
    assert res1.fencing_token == 1

    # Wait for lease to expire
    time.sleep(1.2)

    # Worker 2 reclaims expired lease
    res2 = store.acquire_lease(
        "test-key-expire",
        tenant_id="tenant-01",
        owner_id="worker-02",
        ttl_seconds=30,
    )
    assert res2.status == LeaseAcquisitionStatus.ACQUIRED
    assert res2.fencing_token == 2
    assert res2.lease.owner_id == "worker-02"

    # Worker 1 waking up and attempting commit is rejected as stale
    dummy_result = ExecutionResult(
        task_id="tsk-01",
        action_id="act-01",
        status=ExecutionStatus.SUCCEEDED,
        message="Stale commit.",
    )
    with pytest.raises(StaleFencingTokenError):
        store.commit_result(
            "test-key-expire",
            dummy_result,
            tenant_id="tenant-01",
            owner_id="worker-01",
            fencing_token=1,
        )


def test_conflicting_payload_hash_is_rejected(store):
    res1 = store.acquire_lease(
        "test-key-payload",
        tenant_id="tenant-01",
        owner_id="worker-01",
        ttl_seconds=30,
        payload_hash="hash-original",
    )
    assert res1.status == LeaseAcquisitionStatus.ACQUIRED

    # Second worker presents same key but different payload hash
    res2 = store.acquire_lease(
        "test-key-payload",
        tenant_id="tenant-01",
        owner_id="worker-02",
        ttl_seconds=30,
        payload_hash="hash-different",
    )
    assert res2.status == LeaseAcquisitionStatus.CONFLICT_PAYLOAD_MISMATCH


def test_tenant_isolation_under_identical_keys(store):
    res_a = store.acquire_lease(
        "shared-key",
        tenant_id="tenant-alpha",
        owner_id="worker-alpha",
        ttl_seconds=30,
    )
    assert res_a.status == LeaseAcquisitionStatus.ACQUIRED

    # Tenant Beta can acquire same key without conflict
    res_b = store.acquire_lease(
        "shared-key",
        tenant_id="tenant-beta",
        owner_id="worker-beta",
        ttl_seconds=30,
    )
    assert res_b.status == LeaseAcquisitionStatus.ACQUIRED

    # Alpha cannot see Beta's lease
    lease_a = store.get_lease("shared-key", tenant_id="tenant-alpha")
    assert lease_a.owner_id == "worker-alpha"

    lease_b = store.get_lease("shared-key", tenant_id="tenant-beta")
    assert lease_b.owner_id == "worker-beta"


# ===========================================================================
# 2. Concurrency & ExecutionController Tests
# ===========================================================================


def test_concurrent_requests_competing_for_same_lease_via_controller(store):
    """
    Two concurrent worker threads execute requests with the SAME idempotency key.
    Barrier ensures both threads arrive at ExecutionController simultaneously.
    Guarantee: Exactly ONE worker executes; the other receives ConcurrentExecutionConflictError.
    """
    barrier = threading.Barrier(2)
    executor = BarrierExecutor(barrier=barrier, delay_seconds=0.1)

    task_repo = InMemoryTaskRepository()
    task = Task(task_id="tsk-01", tenant_id="tenant-01", user_id="u-01", state=TaskState.EXECUTING)
    task_repo.create(task)

    controller = ExecutionController(
        executor=executor,
        idempotency_store=store,
        task_repository=task_repo,
    )

    action = _make_action(key="concurrent-key-01", tenant_id="tenant-01")
    req1 = _make_request(action, tenant_id="tenant-01", task_id="tsk-01")
    req2 = _make_request(action, tenant_id="tenant-01", task_id="tsk-01")

    results = []
    exceptions = []

    def _worker_fn(req):
        try:
            res = controller.execute(req)
            results.append(res)
        except Exception as exc:
            exceptions.append(exc)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_worker_fn, req1)
        f2 = pool.submit(_worker_fn, req2)
        f1.result()
        f2.result()

    # Exactly 1 worker succeeded and executor was called exactly once
    assert len(results) == 1
    assert results[0].status == ExecutionStatus.SUCCEEDED
    assert executor.calls == 1

    # Exactly 1 worker was blocked by lease conflict
    assert len(exceptions) == 1
    assert isinstance(exceptions[0], ConcurrentExecutionConflictError)


def test_concurrent_requests_with_different_keys_both_proceed(store):
    """
    Two concurrent worker threads execute requests with DIFFERENT idempotency keys.
    Guarantee: Both workers acquire their respective leases and succeed.
    """
    barrier = threading.Barrier(2)
    executor = BarrierExecutor(barrier=barrier)

    task_repo = InMemoryTaskRepository()
    task = Task(task_id="tsk-01", tenant_id="tenant-01", user_id="u-01", state=TaskState.EXECUTING)
    task_repo.create(task)

    controller = ExecutionController(
        executor=executor,
        idempotency_store=store,
        task_repository=task_repo,
    )

    action1 = _make_action(action_id="act-01", key="key-independent-1", tenant_id="tenant-01")
    action2 = _make_action(action_id="act-02", key="key-independent-2", tenant_id="tenant-01")
    req1 = _make_request(action1, tenant_id="tenant-01", task_id="tsk-01")
    req2 = _make_request(action2, tenant_id="tenant-01", task_id="tsk-01")

    results = []
    exceptions = []

    def _worker_fn(req):
        try:
            res = controller.execute(req)
            results.append(res)
        except Exception as exc:
            exceptions.append(exc)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_worker_fn, req1)
        f2 = pool.submit(_worker_fn, req2)
        f1.result()
        f2.result()

    assert len(exceptions) == 0
    assert len(results) == 2
    assert executor.calls == 2


def test_conflicting_payload_reuse_rejected_by_controller(store):
    """
    Attempting to reuse an idempotency key with a DIFFERENT payload
    raises ConflictingIdempotencyPayloadError.
    """
    executor = BarrierExecutor()
    task_repo = InMemoryTaskRepository()
    task = Task(task_id="tsk-01", tenant_id="tenant-01", user_id="u-01", state=TaskState.EXECUTING)
    task_repo.create(task)

    controller = ExecutionController(
        executor=executor,
        idempotency_store=store,
        task_repository=task_repo,
    )

    # First request: tag v1.0
    action1 = _make_action(key="key-conflict-payload", tag="v1.0", tenant_id="tenant-01")
    res1 = controller.execute(_make_request(action1, tenant_id="tenant-01", task_id="tsk-01"))
    assert res1.status == ExecutionStatus.SUCCEEDED
    assert executor.calls == 1

    # Second request: same key, but tag v2.0 (conflicting payload!)
    action2 = _make_action(key="key-conflict-payload", tag="v2.0", tenant_id="tenant-01")
    with pytest.raises(ConflictingIdempotencyPayloadError, match="conflicting action payload"):
        controller.execute(_make_request(action2, tenant_id="tenant-01", task_id="tsk-01"))

    # Executor was not called a second time
    assert executor.calls == 1


def test_completed_operation_replay_returns_cached_result(store):
    executor = BarrierExecutor()
    task_repo = InMemoryTaskRepository()
    task = Task(task_id="tsk-01", tenant_id="tenant-01", user_id="u-01", state=TaskState.EXECUTING)
    task_repo.create(task)

    controller = ExecutionController(
        executor=executor,
        idempotency_store=store,
        task_repository=task_repo,
    )

    action = _make_action(key="key-replay", tenant_id="tenant-01")
    req = _make_request(action, tenant_id="tenant-01", task_id="tsk-01")

    first_res = controller.execute(req)
    second_res = controller.execute(req)

    assert second_res == first_res
    assert executor.calls == 1


def test_reconciliation_of_uncertain_execution_after_crash(store):
    """
    Simulates:
    1. Worker 1 crashed after dispatching action (lease expired).
    2. Worker 2 reclaims the lease.
    3. Reconciler verifies the action was already applied by inspecting target state.
    4. Worker 2 synthesizes result without re-executing.
    """
    class InspectingExecutor:
        def __init__(self):
            self.calls = 0

        def execute(self, action, cluster=None):
            self.calls += 1
            return ExecutionResult(
                task_id=action.task_id,
                action_id=action.action_id,
                status=ExecutionStatus.SUCCEEDED,
                message="Fresh execution.",
            )

        def inspect_action_state(self, action, cluster=None):
            # Authoritative inspection confirms state already active
            return ExecutionResult(
                task_id=action.task_id,
                action_id=action.action_id,
                status=ExecutionStatus.SUCCEEDED,
                message="Reconciled from active cluster state.",
            )

    executor = InspectingExecutor()
    task_repo = InMemoryTaskRepository()
    task = Task(task_id="tsk-01", tenant_id="tenant-01", user_id="u-01", state=TaskState.EXECUTING)
    task_repo.create(task)

    controller = ExecutionController(
        executor=executor,
        idempotency_store=store,
        task_repository=task_repo,
    )

    action = _make_action(key="key-reconcile", tenant_id="tenant-01")
    lookup_key = controller._build_idempotency_key(_make_request(action))
    payload_hash = controller._compute_payload_hash(action)

    # 1. Simulate Worker 1 acquiring lease with 1s TTL and crashing
    store.acquire_lease(
        lookup_key,
        tenant_id="tenant-01",
        owner_id="worker-crashed",
        ttl_seconds=1,
        payload_hash=payload_hash,
    )
    time.sleep(1.2)  # lease expires

    # 2. Worker 2 arrives through controller
    req = _make_request(action, tenant_id="tenant-01", task_id="tsk-01")
    res = controller.execute(req)

    assert res.status == ExecutionStatus.SUCCEEDED
    assert "Reconciled from active cluster state" in res.message
    # Executor.execute was NEVER called because state was reconciled!
    assert executor.calls == 0


def test_duplicate_canary_events_concurrency_safety(store):
    """
    Simulates duplicate CANARY_STAGE_EVALUATED events dispatched simultaneously to two workers.
    Guarantee: Only one advances the stage; the second is stopped by lease conflict.
    """
    barrier = threading.Barrier(2)
    executor = BarrierExecutor(barrier=barrier, delay_seconds=0.05)

    task_repo = InMemoryTaskRepository()
    task = Task(task_id="tsk-canary", tenant_id="tenant-m9", user_id="u-canary", state=TaskState.EXECUTING)
    task_repo.create(task)

    controller = ExecutionController(
        executor=executor,
        idempotency_store=store,
        task_repository=task_repo,
    )

    action = DeploymentAction(
        action_id=f"act-canary-{uuid4().hex[:6]}",
        workload_name="canary-service",
        image_repository="nginx",
        image_tag="v1.0",
        replicas=1,
        namespace="jarvis-test",
        cluster="minikube",
        tenant_id="tenant-m9",
        task_id="tsk-canary",
        idempotency_key="minikube:routing-ro-12345-25%",
        requested_by=uuid4(),
    )
    req1 = _make_request(action, tenant_id="tenant-m9", task_id="tsk-canary")
    req2 = _make_request(action, tenant_id="tenant-m9", task_id="tsk-canary")

    results = []
    conflicts = []

    def _process_event(req):
        try:
            res = controller.execute(req)
            results.append(res)
        except ConcurrentExecutionConflictError as exc:
            conflicts.append(exc)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_process_event, req1)
        f2 = pool.submit(_process_event, req2)
        f1.result()
        f2.result()

    assert len(results) == 1
    assert len(conflicts) == 1
    assert executor.calls == 1
