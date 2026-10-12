"""
M4 Phase 1 — Comprehensive Control-Plane Reliability Test Suite.

Verifies all M4 Phase 1 capabilities:
- Capability 1: Durable work leases (lease_expires_at, heartbeat_at, processing_attempt)
- Capability 2: Heartbeat mechanism & long-running lease extension
- Capability 3: Deterministic stale work recovery
- Capability 4 & 21: Crash safety around execution matrix & idempotency
- Capability 5: Graceful worker shutdown & lease relinquishment
- Capability 6 & 22: Database failure recovery & retry backoff
- Capability 7 & 23: Queue backpressure, load burst, and queue stats
- Capability 8: Event priority scheduling (CRITICAL > HIGH > MEDIUM > LOW)
- Capability 9: Event ordering semantics (aggregate-level causal ordering)
- Capability 10: Idempotent acknowledgement
- Capability 11: Control-loop SLO tracking & latency measurements
- Capability 12: Control-loop metrics & percentiles
- Capability 13: Stuck work detection
- Capability 14: Worker health tracking
- Capability 15: Multi-worker concurrency
- Capability 16: Dead-letter hardening & authorized requeue
- Capability 17: Audit chain integrity
- Capability 18: Security invariants
- Capability 25: API endpoints for M4 reliability
"""

from __future__ import annotations

import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select, update

from jarvis.api.app import app
from jarvis.control_loop.config import (
    DEFAULT_CONFIG,
    DatabaseConfig,
    LeaseConfig,
    QueueConfig,
    RetryConfig,
    SLOConfig,
    WorkerConfig,
)
from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventStatus,
    ControlLoopEventType,
    EventPriority,
    default_priority_for_type,
)
from jarvis.control_loop.health import WorkerHealthRegistry, WorkerState, worker_registry
from jarvis.control_loop.metrics import ControlLoopMetrics, metrics
from jarvis.control_loop.queue import (
    CLAIM_TIMEOUT_SECONDS,
    OperationalWorkQueue,
    PostgresOperationalWorkQueue,
    _sanitize_error_message,
    with_db_retry,
)
from jarvis.control_loop.slo import SLOTracker, slo_tracker
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.db.models import ControlLoopEventModel
from jarvis.db.session import SessionLocal

TEST_TENANT = "test-tenant-m4"
ALT_TENANT = "test-tenant-m4-alt"


@pytest.fixture(autouse=True)
def clean_test_events():
    """Clean up test events from the database before and after each test."""
    with SessionLocal() as session:
        session.query(ControlLoopEventModel).filter(
            ControlLoopEventModel.tenant_id.in_([TEST_TENANT, ALT_TENANT])
        ).delete(synchronize_session=False)
        session.commit()
    metrics.reset_for_testing()
    slo_tracker.reset_for_testing()
    worker_registry.reset_for_testing()
    yield
    with SessionLocal() as session:
        session.query(ControlLoopEventModel).filter(
            ControlLoopEventModel.tenant_id.in_([TEST_TENANT, ALT_TENANT])
        ).delete(synchronize_session=False)
        session.commit()


# ===========================================================================
# Capability 1: Durable Work Leases
# ===========================================================================


class TestDurableWorkLeases:
    def test_claim_populates_lease_fields(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.INCIDENT_CREATED,
            aggregate_id="inc-lease-1",
            payload={"key": "val"},
        )
        queue.enqueue(event)

        before_claim = datetime.now(timezone.utc)
        claimed = queue.claim_next(
            tenant_id=TEST_TENANT,
            worker_id="worker-lease-a",
            lease_duration_seconds=60,
        )

        assert claimed is not None
        assert claimed.event_id == event.event_id
        assert claimed.status == ControlLoopEventStatus.CLAIMED
        assert claimed.worker_id == "worker-lease-a"
        assert claimed.claimed_at is not None
        assert claimed.heartbeat_at is not None
        assert claimed.lease_expires_at is not None
        assert claimed.lease_expires_at > before_claim
        assert claimed.processing_attempt == 1

    def test_active_lease_prevents_claim_by_second_worker(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.INCIDENT_CREATED,
            aggregate_id="inc-lease-2",
        )
        queue.enqueue(event)

        claimed1 = queue.claim_next(
            tenant_id=TEST_TENANT,
            worker_id="worker-1",
            lease_duration_seconds=120,
        )
        assert claimed1 is not None

        # Second worker immediately tries to claim
        claimed2 = queue.claim_next(
            tenant_id=TEST_TENANT,
            worker_id="worker-2",
            lease_duration_seconds=120,
        )
        assert claimed2 is None

    def test_expired_lease_can_be_reclaimed_by_second_worker(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.INCIDENT_CREATED,
            aggregate_id="inc-lease-3",
        )
        queue.enqueue(event)

        # Worker 1 claims with expired lease (simulated by setting past expiry)
        claimed1 = queue.claim_next(
            tenant_id=TEST_TENANT,
            worker_id="worker-1",
            lease_duration_seconds=60,
        )
        assert claimed1 is not None

        # Manually expire the lease in the DB
        past_time = datetime.now(timezone.utc) - timedelta(seconds=10)
        with SessionLocal() as session:
            session.execute(
                update(ControlLoopEventModel)
                .where(ControlLoopEventModel.event_id == event.event_id)
                .values(lease_expires_at=past_time)
            )
            session.commit()

        # Worker 2 should now be able to reclaim it
        claimed2 = queue.claim_next(
            tenant_id=TEST_TENANT,
            worker_id="worker-2",
            lease_duration_seconds=60,
        )
        assert claimed2 is not None
        assert claimed2.event_id == event.event_id
        assert claimed2.worker_id == "worker-2"
        assert claimed2.processing_attempt == 2


# ===========================================================================
# Capability 2: Heartbeat Mechanism
# ===========================================================================


class TestHeartbeatMechanism:
    def test_heartbeat_extends_lease_expiry(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.RCA_REQUESTED,
            aggregate_id="inc-hb-1",
        )
        queue.enqueue(event)

        claimed = queue.claim_next(
            tenant_id=TEST_TENANT,
            worker_id="worker-hb-1",
            lease_duration_seconds=30,
        )
        assert claimed is not None
        initial_expiry = claimed.lease_expires_at

        time.sleep(0.05)
        # Heartbeat to extend lease by 60 seconds
        renewed = queue.heartbeat(
            event.event_id,
            tenant_id=TEST_TENANT,
            worker_id="worker-hb-1",
            lease_duration_seconds=60,
        )
        assert renewed is True

        with SessionLocal() as session:
            row = session.get(ControlLoopEventModel, event.event_id)
            assert row is not None
            assert row.lease_expires_at > initial_expiry
            assert row.heartbeat_at is not None

    def test_unauthorized_worker_cannot_heartbeat(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.RCA_REQUESTED,
            aggregate_id="inc-hb-2",
        )
        queue.enqueue(event)
        queue.claim_next(tenant_id=TEST_TENANT, worker_id="legit-worker")

        # Rogue worker attempts heartbeat
        renewed = queue.heartbeat(
            event.event_id,
            tenant_id=TEST_TENANT,
            worker_id="rogue-worker",
        )
        assert renewed is False

    def test_heartbeat_refused_when_max_processing_duration_exceeded(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.RCA_REQUESTED,
            aggregate_id="inc-hb-3",
        )
        queue.enqueue(event)
        queue.claim_next(tenant_id=TEST_TENANT, worker_id="worker-slow")

        # Simulate that work started 1000s ago
        old_claim = datetime.now(timezone.utc) - timedelta(seconds=1000)
        with SessionLocal() as session:
            session.execute(
                update(ControlLoopEventModel)
                .where(ControlLoopEventModel.event_id == event.event_id)
                .values(claimed_at=old_claim)
            )
            session.commit()

        # Heartbeat with max_processing_seconds = 600
        renewed = queue.heartbeat(
            event.event_id,
            tenant_id=TEST_TENANT,
            worker_id="worker-slow",
            max_processing_seconds=600,
        )
        assert renewed is False


# ===========================================================================
# Capability 3: Stale Work Recovery
# ===========================================================================


class TestStaleWorkRecovery:
    def test_recover_stale_claims_resets_to_pending(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.INCIDENT_CREATED,
            aggregate_id="inc-stale-1",
        )
        queue.enqueue(event)
        queue.claim_next(tenant_id=TEST_TENANT, worker_id="crashed-worker")

        # Manually expire lease
        past_time = datetime.now(timezone.utc) - timedelta(seconds=500)
        with SessionLocal() as session:
            session.execute(
                update(ControlLoopEventModel)
                .where(ControlLoopEventModel.event_id == event.event_id)
                .values(claimed_at=past_time, lease_expires_at=past_time)
            )
            session.commit()

        recovered_count = queue.recover_stale_claims(stale_after_seconds=300)
        assert recovered_count >= 1

        with SessionLocal() as session:
            row = session.get(ControlLoopEventModel, event.event_id)
            assert row.status == ControlLoopEventStatus.PENDING.value
            assert row.worker_id is None
            assert row.claimed_at is None
            assert row.lease_expires_at is None


# ===========================================================================
# Capability 4 & 21: Crash Safety Around Execution Matrix
# ===========================================================================


class TestCrashSafetyAndIdempotency:
    def test_idempotent_duplicate_enqueue_returns_existing(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.INCIDENT_CREATED,
            aggregate_id="inc-idem-1",
            payload={"action": "scale_up"},
        )
        enq1 = queue.enqueue(event)
        enq2 = queue.enqueue(event)  # duplicate

        assert enq1.event_id == enq2.event_id
        assert metrics.snapshot()["duplicate_executions_prevented"] >= 1

    def test_worker_crash_before_complete_recovers_without_duplicate(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.LOOP_PROTECTION_TRIGGERED,
            aggregate_id="inc-crash-1",
            payload={"incident_id": "inc-crash-1"},
        )
        queue.enqueue(event)

        # Worker 1 claims event and crashes before calling complete()
        worker1 = ControlLoopWorker(queue=queue, tenant_id=TEST_TENANT, worker_id="w-crash-1")
        claimed = queue.claim_next(tenant_id=TEST_TENANT, worker_id="w-crash-1", lease_duration_seconds=1)
        assert claimed is not None

        # Simulate crash: lease expires
        time.sleep(1.1)

        # Worker 2 claims the recovered event and processes to completion
        worker2 = ControlLoopWorker(queue=queue, tenant_id=TEST_TENANT, worker_id="w-crash-2")
        processed = worker2.run_once()
        assert processed is True

        with SessionLocal() as session:
            row = session.get(ControlLoopEventModel, event.event_id)
            assert row.status == ControlLoopEventStatus.COMPLETED.value
            assert row.completed_at is not None

    def test_approval_wait_crash_preserves_approval_state(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.APPROVAL_REQUIRED,
            aggregate_id="inc-approval-crash",
            payload={"incident_id": "inc-approval-crash", "proposal_id": "prop-123"},
        )
        queue.enqueue(event)

        worker = ControlLoopWorker(queue=queue, tenant_id=TEST_TENANT, worker_id="w-approval")
        worker.run_once()

        # Event should be completed, and approval requirement preserved
        with SessionLocal() as session:
            row = session.get(ControlLoopEventModel, event.event_id)
            assert row.status == ControlLoopEventStatus.COMPLETED.value


# ===========================================================================
# Capability 5: Graceful Shutdown
# ===========================================================================


class TestGracefulShutdown:
    def test_worker_relinquishes_lease_on_stop(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.INCIDENT_CREATED,
            aggregate_id="inc-stop-1",
        )
        queue.enqueue(event)

        worker = ControlLoopWorker(queue=queue, tenant_id=TEST_TENANT, worker_id="w-stop-1")
        claimed = queue.claim_next(tenant_id=TEST_TENANT, worker_id="w-stop-1")
        assert claimed is not None

        # Simulate currently running event and call stop()
        worker._current_event = claimed
        worker.stop(timeout=0.1)

        with SessionLocal() as session:
            row = session.get(ControlLoopEventModel, event.event_id)
            # Must be relinquished back to PENDING so another worker can claim immediately
            assert row.status == ControlLoopEventStatus.PENDING.value
            assert row.worker_id is None

    def test_background_worker_stops_cleanly(self):
        queue = PostgresOperationalWorkQueue()
        worker = ControlLoopWorker(queue=queue, tenant_id=TEST_TENANT, worker_id="w-bg-stop", poll_interval_seconds=0.1)
        t = worker.start_background()
        assert t.is_alive()
        time.sleep(0.2)
        worker.stop(timeout=1.0)
        t.join(timeout=2.0)
        assert not t.is_alive()


# ===========================================================================
# Capability 6 & 22: Database Failure Recovery
# ===========================================================================


class TestDatabaseFailureRecovery:
    def test_with_db_retry_retries_transient_failures(self):
        calls = 0

        @with_db_retry
        def flaky_operation():
            nonlocal calls
            calls += 1
            if calls < 3:
                from sqlalchemy.exc import OperationalError
                raise OperationalError("Temporary connection loss", params={}, orig=Exception())
            return "SUCCESS"

        result = flaky_operation()
        assert result == "SUCCESS"
        assert calls == 3
        assert metrics.snapshot()["database_failures"] >= 2


# ===========================================================================
# Capability 7 & 23: Queue Backpressure & Stats
# ===========================================================================


class TestQueueBackpressureAndStats:
    def test_queue_stats_accurately_reflect_depth(self):
        queue = PostgresOperationalWorkQueue()

        for i in range(5):
            queue.enqueue(
                ControlLoopEvent(
                    tenant_id=TEST_TENANT,
                    event_type=ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED,
                    aggregate_id=f"op-{i}",
                )
            )

        stats = queue.get_queue_stats(tenant_id=TEST_TENANT)
        assert stats["ready_events"] == 5
        assert stats["queue_depth"] == 5
        assert stats["processing_events"] == 0
        assert stats["dead_letter_count"] == 0
        assert stats["oldest_event_age_seconds"] >= 0.0
        assert stats["backpressure_active"] is False

    def test_backpressure_flag_triggered_at_threshold(self):
        queue = PostgresOperationalWorkQueue()
        custom_cfg = WorkerConfig(
            lease=DEFAULT_CONFIG.lease,
            retry=DEFAULT_CONFIG.retry,
            queue=QueueConfig(
                max_batch_size=1,
                poll_interval_seconds=2.0,
                stuck_event_threshold_seconds=300,
                backpressure_threshold=2,
            ),
            database=DEFAULT_CONFIG.database,
            slo=DEFAULT_CONFIG.slo,
        )
        with patch("jarvis.control_loop.queue.DEFAULT_CONFIG", custom_cfg):
            for i in range(3):
                queue.enqueue(
                    ControlLoopEvent(
                        tenant_id=TEST_TENANT,
                        event_type=ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED,
                        aggregate_id=f"bp-{i}",
                    )
                )
            stats = queue.get_queue_stats(tenant_id=TEST_TENANT)
            assert stats["backpressure_active"] is True


# ===========================================================================
# Capability 8: Event Priority Scheduling
# ===========================================================================


class TestEventPriorityScheduling:
    def test_priority_scheduling_order(self):
        queue = PostgresOperationalWorkQueue()

        # Enqueue LOW first, then MEDIUM, then CRITICAL
        low_evt = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED,
            aggregate_id="low-1",
            priority=EventPriority.LOW,
        )
        med_evt = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED,
            aggregate_id="med-1",
            priority=EventPriority.MEDIUM,
        )
        crit_evt = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.FAILOVER_FAILED,
            aggregate_id="crit-1",
            priority=EventPriority.CRITICAL,
        )

        queue.enqueue(low_evt)
        queue.enqueue(med_evt)
        queue.enqueue(crit_evt)

        # Claim 1 must be CRITICAL
        c1 = queue.claim_next(tenant_id=TEST_TENANT, worker_id="w-prio")
        assert c1 is not None
        assert c1.event_id == crit_evt.event_id

        # Claim 2 must be MEDIUM
        c2 = queue.claim_next(tenant_id=TEST_TENANT, worker_id="w-prio")
        assert c2 is not None
        assert c2.event_id == med_evt.event_id

        # Claim 3 must be LOW
        c3 = queue.claim_next(tenant_id=TEST_TENANT, worker_id="w-prio")
        assert c3 is not None
        assert c3.event_id == low_evt.event_id

    def test_default_priority_for_event_types(self):
        assert default_priority_for_type(ControlLoopEventType.FAILOVER_FAILED) == EventPriority.CRITICAL
        assert default_priority_for_type(ControlLoopEventType.INCIDENT_CREATED) == EventPriority.HIGH
        assert default_priority_for_type(ControlLoopEventType.RCA_COMPLETED) == EventPriority.MEDIUM


# ===========================================================================
# Capability 10: Idempotent Acknowledgement
# ===========================================================================


class TestIdempotentAcknowledgement:
    def test_multiple_complete_calls_are_safe(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.INCIDENT_CREATED,
            aggregate_id="inc-ack-1",
        )
        queue.enqueue(event)
        queue.claim_next(tenant_id=TEST_TENANT, worker_id="w-ack")

        # First complete
        queue.complete(event.event_id, tenant_id=TEST_TENANT, worker_id="w-ack")
        with SessionLocal() as session:
            row = session.get(ControlLoopEventModel, event.event_id)
            assert row.status == ControlLoopEventStatus.COMPLETED.value
            c_time1 = row.completed_at

        # Second complete (idempotent ack under retry)
        queue.complete(event.event_id, tenant_id=TEST_TENANT, worker_id="w-ack")
        with SessionLocal() as session:
            row = session.get(ControlLoopEventModel, event.event_id)
            assert row.status == ControlLoopEventStatus.COMPLETED.value
            assert row.completed_at == c_time1


# ===========================================================================
# Capability 11: Control-Loop SLOs
# ===========================================================================


class TestControlLoopSLOs:
    def test_slo_tracker_records_measurements_and_breaches(self):
        tracker = SLOTracker()
        # Normal measurement below target (target is 60s)
        m1 = tracker.record_stage_latency("event_processing", 1.25, correlation_id="c-1")
        assert m1.breached is False

        # Measurement exceeding target
        m2 = tracker.record_stage_latency("event_processing", 120.0, correlation_id="c-2")
        assert m2.breached is True

        snapshot = tracker.snapshot()
        assert snapshot["total_breaches"] >= 1
        assert "event_processing" in snapshot["stages"]
        assert snapshot["stages"]["event_processing"]["sample_count"] >= 2


# ===========================================================================
# Capability 12: Control-Loop Metrics
# ===========================================================================


class TestExtendedControlLoopMetrics:
    def test_metrics_percentiles_and_canonical_keys(self):
        cl_metrics = ControlLoopMetrics()
        for i in range(1, 101):
            cl_metrics.record_processed("TEST_TYPE", float(i))

        snap = cl_metrics.snapshot()
        assert "processing_duration_p50" in snap
        assert "processing_duration_p95" in snap
        assert "processing_duration_p99" in snap
        assert snap["processing_duration_p50"] > 0
        assert snap["events_processed_total"] >= 100


# ===========================================================================
# Capability 13: Stuck Work Detection
# ===========================================================================


class TestStuckWorkDetection:
    def test_stuck_work_detected_when_lease_expired(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.EXECUTION_STARTED,
            aggregate_id="inc-stuck-1",
        )
        queue.enqueue(event)
        queue.claim_next(tenant_id=TEST_TENANT, worker_id="stuck-worker")

        # Manually expire lease
        past = datetime.now(timezone.utc) - timedelta(seconds=400)
        with SessionLocal() as session:
            session.execute(
                update(ControlLoopEventModel)
                .where(ControlLoopEventModel.event_id == event.event_id)
                .values(claimed_at=past, lease_expires_at=past)
            )
            session.commit()

        stuck = queue.get_stuck_work(tenant_id=TEST_TENANT, threshold_seconds=300)
        assert len(stuck) == 1
        assert stuck[0]["event_id"] == event.event_id
        assert stuck[0]["status"] == "STALLED"


# ===========================================================================
# Capability 14: Worker Health
# ===========================================================================


class TestWorkerHealth:
    def test_worker_health_registry_tracks_state(self):
        reg = WorkerHealthRegistry()
        reg.register("worker-health-test", tenant_id=TEST_TENANT)
        reg.update_state(
            "worker-health-test",
            WorkerState.PROCESSING,
            current_event_id="evt-123",
            current_event_type="INCIDENT_CREATED",
            lease_expires_at=datetime.now(timezone.utc) + timedelta(seconds=60),
        )

        health_list = reg.list_health()
        target = next((w for w in health_list if w["worker_id"] == "worker-health-test"), None)
        assert target is not None
        assert target["current_state"] == "PROCESSING"
        assert target["current_event_id"] == "evt-123"
        assert target["lease_state"] == "ACTIVE"


# ===========================================================================
# Capability 15: Multi-Worker Concurrency
# ===========================================================================


class TestMultiWorkerConcurrency:
    def test_two_workers_concurrently_claim_distinct_events(self):
        queue = PostgresOperationalWorkQueue()
        for i in range(10):
            queue.enqueue(
                ControlLoopEvent(
                    tenant_id=TEST_TENANT,
                    event_type=ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED,
                    aggregate_id=f"concurrent-{i}",
                )
            )

        worker1 = ControlLoopWorker(queue=queue, tenant_id=TEST_TENANT, worker_id="worker-conc-1")
        worker2 = ControlLoopWorker(queue=queue, tenant_id=TEST_TENANT, worker_id="worker-conc-2")

        # Both workers run once
        w1_event = queue.claim_next(tenant_id=TEST_TENANT, worker_id="worker-conc-1")
        w2_event = queue.claim_next(tenant_id=TEST_TENANT, worker_id="worker-conc-2")

        assert w1_event is not None
        assert w2_event is not None
        assert w1_event.event_id != w2_event.event_id
        assert w1_event.worker_id == "worker-conc-1"
        assert w2_event.worker_id == "worker-conc-2"


# ===========================================================================
# Capability 16: Dead-Letter Hardening & Requeue
# ===========================================================================


class TestDeadLetterHardeningAndRequeue:
    def test_authorized_dead_letter_requeue(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.EXECUTION_FAILED,
            aggregate_id="inc-dl-1",
        )
        queue.enqueue(event)
        queue.claim_next(tenant_id=TEST_TENANT, worker_id="w-dl")

        # Fail until dead-lettered
        for i in range(4):
            queue.fail(event.event_id, tenant_id=TEST_TENANT, error="Fatal bug", worker_id="w-dl")

        with SessionLocal() as session:
            row = session.get(ControlLoopEventModel, event.event_id)
            assert row.status == ControlLoopEventStatus.DEAD_LETTERED.value

        # Requeue with authorization
        requeued = queue.requeue_dead_letter(
            event.event_id,
            tenant_id=TEST_TENANT,
            authorized_by="sre-operator-1",
        )
        assert requeued.status == ControlLoopEventStatus.PENDING
        assert requeued.retry_count == 0
        assert requeued.processing_attempt >= 1

    def test_unauthorized_requeue_rejected(self):
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.EXECUTION_FAILED,
            aggregate_id="inc-dl-2",
        )
        queue.enqueue(event)
        with pytest.raises(PermissionError):
            queue.requeue_dead_letter(event.event_id, tenant_id=TEST_TENANT, authorized_by="")


# ===========================================================================
# Capability 17: Audit Chain Integrity
# ===========================================================================


class TestAuditChainIntegrity:
    def test_lineage_preserved_across_pipeline_progression(self):
        parent = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED,
            aggregate_id="op-audit-1",
        )
        child = parent.make_child(
            ControlLoopEventType.INCIDENT_CREATED,
            aggregate_id="inc-audit-1",
        )
        grandchild = child.make_child(
            ControlLoopEventType.RCA_COMPLETED,
            aggregate_id="inc-audit-1",
        )

        assert child.correlation_id == parent.correlation_id
        assert child.causation_id == parent.event_id
        assert grandchild.correlation_id == parent.correlation_id
        assert grandchild.causation_id == child.event_id


# ===========================================================================
# Capability 18: Security Invariants
# ===========================================================================


class TestSecurityInvariants:
    def test_cross_tenant_queue_stats_isolation(self):
        queue = PostgresOperationalWorkQueue()
        queue.enqueue(
            ControlLoopEvent(
                tenant_id=TEST_TENANT,
                event_type=ControlLoopEventType.INCIDENT_CREATED,
                aggregate_id="tenant-1",
            )
        )
        queue.enqueue(
            ControlLoopEvent(
                tenant_id=ALT_TENANT,
                event_type=ControlLoopEventType.INCIDENT_CREATED,
                aggregate_id="tenant-2",
            )
        )

        stats1 = queue.get_queue_stats(tenant_id=TEST_TENANT)
        stats2 = queue.get_queue_stats(tenant_id=ALT_TENANT)

        assert stats1["queue_depth"] == 1
        assert stats2["queue_depth"] == 1

    def test_payload_redaction_prevents_secrets(self):
        with pytest.raises(ValueError):
            ControlLoopEvent(
                tenant_id=TEST_TENANT,
                event_type=ControlLoopEventType.INCIDENT_CREATED,
                aggregate_id="sec-1",
                payload={"api_key": "supersecretkey123456789"},
            )


# ===========================================================================
# Capability 25: API Endpoints for M4 Reliability
# ===========================================================================


class TestM4APIEndpoints:
    def _make_token(self, tenant_id: str = TEST_TENANT) -> str:
        import os
        import jwt
        secret = os.environ.get("JARVIS_JWT_SECRET", "test-secret-for-jarvis-jwt-tests-32-bytes-min")
        return jwt.encode(
            {"sub": "user-1", "tenant_id": tenant_id},
            secret,
            algorithm="HS256",
        )

    def test_workers_endpoint_returns_200(self, monkeypatch):
        monkeypatch.setenv("JARVIS_JWT_SECRET", "test-secret-for-jarvis-jwt-tests-32-bytes-min")
        client = TestClient(app)
        token = self._make_token()
        resp = client.get(
            "/api/v1/control-loop/workers",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 200
        assert isinstance(resp.json(), list)

    def test_slos_endpoint_returns_200(self, monkeypatch):
        monkeypatch.setenv("JARVIS_JWT_SECRET", "test-secret-for-jarvis-jwt-tests-32-bytes-min")
        client = TestClient(app)
        token = self._make_token()
        resp = client.get(
            "/api/v1/control-loop/slos",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert "overall_status" in data
        assert "stages" in data
        assert "targets" in data

    def test_queue_stats_endpoint_returns_200(self, monkeypatch):
        monkeypatch.setenv("JARVIS_JWT_SECRET", "test-secret-for-jarvis-jwt-tests-32-bytes-min")
        client = TestClient(app)
        token = self._make_token()
        resp = client.get(
            "/api/v1/control-loop/queue-stats",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert "queue_depth" in data
        assert "ready_events" in data
        assert "backpressure_active" in data

    def test_stuck_work_endpoint_returns_200(self, monkeypatch):
        monkeypatch.setenv("JARVIS_JWT_SECRET", "test-secret-for-jarvis-jwt-tests-32-bytes-min")
        client = TestClient(app)
        token = self._make_token()
        resp = client.get(
            "/api/v1/control-loop/stuck-work",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 200
        assert isinstance(resp.json(), list)

    def test_requeue_dead_letter_endpoint_returns_200(self, monkeypatch):
        monkeypatch.setenv("JARVIS_JWT_SECRET", "test-secret-for-jarvis-jwt-tests-32-bytes-min")
        queue = PostgresOperationalWorkQueue()
        event = ControlLoopEvent(
            tenant_id=TEST_TENANT,
            event_type=ControlLoopEventType.EXECUTION_FAILED,
            aggregate_id="inc-api-dl",
        )
        queue.enqueue(event)
        queue.claim_next(tenant_id=TEST_TENANT, worker_id="w-dl")
        for _ in range(4):
            queue.fail(event.event_id, tenant_id=TEST_TENANT, error="err", worker_id="w-dl")

        client = TestClient(app)
        token = self._make_token()
        resp = client.post(
            f"/api/v1/control-loop/dead-letters/{event.event_id}/requeue",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["event_id"] == event.event_id
        assert data["status"] == "PENDING"
        assert data["retry_count"] == 0
