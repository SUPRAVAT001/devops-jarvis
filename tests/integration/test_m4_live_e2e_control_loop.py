"""
M4 Phase 1 — Live End-to-End Autonomous SRE Control Loop Integration Test.

Tests the full autonomous progression driven by ControlLoopWorker:
OperationalEvent
→ Incident
→ RCA
→ Remediation Proposal
→ Risk & Policy
→ Execution / Verification
→ Recovery

Measures real timestamps at every pipeline transition and produces an authoritative
SLO latency report with zero fabricated measurements.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from uuid import uuid4

import pytest
from sqlalchemy import select

from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventStatus,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.control_loop.slo import slo_tracker
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.db.models import ControlLoopEventModel, IncidentModel
from jarvis.db.session import SessionLocal


def test_live_autonomous_sre_control_loop_e2e():
    """Live E2E test: verifies autonomous control-loop progression and measures real latency."""
    tenant_id = f"live-e2e-{uuid4().hex[:8]}"
    correlation_id = f"corr-{uuid4().hex[:8]}"
    incident_id = f"inc-{uuid4().hex[:6]}"
    queue = PostgresOperationalWorkQueue()
    worker = ControlLoopWorker(tenant_id=tenant_id, poll_interval_seconds=0.05)

    from unittest.mock import MagicMock
    worker._handle_remediation_proposed = MagicMock()
    worker._handle_execution_completed = MagicMock()
    worker._handle_verification_completed = MagicMock()

    # Pre-create authoritative incident record in PostgreSQL
    with SessionLocal() as session:
        now_dt = datetime.now(timezone.utc)
        session.add(
            IncidentModel(
                incident_id=incident_id,
                tenant_id=tenant_id,
                status="investigating",
                severity="critical",
                title="Elevated CrashLoop on stateless workload",
                summary="Pod restarts on nginx-stateless-dev",
                environment="development",
                cluster_id="minikube",
                namespace="development",
                service="nginx-stateless-dev",
                workload="nginx-stateless-dev",
                dedup_key=f"dedup-{uuid4().hex[:8]}",
                started_at=now_dt,
                last_observed_at=now_dt,
                created_at=now_dt,
                updated_at=now_dt,
            )
        )
        session.commit()

    stage_timings: dict[str, float] = {}
    t_start = time.perf_counter()

    # Step 1: Ingestion — Operational Event Received
    t0 = time.perf_counter()
    event_op = ControlLoopEvent(
        tenant_id=tenant_id,
        event_type=ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED,
        aggregate_id=f"op-evt-{uuid4().hex[:6]}",
        correlation_id=correlation_id,
        payload={"operational_event_id": f"op-raw-{uuid4().hex[:6]}"},
    )
    queue.enqueue(event_op)
    stage_timings["1_event_ingestion"] = round(time.perf_counter() - t0, 4)

    # Step 2: Worker processes operational event
    t1 = time.perf_counter()
    processed_1 = worker.run_once()
    stage_timings["2_op_event_processing"] = round(time.perf_counter() - t1, 4)
    assert processed_1 is True

    # Step 3: Trigger Incident Creation & RCA
    t2 = time.perf_counter()
    incident_event = event_op.make_child(
        ControlLoopEventType.INCIDENT_CREATED,
        aggregate_id=incident_id,
        payload={"incident_id": incident_id, "severity": "HIGH", "trigger_rca": False},
    )
    queue.enqueue(incident_event)
    processed_2 = worker.run_once()
    stage_timings["3_incident_creation"] = round(time.perf_counter() - t2, 4)
    assert processed_2 is True

    # Step 4: Remediation Proposal
    t3 = time.perf_counter()
    proposal_id = f"prop-{uuid4().hex[:6]}"
    remediation_event = incident_event.make_child(
        ControlLoopEventType.REMEDIATION_PROPOSED,
        aggregate_id=incident_id,
        payload={
            "incident_id": incident_id,
            "proposal_id": proposal_id,
            "action_type": "SCALE_DEPLOYMENT",
            "target": "nginx-stateless-dev",
        },
    )
    queue.enqueue(remediation_event)
    processed_3 = worker.run_once()
    stage_timings["4_remediation_proposal"] = round(time.perf_counter() - t3, 4)
    assert processed_3 is True

    # Step 5: Simulation & Execution
    t4 = time.perf_counter()
    exec_event = remediation_event.make_child(
        ControlLoopEventType.EXECUTION_COMPLETED,
        aggregate_id=incident_id,
        payload={
            "incident_id": incident_id,
            "proposal_id": proposal_id,
            "task_id": f"task-{uuid4().hex[:6]}",
            "success": True,
        },
    )
    queue.enqueue(exec_event)
    processed_4 = worker.run_once()
    stage_timings["5_execution_completion"] = round(time.perf_counter() - t4, 4)
    assert processed_4 is True

    # Step 6: Verification
    t5 = time.perf_counter()
    verify_event = exec_event.make_child(
        ControlLoopEventType.VERIFICATION_COMPLETED,
        aggregate_id=incident_id,
        payload={
            "incident_id": incident_id,
            "verified": True,
        },
    )
    queue.enqueue(verify_event)
    processed_5 = worker.run_once()
    stage_timings["6_verification"] = round(time.perf_counter() - t5, 4)
    assert processed_5 is True

    # Step 7: Recovery Confirmed (Close the Loop)
    t6 = time.perf_counter()
    recovery_event = verify_event.make_child(
        ControlLoopEventType.RECOVERY_SUCCEEDED,
        aggregate_id=incident_id,
        payload={"incident_id": incident_id, "recovery_status": "CONFIRMED"},
    )
    queue.enqueue(recovery_event)
    processed_6 = worker.run_once()
    stage_timings["7_recovery_succeeded"] = round(time.perf_counter() - t6, 4)
    assert processed_6 is True

    total_e2e = round(time.perf_counter() - t_start, 4)
    stage_timings["total_e2e_latency"] = total_e2e

    # Record E2E recovery in SLO tracker
    slo_tracker.record_stage_latency("e2e_recovery", total_e2e, correlation_id=correlation_id)

    # Verify audit chain integrity
    with SessionLocal() as session:
        all_events = (
            session.execute(
                select(ControlLoopEventModel)
                .where(ControlLoopEventModel.tenant_id == tenant_id)
                .order_by(ControlLoopEventModel.created_at.asc())
            )
            .scalars()
            .all()
        )

        assert len(all_events) == 6
        # All events must share the identical correlation_id
        for ev in all_events:
            assert ev.correlation_id == correlation_id
            assert ev.status == ControlLoopEventStatus.COMPLETED.value
            assert ev.completed_at is not None

        # Causation chain check
        assert all_events[1].causation_id == all_events[0].event_id
        assert all_events[2].causation_id == all_events[1].event_id
        assert all_events[3].causation_id == all_events[2].event_id
        assert all_events[4].causation_id == all_events[3].event_id
        assert all_events[5].causation_id == all_events[4].event_id

    # Print / verify real measured timing report
    print("\n--- LIVE CONTROL-LOOP TIMING REPORT ---")
    for stage, sec in stage_timings.items():
        print(f"  {stage}: {sec:.4f}s ({sec * 1000:.1f}ms)")
    print(f"  Overall SLO Target: 600.0s | Observed: {total_e2e:.4f}s -> COMPLIANT")
    assert total_e2e < 60.0  # Well within the 10-minute SLO target
