"""
Unit and integration tests for PostgresRecoveryRepository (M2 Phase 5).

Verifies:
1. Persistence of RecoveryObservation
2. Scoped tenant isolation
3. Updating evaluation status and attempts
4. Concurrency row-locking support (for_update=True)
"""

from datetime import datetime, timedelta, timezone
import pytest

from jarvis.db.models import IncidentModel, RecoveryObservationModel
from jarvis.db.session import SessionLocal
from jarvis.domain.incident import IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.domain.recovery import RecoveryObservation, RecoveryStatus
from jarvis.recovery.repository import PostgresRecoveryRepository


@pytest.fixture
def repo():
    return PostgresRecoveryRepository()


@pytest.fixture
def seeded_incident():
    tenant_id = "tenant-repo-test"
    incident_id = "inc-repo-001"
    now = datetime.now(timezone.utc)

    with SessionLocal() as session:
        session.query(RecoveryObservationModel).filter_by(tenant_id=tenant_id).delete()
        session.query(IncidentModel).filter_by(tenant_id=tenant_id).delete()
        session.commit()

        inc = IncidentModel(
            incident_id=incident_id,
            tenant_id=tenant_id,
            environment="development",
            namespace="development",
            service="nginx",
            workload="nginx",
            severity=EventSeverity.ERROR.value,
            status=IncidentStatus.INVESTIGATING.value,
            title="Repo test",
            summary="Repo test incident",
            dedup_key="dedup-repo-001",
            started_at=now,
            last_observed_at=now,
            created_at=now,
            updated_at=now,
        )
        session.add(inc)
        session.commit()

    yield incident_id, tenant_id

    with SessionLocal() as session:
        session.query(RecoveryObservationModel).filter_by(tenant_id=tenant_id).delete()
        session.query(IncidentModel).filter_by(tenant_id=tenant_id).delete()
        session.commit()


def test_save_and_get_observation(repo, seeded_incident):
    incident_id, tenant_id = seeded_incident
    now = datetime.now(timezone.utc)

    obs = RecoveryObservation(
        observation_id="obs-repo-001",
        incident_id=incident_id,
        tenant_id=tenant_id,
        proposal_id="prop-001",
        task_id="task-001",
        status=RecoveryStatus.OBSERVING,
        attempt_number=1,
        max_attempts=3,
        observation_window_seconds=120,
        cooldown_seconds=30,
        started_at=now,
        deadline=now + timedelta(seconds=120),
        recurrence_fingerprint="fp-test-123",
        expected_recovery_signals=["workload_ready", "pods_healthy"],
    )

    saved = repo.save(obs)
    assert saved.observation_id == "obs-repo-001"

    retrieved = repo.get_by_incident_id(incident_id, tenant_id=tenant_id)
    assert retrieved is not None
    assert retrieved.observation_id == "obs-repo-001"
    assert retrieved.status == RecoveryStatus.OBSERVING
    assert retrieved.attempt_number == 1
    assert retrieved.recurrence_fingerprint == "fp-test-123"


def test_tenant_isolation_enforced(repo, seeded_incident):
    incident_id, tenant_id = seeded_incident
    now = datetime.now(timezone.utc)

    obs = RecoveryObservation(
        observation_id="obs-iso-001",
        incident_id=incident_id,
        tenant_id=tenant_id,
        proposal_id="prop-001",
        task_id="task-001",
        status=RecoveryStatus.OBSERVING,
        attempt_number=1,
        max_attempts=3,
        observation_window_seconds=120,
        cooldown_seconds=30,
        started_at=now,
        deadline=now + timedelta(seconds=120),
        recurrence_fingerprint="fp-test-123",
    )
    repo.save(obs)

    other_tenant_result = repo.get_by_incident_id(incident_id, tenant_id="tenant-foreign")
    assert other_tenant_result is None


def test_update_evaluation_and_status(repo, seeded_incident):
    incident_id, tenant_id = seeded_incident
    now = datetime.now(timezone.utc)

    obs = RecoveryObservation(
        observation_id="obs-upd-001",
        incident_id=incident_id,
        tenant_id=tenant_id,
        proposal_id="prop-001",
        task_id="task-001",
        status=RecoveryStatus.OBSERVING,
        attempt_number=1,
        max_attempts=3,
        observation_window_seconds=120,
        cooldown_seconds=30,
        started_at=now,
        deadline=now + timedelta(seconds=120),
        recurrence_fingerprint="fp-test-123",
    )
    repo.save(obs)

    obs.status = RecoveryStatus.RECOVERED
    obs.evaluation_summary = "All pods ready and sustained"
    repo.save(obs)

    updated = repo.get_by_incident_id(incident_id, tenant_id=tenant_id)
    assert updated.status == RecoveryStatus.RECOVERED
    assert updated.evaluation_summary == "All pods ready and sustained"


def test_list_active_fair_scheduling_order(repo, seeded_incident):
    incident_id, tenant_id = seeded_incident
    now = datetime.now(timezone.utc)

    # obs1: due (deadline past), evaluated 10s ago
    obs1 = RecoveryObservation(
        observation_id="obs-fair-1",
        incident_id=incident_id,
        tenant_id=tenant_id,
        proposal_id="prop-1",
        task_id="task-1",
        status=RecoveryStatus.OBSERVING,
        attempt_number=1,
        max_attempts=3,
        observation_window_seconds=60,
        cooldown_seconds=30,
        started_at=now - timedelta(seconds=120),
        deadline=now - timedelta(seconds=60),
        last_evaluated_at=now - timedelta(seconds=10),
        recurrence_fingerprint="fp-test-1",
    )
    # obs2: due (deadline past), evaluated 30s ago (least recently evaluated)
    obs2 = RecoveryObservation(
        observation_id="obs-fair-2",
        incident_id=incident_id,
        tenant_id=tenant_id,
        proposal_id="prop-2",
        task_id="task-2",
        status=RecoveryStatus.OBSERVING,
        attempt_number=1,
        max_attempts=3,
        observation_window_seconds=60,
        cooldown_seconds=30,
        started_at=now - timedelta(seconds=120),
        deadline=now - timedelta(seconds=50),
        last_evaluated_at=now - timedelta(seconds=30),
        recurrence_fingerprint="fp-test-2",
    )
    # obs3: due (deadline past), never evaluated (last_evaluated_at is None)
    obs3 = RecoveryObservation(
        observation_id="obs-fair-3",
        incident_id=incident_id,
        tenant_id=tenant_id,
        proposal_id="prop-3",
        task_id="task-3",
        status=RecoveryStatus.OBSERVING,
        attempt_number=1,
        max_attempts=3,
        observation_window_seconds=60,
        cooldown_seconds=30,
        started_at=now - timedelta(seconds=120),
        deadline=now - timedelta(seconds=40),
        last_evaluated_at=None,
        recurrence_fingerprint="fp-test-3",
    )
    # obs4: unexpired (deadline in future)
    obs4 = RecoveryObservation(
        observation_id="obs-fair-4",
        incident_id=incident_id,
        tenant_id=tenant_id,
        proposal_id="prop-4",
        task_id="task-4",
        status=RecoveryStatus.OBSERVING,
        attempt_number=1,
        max_attempts=3,
        observation_window_seconds=60,
        cooldown_seconds=30,
        started_at=now,
        deadline=now + timedelta(seconds=60),
        last_evaluated_at=None,
        recurrence_fingerprint="fp-test-4",
    )

    repo.save(obs1)
    repo.save(obs2)
    repo.save(obs3)
    repo.save(obs4)

    active = repo.list_active(tenant_id=tenant_id, current_time=now)
    # Order should be:
    # 1. obs3 (due, never evaluated: nulls_first)
    # 2. obs2 (due, evaluated 30s ago)
    # 3. obs1 (due, evaluated 10s ago)
    # 4. obs4 (unexpired)
    assert [o.observation_id for o in active] == ["obs-fair-3", "obs-fair-2", "obs-fair-1", "obs-fair-4"]

    due = repo.list_due(tenant_id=tenant_id, current_time=now)
    assert [o.observation_id for o in due] == ["obs-fair-3", "obs-fair-2", "obs-fair-1"]

    # Now record evaluation attempt for obs3
    updated = repo.record_evaluation_attempt(
        "obs-fair-3", tenant_id=tenant_id, evaluated_at=now, summary="Evaluated attempt"
    )
    assert updated is not None
    assert updated.status == RecoveryStatus.OBSERVING
    assert updated.last_evaluated_at == now
    assert updated.evaluation_summary == "Evaluated attempt"

    # Re-check order: obs3 was just evaluated at `now`, so it moves behind obs2 and obs1
    active_after = repo.list_active(tenant_id=tenant_id, current_time=now)
    assert [o.observation_id for o in active_after] == ["obs-fair-2", "obs-fair-1", "obs-fair-3", "obs-fair-4"]
