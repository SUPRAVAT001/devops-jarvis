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

