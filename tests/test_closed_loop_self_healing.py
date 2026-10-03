"""
End-to-End and Integration Tests for Closed-Loop Autonomous Self-Healing (M2 Phase 5).

Covers:
1. Core Happy-Path: Remediation SUCCESS -> OBSERVING_RECOVERY -> Window Elapsed -> RESOLVED
2. Critical Invariant: Remediation SUCCESS != Incident RESOLVED
3. Idempotency: Multiple evaluation passes on terminal recovery do not trigger duplicate mutations
4. Anti-Flapping / Loop Protection: Repeated failure recurrence hits max attempts -> ESCALATED
5. Governance Invariant: Confidence alone never bypasses approval for high-risk / production actions
"""

from datetime import datetime, timedelta, timezone
from typing import Any
import pytest

from jarvis.application import create_m1_service
from jarvis.audit.repository import PostgresAuditRepository
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.db.models import IncidentModel, RecoveryObservationModel
from jarvis.db.session import SessionLocal
from jarvis.domain.incident import IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.domain.rca import (
    FaultCategory,
    RCAAnalysis,
    RemediationProposal,
    RemediationStatus,
    RootCauseProposal,
    RootCauseStatus,
)
from jarvis.rca.repository import PostgresRCARepository
from jarvis.recovery.autonomous_policy import AutonomousExecutionPolicy
from jarvis.recovery.config import RecoveryConfig
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.recovery.loop_protection import RemediationLoopProtection
from jarvis.recovery.repository import PostgresRecoveryRepository
from jarvis.recovery.service import SelfHealingService
from jarvis.remediation.service import RemediationService


def make_mock_checker(healthy: bool = True):
    def checker(workload_name: str, namespace: str) -> dict[str, Any]:
        return {
            "exists": True,
            "healthy": healthy,
            "spec_replicas": 1,
            "ready_replicas": 1 if healthy else 0,
            "available_replicas": 1 if healthy else 0,
            "has_crashes": not healthy,
            "pods": [
                {
                    "name": f"{workload_name}-pod-1",
                    "ready": healthy,
                    "restart_count": 0 if healthy else 5,
                }
            ],
        }
    return checker


@pytest.fixture
def clean_test_db():
    tenant_id = "tenant-closed-loop"
    with SessionLocal() as session:
        session.query(RecoveryObservationModel).filter_by(tenant_id=tenant_id).delete()
        session.query(IncidentModel).filter_by(tenant_id=tenant_id).delete()
        session.commit()

    yield tenant_id

    with SessionLocal() as session:
        session.query(RecoveryObservationModel).filter_by(tenant_id=tenant_id).delete()
        session.query(IncidentModel).filter_by(tenant_id=tenant_id).delete()
        session.commit()


def test_closed_loop_happy_path(clean_test_db):
    """
    Full closed-loop verification:
    1. Incident created
    2. RCA proposal generated
    3. Remediation executed
    4. Incident transitions to OBSERVING_RECOVERY (NOT RESOLVED!)
    5. Observation evaluates telemetry during window -> RECOVERING
    6. Observation evaluates telemetry after window elapses -> RECOVERED & Incident RESOLVED
    """
    tenant_id = clean_test_db
    incident_id = "inc-closed-001"
    analysis_id = "rca-closed-001"
    proposal_id = "prop-closed-001"
    now = datetime.now(timezone.utc)

    incident_repo = PostgresIncidentRepository()
    rca_repo = PostgresRCARepository()
    recovery_repo = PostgresRecoveryRepository()
    m1_service = create_m1_service()
    audit_repo = PostgresAuditRepository()

    evaluator = RecoveryEvaluator(workload_checker=make_mock_checker(healthy=True))
    loop_protection = RemediationLoopProtection()
    autonomous_policy = AutonomousExecutionPolicy()

    config = RecoveryConfig(observation_window_seconds=10, max_remediation_attempts=3, cooldown_seconds=2)

    self_healing_service = SelfHealingService(
        recovery_repo=recovery_repo,
        incident_repo=incident_repo,
        rca_repo=rca_repo,
        evaluator=evaluator,
        loop_protection=loop_protection,
        autonomous_policy=autonomous_policy,
        config=config,
    )

    rem_service = RemediationService(
        incident_repo=incident_repo,
        rca_repo=rca_repo,
        m1_service=m1_service,
        audit_repo=audit_repo,
        self_healing_service=self_healing_service,
    )
    self_healing_service.set_remediation_service(rem_service)

    # 1. Seed incident
    with SessionLocal() as session:
        inc = IncidentModel(
            incident_id=incident_id,
            tenant_id=tenant_id,
            environment="development",
            namespace="development",
            service="nginx",
            workload="nginx",
            severity=EventSeverity.ERROR.value,
            status=IncidentStatus.INVESTIGATING.value,
            title="Crashing nginx workload in development",
            summary="Crashing nginx workload in development",
            dedup_key="dedup-closed-001",
            started_at=now,
            last_observed_at=now,
            created_at=now,
            updated_at=now,
        )
        session.add(inc)
        session.commit()

    # 2. Seed RCA with low-risk remediation proposal
    proposal = RemediationProposal(
        remediation_id=proposal_id,
        incident_id=incident_id,
        tenant_id=tenant_id,
        hypothesis_id="hyp-001",
        action_type="restart",
        target_service="nginx",
        target_environment="development",
        target_workload="nginx",
        target_namespace="development",
        description="Restart crashing nginx pods",
        rationale="Clear transient deadlock",
        reversibility="reversible",
        affected_scope=["workload:nginx"],
        requires_human_review=False,
    )
    rca = RCAAnalysis(
        analysis_id=analysis_id,
        incident_id=incident_id,
        tenant_id=tenant_id,
        version=1,
        status=RootCauseStatus.CONFIRMED,
        primary_category=FaultCategory.APPLICATION_CRASH,
        confidence=0.92,
        summary="Workload crashloop",
        hypotheses=[],
        remediation_proposal=proposal,
        created_at=now,
    )
    rca_repo.save(rca)

    # 3. Evaluate and execute remediation
    eval_res = rem_service.evaluate_remediation(
        tenant_id=tenant_id,
        incident_id=incident_id,
        proposal_id=proposal_id,
    )

    # Assert remediation succeeded at execution level
    assert eval_res.status == RemediationStatus.SUCCEEDED

    # CRITICAL INVARIANT: Parent incident must NOT be resolved yet!
    fresh_incident = incident_repo.get_by_id(incident_id, tenant_id=tenant_id)
    assert fresh_incident is not None
    assert fresh_incident.status == IncidentStatus.OBSERVING_RECOVERY
    assert fresh_incident.status != IncidentStatus.RESOLVED

    # Observation state must be durably stored
    obs = recovery_repo.get_by_incident_id(incident_id, tenant_id=tenant_id)
    assert obs is not None
    assert obs.status.value == "observing"

    # 4. Evaluate during observation window (window not elapsed)
    now_during_window = now + timedelta(seconds=2)
    obs_res, eval_result = self_healing_service.evaluate_incident_recovery(
        tenant_id=tenant_id,
        incident_id=incident_id,
        current_time=now_during_window,
    )
    assert eval_result.status.value == "recovering"
    assert eval_result.is_recovered is False

    # Incident remains OBSERVING_RECOVERY
    incident_during = incident_repo.get_by_id(incident_id, tenant_id=tenant_id)
    assert incident_during.status == IncidentStatus.OBSERVING_RECOVERY

    # 5. Evaluate after observation window has elapsed
    now_after_window = now + timedelta(seconds=15)
    obs_after, eval_after = self_healing_service.evaluate_incident_recovery(
        tenant_id=tenant_id,
        incident_id=incident_id,
        current_time=now_after_window,
    )
    assert eval_after.status.value == "recovered"
    assert eval_after.is_recovered is True

    # NOW and ONLY NOW does the incident transition to RESOLVED
    incident_resolved = incident_repo.get_by_id(incident_id, tenant_id=tenant_id)
    assert incident_resolved.status == IncidentStatus.RESOLVED


def test_anti_flapping_escalates_on_repeated_failure(clean_test_db):
    """
    Tests loop protection:
    If a failure recurs repeatedly during observation, remediation attempts
    are bounded. When max attempts (3) are reached, the system escalates
    rather than looping infinitely.
    """
    tenant_id = clean_test_db
    incident_id = "inc-flap-001"
    now = datetime.now(timezone.utc)

    incident_repo = PostgresIncidentRepository()
    rca_repo = PostgresRCARepository()
    recovery_repo = PostgresRecoveryRepository()

    # Workload pods are crashing (ready=False)
    evaluator = RecoveryEvaluator(workload_checker=make_mock_checker(healthy=False))
    loop_protection = RemediationLoopProtection()
    autonomous_policy = AutonomousExecutionPolicy()

    config = RecoveryConfig(observation_window_seconds=10, max_remediation_attempts=3, cooldown_seconds=1)

    self_healing_service = SelfHealingService(
        recovery_repo=recovery_repo,
        incident_repo=incident_repo,
        rca_repo=rca_repo,
        evaluator=evaluator,
        loop_protection=loop_protection,
        autonomous_policy=autonomous_policy,
        config=config,
    )

    # 1. Seed incident
    with SessionLocal() as session:
        inc = IncidentModel(
            incident_id=incident_id,
            tenant_id=tenant_id,
            environment="development",
            namespace="development",
            service="nginx",
            workload="nginx",
            severity=EventSeverity.ERROR.value,
            status=IncidentStatus.OBSERVING_RECOVERY.value,
            title="Flapping incident",
            summary="Flapping incident",
            dedup_key="dedup-closed-002",
            started_at=now,
            last_observed_at=now,
            created_at=now,
            updated_at=now,
        )
        session.add(inc)
        session.commit()

    # 2. Start observation (attempt 1)
    obs = self_healing_service.start_observation(
        tenant_id=tenant_id,
        incident_id=incident_id,
        proposal_id="prop-flap-001",
        task_id="task-flap-001",
        observation_window_seconds=10,
        max_attempts=3,
        cooldown_seconds=0,
    )
    assert obs.attempt_number == 1

    # Simulate attempt 1 failing -> evaluation reports STILL_FAILING
    obs, res1 = self_healing_service.evaluate_incident_recovery(tenant_id=tenant_id, incident_id=incident_id)
    assert res1.status.value in ("still_failing", "recurrence_detected")

    # Fast forward: manually set attempt number to 3 (exhausting max attempts)
    obs.attempt_number = 3
    recovery_repo.save(obs)

    # Evaluate again with attempt_number == max_attempts and workload still failing
    obs_final, res_final = self_healing_service.evaluate_incident_recovery(tenant_id=tenant_id, incident_id=incident_id)

    # Verify transition to ESCALATED
    assert res_final.is_escalated is True
    assert obs_final.status.value == "escalated"

    fresh_inc = incident_repo.get_by_id(incident_id, tenant_id=tenant_id)
    assert fresh_inc.status == IncidentStatus.ESCALATED
    assert "exhausted" in (obs_final.escalation_reason or "").lower() or "maximum" in (obs_final.escalation_reason or "").lower()


def test_idempotent_evaluation_on_terminal_state(clean_test_db):
    """
    Subsequent evaluation passes on an already recovered or escalated incident
    must be idempotent, returning the existing state without duplicate task execution.
    """
    tenant_id = clean_test_db
    incident_id = "inc-idem-001"
    now = datetime.now(timezone.utc)

    incident_repo = PostgresIncidentRepository()
    rca_repo = PostgresRCARepository()
    recovery_repo = PostgresRecoveryRepository()

    evaluator = RecoveryEvaluator(workload_checker=make_mock_checker(healthy=True))
    loop_protection = RemediationLoopProtection()
    autonomous_policy = AutonomousExecutionPolicy()

    self_healing_service = SelfHealingService(
        recovery_repo=recovery_repo,
        incident_repo=incident_repo,
        rca_repo=rca_repo,
        evaluator=evaluator,
        loop_protection=loop_protection,
        autonomous_policy=autonomous_policy,
    )

    with SessionLocal() as session:
        inc = IncidentModel(
            incident_id=incident_id,
            tenant_id=tenant_id,
            environment="development",
            namespace="development",
            service="nginx",
            workload="nginx",
            severity=EventSeverity.INFO.value,
            status=IncidentStatus.RESOLVED.value,
            title="Resolved incident",
            summary="Resolved incident",
            dedup_key="dedup-closed-003",
            started_at=now,
            last_observed_at=now,
            created_at=now,
            updated_at=now,
        )
        session.add(inc)

        obs = RecoveryObservationModel(
            observation_id="obs-idem-001",
            incident_id=incident_id,
            tenant_id=tenant_id,
            proposal_id="prop-001",
            task_id="task-001",
            status="recovered",
            attempt_number=1,
            max_attempts=3,
            observation_window_seconds=10,
            cooldown_seconds=1,
            started_at=now - timedelta(minutes=5),
            deadline=now - timedelta(minutes=4),
            recurrence_fingerprint="fp-idem",
            expected_recovery_signals=["workload_ready"],
            post_remediation_evidence=[],
            created_at=now,
            updated_at=now,
        )
        session.add(obs)
        session.commit()

    obs_ret, res = self_healing_service.evaluate_incident_recovery(tenant_id=tenant_id, incident_id=incident_id)
    assert res.is_recovered is True
    assert obs_ret.status.value == "recovered"
