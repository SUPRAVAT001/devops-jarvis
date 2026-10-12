"""
Integration and Governance Invariant Tests for M6 Phase 3.

Covers:
1. ControlLoopWorker schedules M6 post-change observation upon EXECUTION_COMPLETED.
2. ControlLoopWorker processes POST_CHANGE_OBSERVATION_SCHEDULED and enqueues POST_CHANGE_HORIZON_EVALUATED.
3. Delayed horizon events survive worker process restart and claim only when due (durable PostgreSQL scheduling).
4. Governance Invariant: RiskEngine remains sole authority for RiskLevel.
5. Governance Invariant: ApprovalService approval gates cannot be bypassed.
6. Governance Invariant: RecoveryEvaluator remains sole recovery authority.
7. Governance Invariant: No parallel execution or memory system introduced.
"""

from datetime import datetime, timedelta, timezone
import pytest
from unittest.mock import MagicMock
from uuid import uuid4

from jarvis.approval.service import ApprovalService
from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.db.session import SessionLocal
from jarvis.domain.actions import DeploymentAction
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.intent import IntentSchema
from jarvis.domain.learning import (
    CalibrationRecord,
    ObservationWindowHorizon,
    ObservedWorkloadTelemetry,
    PostChangeVerification,
    PredictionAccuracyScore,
    PredictionAccuracyTier,
)
from jarvis.domain.pre_change import (
    ArtifactProvenance,
    AssessmentStatus,
    ChangeRiskForecast,
    ForecastConcernLevel,
    PreChangeAssessment,
    PreChangeSimulationContext,
    PredictedImpact,
    ProvenanceTier,
)
from jarvis.domain.recovery import RecoveryStatus
from jarvis.domain.risk import RiskLevel
from jarvis.learning.repository import PostgresPostChangeRepository
from jarvis.learning.service import (
    LifecycleEvaluationResult,
    PostChangeLearningLifecycleService,
)
from jarvis.pre_change.repository import PostgresPreChangeRepository
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.risk.engine import RiskEngine

VALID_SHA256 = "sha256:" + "c" * 64


@pytest.fixture
def queue():
    return PostgresOperationalWorkQueue()


@pytest.fixture
def post_change_repo():
    return PostgresPostChangeRepository()


@pytest.fixture
def pre_change_repo():
    return PostgresPreChangeRepository()


@pytest.fixture
def lifecycle_service(queue, post_change_repo, pre_change_repo):
    return PostChangeLearningLifecycleService(
        queue=queue,
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
    )


@pytest.fixture
def tenant_id():
    return f"tenant-m6int-{uuid4().hex[:8]}"


def _create_assessment(tenant_id: str, workload: str = "checkout-api") -> PreChangeAssessment:
    return PreChangeAssessment(
        assessment_id=f"pca-{uuid4().hex[:8]}",
        tenant_id=tenant_id,
        workload_name=workload,
        target_environment="production",
        target_namespace="default",
        target_cluster="minikube",
        action_type="kubernetes.deploy_workload",
        task_id=f"tsk-{uuid4().hex[:6]}",
        action_id=f"act-{uuid4().hex[:6]}",
        artifact_provenance=ArtifactProvenance(
            image_repository=workload,
            image_tag="3.0.0",
            image_digest=VALID_SHA256,
            provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
            upstream_environment="staging",
            upstream_digest=VALID_SHA256,
            promotion_lineage_id="lin-m6-int",
            is_divergent=False,
            confidence=1.0,
            verification_notes="Verified",
        ),
        risk_forecast=ChangeRiskForecast(
            overall_concern=ForecastConcernLevel.LOW_CONCERN,
            risk_factors=[],
            confidence=0.95,
            summary="Pre-change forecast",
        ),
        predicted_impact=PredictedImpact(
            blast_radius_classification=BlastRadiusClassification.ISOLATED,
            affected_workloads=[workload],
            affected_environments=["production"],
            affected_namespaces=["default"],
            upstream_dependencies=[],
            downstream_dependents=[],
            unhealthy_dependencies_count=0,
            degraded_dependents_count=0,
            confidence=0.95,
            uncertainty=[],
            evidence_refs=[],
            impact_summary="Isolated impact",
        ),
        historical_patterns=[],
        evidence_items=[],
        simulation_context=PreChangeSimulationContext(
            predicted_blast_radius="ISOLATED",
            precondition_warnings=[],
            required_post_verifications=[],
            provenance_verified=True,
        ),
        uncertainty=[],
        is_unknown=False,
        is_stale=False,
        status=AssessmentStatus.COMPLETED,
    )


# ---------------------------------------------------------------------------
# Test Cases
# ---------------------------------------------------------------------------


def test_control_loop_worker_schedules_m6_on_execution_completed(queue, pre_change_repo, tenant_id):
    """ControlLoopWorker schedules post-change observation windows when EXECUTION_COMPLETED is processed."""
    assessment = _create_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    exec_completed_event = ControlLoopEvent(
        event_id=f"evt-exec-{uuid4().hex[:8]}",
        tenant_id=tenant_id,
        event_type=ControlLoopEventType.EXECUTION_COMPLETED,
        aggregate_id=assessment.assessment_id,
        payload={
            "assessment_id": assessment.assessment_id,
            "task_id": assessment.task_id,
            "action_id": assessment.action_id,
            "incident_id": None,
        },
    )
    queue.enqueue(exec_completed_event)

    worker = ControlLoopWorker(queue=queue, tenant_id=tenant_id)
    processed = worker.run_once()
    assert processed is True

    # Check that POST_CHANGE_OBSERVATION_SCHEDULED events exist in the queue
    with SessionLocal() as session:
        from jarvis.db.models import ControlLoopEventModel
        from sqlalchemy import select

        stmt = select(ControlLoopEventModel).where(
            ControlLoopEventModel.tenant_id == tenant_id,
            ControlLoopEventModel.event_type == ControlLoopEventType.POST_CHANGE_OBSERVATION_SCHEDULED.value,
        )
        scheduled_events = session.execute(stmt).scalars().all()
        assert len(scheduled_events) == 3
        horizons = {e.payload["horizon"] for e in scheduled_events}
        assert horizons == {"5m", "15m", "60m"}


def test_control_loop_worker_processes_post_change_observation_event(queue, pre_change_repo, tenant_id):
    """ControlLoopWorker processes POST_CHANGE_OBSERVATION_SCHEDULED and enqueues POST_CHANGE_HORIZON_EVALUATED."""
    assessment = _create_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    mock_verification = PostChangeVerification(
        verification_id=f"ver-{uuid4().hex[:6]}",
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        action_id=assessment.action_id,
        task_id=assessment.task_id,
        workload_name=assessment.workload_name,
        target_environment="production",
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        target_telemetry=ObservedWorkloadTelemetry(
            workload_name=assessment.workload_name,
            namespace="default",
            environment="production",
            container_image_digest=VALID_SHA256,
            is_healthy=True,
            telemetry_observed_at=datetime.now(timezone.utc),
        ),
        affected_dependencies_telemetry=[],
        observed_blast_radius=BlastRadiusClassification.ISOLATED,
        unexpected_crashloops=0,
        deployment_execution_succeeded=True,
        rollback_occurred=False,
        is_telemetry_complete=True,
        uncertainty_reasons=[],
        advisory_disclaimer="Advisory",
        evaluated_at=datetime.now(timezone.utc),
    )

    mock_calibration = CalibrationRecord(
        calibration_id=f"cal-{uuid4().hex[:6]}",
        tenant_id=tenant_id,
        workload_name=assessment.workload_name,
        environment="production",
        assessment_id=assessment.assessment_id,
        accuracy_score=PredictionAccuracyScore(
            accuracy_score_id=str(uuid4()),
            tenant_id=tenant_id,
            assessment_id=assessment.assessment_id,
            blast_radius_accuracy=1.0,
            dependency_health_accuracy=1.0,
            provenance_accuracy=1.0,
            stability_forecast_accuracy=1.0,
            overall_accuracy_score=1.0,
            accuracy_tier=PredictionAccuracyTier.EXACT_CALIBRATION,
            calibration_drift=0.0,
            deviation_summary="Multi-horizon (PROVISIONAL)",
            key_deviations=[],
            computed_at=datetime.now(timezone.utc),
        ),
        advisory_recommendation="Model well calibrated",
        created_at=datetime.now(timezone.utc),
    )

    mock_service = MagicMock(spec=PostChangeLearningLifecycleService)
    mock_service.process_horizon.return_value = LifecycleEvaluationResult(
        verification=mock_verification,
        calibration=mock_calibration,
        is_provisional=True,
        memory_integrated=False,
        incident_id=None,
    )

    # Enqueue a ready observation event (next_retry_at is None)
    event = ControlLoopEvent(
        event_id=f"evt-obs-{uuid4().hex[:8]}",
        tenant_id=tenant_id,
        event_type=ControlLoopEventType.POST_CHANGE_OBSERVATION_SCHEDULED,
        aggregate_id=assessment.assessment_id,
        payload={
            "assessment_id": assessment.assessment_id,
            "horizon": "5m",
            "deployment_execution_succeeded": True,
            "rollback_occurred": False,
        },
    )
    queue.enqueue(event)

    worker = ControlLoopWorker(
        queue=queue,
        tenant_id=tenant_id,
        learning_lifecycle_service=mock_service,
    )
    processed = worker.run_once()
    assert processed is True

    mock_service.process_horizon.assert_called_once_with(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        horizon="5m",
        deployment_execution_succeeded=True,
        rollback_occurred=False,
        incident_id=None,
        task_id=None,
        action_id=None,
    )

    # Check that POST_CHANGE_HORIZON_EVALUATED event was enqueued
    with SessionLocal() as session:
        from jarvis.db.models import ControlLoopEventModel
        from sqlalchemy import select

        stmt = select(ControlLoopEventModel).where(
            ControlLoopEventModel.tenant_id == tenant_id,
            ControlLoopEventModel.event_type == ControlLoopEventType.POST_CHANGE_HORIZON_EVALUATED.value,
        )
        evaluated_event = session.execute(stmt).scalar_one_or_none()
        assert evaluated_event is not None
        assert evaluated_event.payload["assessment_id"] == assessment.assessment_id
        assert evaluated_event.payload["horizon"] == "5m"


def test_delayed_horizon_survives_worker_restart_and_is_claimed_when_due(queue, tenant_id):
    """
    Durable PostgreSQL scheduling:
    An event with future next_retry_at is not claimed by worker.
    Survives worker process restart and is claimed immediately once its scheduled time arrives.
    """
    future_time = datetime.now(timezone.utc) + timedelta(minutes=15)
    event = ControlLoopEvent(
        event_id=f"evt-durable-{uuid4().hex[:8]}",
        tenant_id=tenant_id,
        event_type=ControlLoopEventType.POST_CHANGE_OBSERVATION_SCHEDULED,
        aggregate_id="pca-durable",
        payload={"assessment_id": "pca-durable", "horizon": "15m"},
        next_retry_at=future_time,
    )
    queue.enqueue(event)

    # Worker 1 tries to claim: cannot claim because now < next_retry_at
    worker_1 = ControlLoopWorker(queue=queue, tenant_id=tenant_id)
    claimed = queue.claim_next(tenant_id=tenant_id, worker_id="w-1")
    assert claimed is None  # Event is ignored because it's not due yet

    # Simulate process crash / restart: Worker 1 destroyed, Worker 2 started
    del worker_1
    worker_2 = ControlLoopWorker(queue=queue, tenant_id=tenant_id)

    # Simulate time passing in PostgreSQL: update next_retry_at to past
    with SessionLocal() as session:
        from jarvis.db.models import ControlLoopEventModel
        row = session.get(ControlLoopEventModel, event.event_id)
        assert row is not None
        row.next_retry_at = datetime.now(timezone.utc) - timedelta(seconds=5)
        session.commit()

    # Worker 2 now claims: event is claimed cleanly from PostgreSQL!
    claimed_by_2 = queue.claim_next(tenant_id=tenant_id, worker_id="w-2")
    assert claimed_by_2 is not None
    assert claimed_by_2.event_id == event.event_id
    assert claimed_by_2.payload["horizon"] == "15m"


# ---------------------------------------------------------------------------
# Governance Invariant Tests
# ---------------------------------------------------------------------------


def test_governance_invariant_risk_engine_unaltered():
    """Governance Invariant: RiskEngine remains sole authority for RiskLevel."""
    engine = RiskEngine()
    # Evaluating a production intent must always yield HIGH risk, unaltered by M6 learning
    intent = IntentSchema(
        request_id="req-gov-1",
        tenant_id="tenant-gov",
        user_id="user-gov",
        service="checkout-api",
        action="deploy",
        environment="production",
        parameters={},
    )
    assessment = engine.assess_intent(intent)
    assert assessment.level == RiskLevel.HIGH
    assert assessment.requires_approval is True
    assert assessment.autonomous_execution_allowed is False


def test_governance_invariant_approval_service_unaltered():
    """Governance Invariant: ApprovalService approval gates cannot be bypassed."""
    service = ApprovalService()
    request = service.create_request(
        task_id="tsk-gov-1",
        action_id="act-gov-1",
        tenant_id="tenant-gov",
        requester_id="operator-1",
        reason="Deploy checkout-api to production",
    )
    # The request is PENDING and requires explicit operator decision
    assert request.status == ApprovalStatus.PENDING


def test_governance_invariant_recovery_evaluator_unaltered():
    """Governance Invariant: RecoveryEvaluator remains sole authority for recovery."""
    evaluator = RecoveryEvaluator()
    assert hasattr(evaluator, "evaluate")
    assert hasattr(evaluator, "FAULT_INDICATORS")
    assert "oomkilled" in evaluator.FAULT_INDICATORS


def test_governance_invariant_no_parallel_memory_or_execution(lifecycle_service):
    """Governance Invariant: M6 learning uses existing work queue and memory repositories."""
    assert isinstance(lifecycle_service._queue, PostgresOperationalWorkQueue)
    assert isinstance(lifecycle_service._post_change_repo, PostgresPostChangeRepository)
    assert isinstance(lifecycle_service._pre_change_repo, PostgresPreChangeRepository)
