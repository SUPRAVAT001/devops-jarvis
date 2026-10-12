"""
Unit tests for M6 Phase 3 — PostChangeLearningLifecycleService.

Tests:
1. Eligible completed deployment enters the evaluation lifecycle.
2. Ineligible or incomplete deployment is not evaluated prematurely.
3. Horizons remain independently tracked.
4. The 60-minute horizon does not block deployment completion.
5. Repeated lifecycle events remain idempotent.
6. Partial-horizon results preserve provisional status.
7. Inconclusive results preserve uncertainty.
8. Deployment outcome and prediction accuracy remain separate.
9. Verified calibration results integrate with M4.2 memory.
10. Duplicate processing does not create duplicate memory records.
11. Tenant isolation is preserved.
12. Missing memory associations are handled safely.
13. No causal relationship is fabricated.
14. Horizon status inspection.
"""

from datetime import datetime, timedelta, timezone
import pytest
from uuid import uuid4

from jarvis.control_loop.events import ControlLoopEventType
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.learning import (
    M6_ADVISORY_DISCLAIMER,
    ObservationWindowHorizon,
    ObservedWorkloadTelemetry,
    PredictionAccuracyTier,
)
from jarvis.domain.memory import (
    IncidentTimelineEventType,
    PostIncidentLearningRecord,
)
from jarvis.domain.observability import EventSeverity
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
from jarvis.learning.collector import PostChangeTelemetryCollector
from jarvis.learning.evaluator import PredictionAccuracyEvaluator
from jarvis.learning.repository import PostgresPostChangeRepository
from jarvis.learning.service import (
    AssessmentNotFoundError,
    PostChangeLearningLifecycleService,
    TenantMismatchError,
)
from jarvis.memory.learning import PostIncidentLearningService
from jarvis.memory.repository import PostgresIncidentMemoryRepository
from jarvis.memory.timeline import IncidentTimelineService
from jarvis.pre_change.repository import PostgresPreChangeRepository

VALID_SHA256 = "sha256:" + "b" * 64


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
def memory_repo():
    return PostgresIncidentMemoryRepository()


@pytest.fixture
def memory_service(memory_repo):
    return PostIncidentLearningService(memory_repo=memory_repo)


@pytest.fixture
def timeline_service(memory_repo):
    return IncidentTimelineService(memory_repo=memory_repo)


@pytest.fixture
def lifecycle_service(queue, post_change_repo, pre_change_repo, memory_service, memory_repo, timeline_service):
    return PostChangeLearningLifecycleService(
        queue=queue,
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
        memory_service=memory_service,
        memory_repo=memory_repo,
        timeline_service=timeline_service,
    )


@pytest.fixture
def tenant_id():
    return f"tenant-m6p3-{uuid4().hex[:8]}"


def _create_test_assessment(
    tenant_id: str,
    workload: str = "order-service",
    concern: ForecastConcernLevel = ForecastConcernLevel.LOW_CONCERN,
    blast_radius: BlastRadiusClassification = BlastRadiusClassification.ISOLATED,
) -> PreChangeAssessment:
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
            image_tag="2.0.0",
            image_digest=VALID_SHA256,
            provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
            upstream_environment="staging",
            upstream_digest=VALID_SHA256,
            promotion_lineage_id="lin-m6",
            is_divergent=False,
            confidence=1.0,
            verification_notes="Verified",
        ),
        risk_forecast=ChangeRiskForecast(
            overall_concern=concern,
            risk_factors=[],
            confidence=0.9,
            summary="Pre-change forecast",
        ),
        predicted_impact=PredictedImpact(
            blast_radius_classification=blast_radius,
            affected_workloads=[workload],
            affected_environments=["production"],
            affected_namespaces=["default"],
            upstream_dependencies=[],
            downstream_dependents=[],
            unhealthy_dependencies_count=0,
            degraded_dependents_count=0,
            confidence=0.9,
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


def _create_sample_learning_record(
    tenant_id: str, incident_id: str, memory_repo: PostgresIncidentMemoryRepository
) -> PostIncidentLearningRecord:
    from jarvis.correlation.repository import PostgresIncidentRepository
    from jarvis.domain.incident import Incident, IncidentStatus
    from jarvis.domain.observability import EventSeverity

    now = datetime.now(timezone.utc)
    inc = Incident(
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=IncidentStatus.RESOLVED,
        severity=EventSeverity.CRITICAL,
        title="High error rate in payment-service",
        summary="Payment gateway returning 500s",
        started_at=now,
        last_observed_at=now,
        service="order-service",
        workload="order-service",
        environment="production",
        cluster_id="minikube",
        namespace="default",
        affected_resources=["deployment/order-service"],
        event_ids=[],
        evidence=[],
        relationships=[],
        dedup_key=f"dedup-{uuid4().hex[:8]}",
    )
    PostgresIncidentRepository().save(inc)

    record = PostIncidentLearningRecord(
        learning_id=str(uuid4()),
        tenant_id=tenant_id,
        incident_id=incident_id,
        incident_signature=f"sig-{uuid4().hex[:8]}",
        signature_summary="Database connection pool starvation",
        environment="production",
        cluster_id="minikube",
        workload="order-service",
        lessons_learned=["Tune connection timeout to 5s"],
        prevention_recommendations=["Scale replica count before traffic spikes"],
        created_at=now,
        updated_at=now,
    )
    return memory_repo.save_learning_record(record)


# ---------------------------------------------------------------------------
# Test Cases
# ---------------------------------------------------------------------------


def test_eligible_completed_deployment_enters_lifecycle(lifecycle_service, pre_change_repo, tenant_id):
    """1. Eligible completed deployment schedules 5m, 15m, 60m observation horizons."""
    assessment = _create_test_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    now = datetime.now(timezone.utc)
    events = lifecycle_service.schedule_observation(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        completed_at=now,
        deployment_execution_succeeded=True,
        rollback_occurred=False,
    )

    assert len(events) == 3
    horizons_scheduled = [e.payload["horizon"] for e in events]
    assert horizons_scheduled == ["5m", "15m", "60m"]

    # Verify non-blocking future timestamps
    delays = [(e.next_retry_at - now).total_seconds() for e in events]
    assert pytest.approx(delays[0], abs=2) == 300
    assert pytest.approx(delays[1], abs=2) == 900
    assert pytest.approx(delays[2], abs=2) == 3600


def test_ineligible_missing_assessment_not_evaluated(lifecycle_service, tenant_id):
    """2. Ineligible / non-existent assessment raises AssessmentNotFoundError."""
    with pytest.raises(AssessmentNotFoundError):
        lifecycle_service.schedule_observation(
            tenant_id=tenant_id,
            assessment_id="pca-non-existent",
        )


def test_horizons_remain_independently_tracked(lifecycle_service, pre_change_repo, tenant_id):
    """3. Horizons remain independently tracked (e.g. 5m processed while 15m/60m remain pending)."""
    assessment = _create_test_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    now = datetime.now(timezone.utc)
    target_telemetry = ObservedWorkloadTelemetry(
        workload_name=assessment.workload_name,
        namespace=assessment.target_namespace or "default",
        environment=assessment.target_environment,
        container_image_digest=VALID_SHA256,
        is_healthy=True,
        is_stale=False,
        is_unknown=False,
        telemetry_observed_at=now,
    )

    result_5m = lifecycle_service.process_horizon(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        target_telemetry=target_telemetry,
        dependencies_telemetry=[],
    )

    assert result_5m.verification.horizon == ObservationWindowHorizon.IMMEDIATE_5M
    assert result_5m.is_provisional is True  # Only 5m completed, 15m and 60m are pending
    assert "PROVISIONAL" in result_5m.calibration.accuracy_score.deviation_summary

    status = lifecycle_service.get_horizon_status(tenant_id=tenant_id, assessment_id=assessment.assessment_id)
    assert status["completed_horizons"] == ["5m"]
    assert status["is_complete"] is False


def test_sixty_minute_horizon_does_not_block_deployment(lifecycle_service, pre_change_repo, tenant_id):
    """4. 60-minute horizon does not block deployment execution."""
    assessment = _create_test_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    start_time = datetime.now(timezone.utc)
    events = lifecycle_service.schedule_observation(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        completed_at=start_time,
    )
    elapsed = (datetime.now(timezone.utc) - start_time).total_seconds()

    # Returns virtually immediately (well under 1 second), despite scheduling 60m delay
    assert elapsed < 1.0
    sixty_min_event = next(e for e in events if e.payload["horizon"] == "60m")
    assert sixty_min_event.next_retry_at is not None
    assert sixty_min_event.next_retry_at > start_time + timedelta(minutes=59)


def test_repeated_lifecycle_events_remain_idempotent(lifecycle_service, pre_change_repo, queue, tenant_id):
    """5. Repeated lifecycle completion events do not create duplicate queue entries."""
    assessment = _create_test_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    now = datetime.now(timezone.utc)
    events_1 = lifecycle_service.schedule_observation(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        completed_at=now,
    )
    events_2 = lifecycle_service.schedule_observation(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        completed_at=now,
    )

    # Deterministic event IDs ensure exact same event_ids returned
    assert [e.event_id for e in events_1] == [e.event_id for e in events_2]


def test_partial_horizon_preserves_provisional_status(lifecycle_service, pre_change_repo, tenant_id):
    """6 & 10. Partial-horizon results remain identifiable as provisional."""
    assessment = _create_test_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    now = datetime.now(timezone.utc)
    tel = ObservedWorkloadTelemetry(
        workload_name=assessment.workload_name,
        namespace="default",
        environment="production",
        container_image_digest=VALID_SHA256,
        is_healthy=True,
        is_stale=False,
        is_unknown=False,
        telemetry_observed_at=now,
    )

    result = lifecycle_service.process_horizon(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        target_telemetry=tel,
        dependencies_telemetry=[],
    )

    assert result.is_provisional is True
    assert "PROVISIONAL" in result.calibration.accuracy_score.deviation_summary


def test_inconclusive_results_preserve_uncertainty(lifecycle_service, pre_change_repo, tenant_id):
    """7 & 9. Inconclusive assessment preserves uncertainty when telemetry is missing/unknown."""
    assessment = _create_test_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    now = datetime.now(timezone.utc)
    # Telemetry is unknown / missing
    tel = ObservedWorkloadTelemetry(
        workload_name=assessment.workload_name,
        namespace="default",
        environment="production",
        is_healthy=False,
        is_stale=False,
        is_unknown=True,
        telemetry_observed_at=now,
    )

    # Process all three horizons with unknown telemetry
    for h in [ObservationWindowHorizon.IMMEDIATE_5M, ObservationWindowHorizon.PROPAGATION_15M, ObservationWindowHorizon.EQUILIBRIUM_60M]:
        result = lifecycle_service.process_horizon(
            tenant_id=tenant_id,
            assessment_id=assessment.assessment_id,
            horizon=h,
            target_telemetry=tel,
            dependencies_telemetry=[],
        )

    # With complete multi-horizon evaluation of unknown telemetry, tier must be INCONCLUSIVE
    assert result.calibration.accuracy_score.accuracy_tier == PredictionAccuracyTier.INCONCLUSIVE
    assert result.verification.is_telemetry_complete is False


def test_deployment_outcome_and_prediction_accuracy_remain_separate(lifecycle_service, pre_change_repo, tenant_id):
    """8 & 11. Deployment outcome and prediction accuracy remain separate."""
    # Forecast predicted CRITICAL_CONCERN
    assessment = _create_test_assessment(
        tenant_id=tenant_id,
        concern=ForecastConcernLevel.CRITICAL_CONCERN,
        blast_radius=BlastRadiusClassification.CLUSTER,
    )
    pre_change_repo.save_assessment(assessment)

    now = datetime.now(timezone.utc)
    # Deployment failed and was rolled back
    tel = ObservedWorkloadTelemetry(
        workload_name=assessment.workload_name,
        namespace="default",
        environment="production",
        container_image_digest=VALID_SHA256,
        is_healthy=False,
        is_stale=False,
        is_unknown=False,
        telemetry_observed_at=now,
    )

    result = lifecycle_service.process_horizon(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        deployment_execution_succeeded=False,
        rollback_occurred=True,
        target_telemetry=tel,
        dependencies_telemetry=[],
    )

    # Verification recorded failure outcome
    assert result.verification.deployment_execution_succeeded is False
    assert result.verification.rollback_occurred is True

    # But prediction accuracy is high because the failure matches the predicted critical concern!
    assert result.calibration.accuracy_score.overall_accuracy_score > 0.70


def test_verified_calibration_integrates_with_m4_memory(lifecycle_service, pre_change_repo, memory_repo, tenant_id):
    """12. Verified calibration results integrate cleanly with M4.2 organizational memory."""
    assessment = _create_test_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    incident_id = f"inc-{uuid4().hex[:8]}"
    learning_record = _create_sample_learning_record(tenant_id, incident_id, memory_repo)

    now = datetime.now(timezone.utc)
    tel = ObservedWorkloadTelemetry(
        workload_name=assessment.workload_name,
        namespace="default",
        environment="production",
        container_image_digest=VALID_SHA256,
        is_healthy=True,
        is_stale=False,
        is_unknown=False,
        telemetry_observed_at=now,
    )

    result = lifecycle_service.process_horizon(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        incident_id=incident_id,
        target_telemetry=tel,
        dependencies_telemetry=[],
    )

    assert result.memory_integrated is True
    assert result.calibration.learning_record_id == learning_record.learning_id

    # Verify updated learning record
    updated_record = memory_repo.get_learning_record_by_incident(tenant_id=tenant_id, incident_id=incident_id)
    assert updated_record is not None
    assert any(assessment.assessment_id in lesson for lesson in updated_record.lessons_learned)
    assert any(assessment.assessment_id in rec for rec in updated_record.prevention_recommendations)


def test_duplicate_processing_does_not_duplicate_memory_records(lifecycle_service, pre_change_repo, memory_repo, tenant_id):
    """13. Duplicate processing does not duplicate memory records or lesson items."""
    assessment = _create_test_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    incident_id = f"inc-{uuid4().hex[:8]}"
    _create_sample_learning_record(tenant_id, incident_id, memory_repo)

    now = datetime.now(timezone.utc)
    tel = ObservedWorkloadTelemetry(
        workload_name=assessment.workload_name,
        namespace="default",
        environment="production",
        container_image_digest=VALID_SHA256,
        is_healthy=True,
        is_stale=False,
        is_unknown=False,
        telemetry_observed_at=now,
    )

    # Process 5m horizon twice
    lifecycle_service.process_horizon(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        incident_id=incident_id,
        target_telemetry=tel,
        dependencies_telemetry=[],
    )
    lifecycle_service.process_horizon(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        incident_id=incident_id,
        target_telemetry=tel,
        dependencies_telemetry=[],
    )

    updated_record = memory_repo.get_learning_record_by_incident(tenant_id=tenant_id, incident_id=incident_id)
    # Count occurrences of the assessment advisory in lessons_learned
    advisory_count = sum(1 for l in updated_record.lessons_learned if assessment.assessment_id in l)
    assert advisory_count == 1  # Exactly 1 entry; updated in-place without duplicate appending!


def test_tenant_isolation_preserved(lifecycle_service, pre_change_repo):
    """14. Strict tenant isolation: Tenant A cannot schedule or evaluate Tenant B's assessment."""
    tenant_a = f"tenant-a-{uuid4().hex[:6]}"
    tenant_b = f"tenant-b-{uuid4().hex[:6]}"

    assessment_a = _create_test_assessment(tenant_a)
    pre_change_repo.save_assessment(assessment_a)

    # Tenant B attempts to schedule Tenant A's assessment
    with pytest.raises(AssessmentNotFoundError):
        lifecycle_service.schedule_observation(
            tenant_id=tenant_b,
            assessment_id=assessment_a.assessment_id,
        )

    # Tenant B attempts to evaluate Tenant A's assessment
    with pytest.raises(AssessmentNotFoundError):
        lifecycle_service.process_horizon(
            tenant_id=tenant_b,
            assessment_id=assessment_a.assessment_id,
            horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        )


def test_missing_memory_association_handled_safely(lifecycle_service, pre_change_repo, tenant_id):
    """15. Missing memory association is handled safely without crashing."""
    assessment = _create_test_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    now = datetime.now(timezone.utc)
    tel = ObservedWorkloadTelemetry(
        workload_name=assessment.workload_name,
        namespace="default",
        environment="production",
        container_image_digest=VALID_SHA256,
        is_healthy=True,
        is_stale=False,
        is_unknown=False,
        telemetry_observed_at=now,
    )

    # incident_id given, but no PostIncidentLearningRecord exists for it
    result = lifecycle_service.process_horizon(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        incident_id="inc-non-existent",
        target_telemetry=tel,
        dependencies_telemetry=[],
    )

    # Evaluation completes successfully, calibration saved independently
    assert result.calibration is not None
    assert result.memory_integrated is False


def test_no_causal_relationship_fabricated(lifecycle_service, pre_change_repo, memory_repo, tenant_id):
    """16. Lessons learned and advisory disclaimer explicitly prevent causal fabrication."""
    assessment = _create_test_assessment(tenant_id)
    pre_change_repo.save_assessment(assessment)

    incident_id = f"inc-{uuid4().hex[:8]}"
    _create_sample_learning_record(tenant_id, incident_id, memory_repo)

    now = datetime.now(timezone.utc)
    tel = ObservedWorkloadTelemetry(
        workload_name=assessment.workload_name,
        namespace="default",
        environment="production",
        container_image_digest=VALID_SHA256,
        is_healthy=True,
        is_stale=False,
        is_unknown=False,
        telemetry_observed_at=now,
    )

    result = lifecycle_service.process_horizon(
        tenant_id=tenant_id,
        assessment_id=assessment.assessment_id,
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        incident_id=incident_id,
        target_telemetry=tel,
        dependencies_telemetry=[],
    )

    # Check advisory disclaimer
    assert M6_ADVISORY_DISCLAIMER in result.calibration.advisory_disclaimer
    updated_record = memory_repo.get_learning_record_by_incident(tenant_id=tenant_id, incident_id=incident_id)
    lesson = next(l for l in updated_record.lessons_learned if assessment.assessment_id in l)
    assert "ADVISORY ONLY" in lesson
    assert "does not prove causality" in lesson
