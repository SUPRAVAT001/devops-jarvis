"""
M6 Phase 3 — Governed Lifecycle Integration & Organizational Memory Service.

Integrates post-change prediction-accuracy evaluation into the existing governed
lifecycle and organizational memory without introducing parallel execution paths,
redundant background daemons, or unverified causal assertions.

LOGICAL FLOW:
  Existing Governed Deployment Lifecycle (Execution / Recovery)
  -> Existing Post-Change Observation Scheduling (Crash-durable via ControlLoop queue)
  -> PostChangeTelemetryCollector (5m, 15m, 60m horizons)
  -> PredictionAccuracyEvaluator (Component & Multi-Horizon Calibration)
  -> CalibrationRecord (Quantitative accuracy & directional drift)
  -> Existing M4.2 Organizational Memory (PostIncidentLearningRecord & Timeline)

GOVERNANCE INVARIANTS:
1. ADVISORY ONLY: Prediction accuracy metrics and calibration recommendations
   never lower authoritative RiskLevel, bypass approvals, trigger rollbacks, or execute mutations.
2. NO PARALLEL Schedulers: Uses the existing PostgreSQL-backed OperationalWorkQueue
   with next_retry_at timestamps for crash-durable, non-blocking delayed execution.
3. EPISTEMIC FIDELITY: UNKNOWN != SAFE, STALE != FRESH. Inconclusive or partial
   evaluations are explicitly tagged as provisional and never fabricated.
4. STRICT TENANT ISOLATION: Cross-tenant data inspection or evaluation is impossible.
5. NO FABRICATED CAUSALITY: Post-change discrepancies are correlated observations,
   never asserted as proven causal root causes without independent evidence.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import logging
from typing import Any, Sequence
import uuid

from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.domain.learning import (
    M6_ADVISORY_DISCLAIMER,
    CalibrationRecord,
    ObservationWindowHorizon,
    PostChangeVerification,
    PredictionAccuracyTier,
)
from jarvis.domain.memory import (
    IncidentTimelineEventType,
    PostIncidentLearningRecord,
)
from jarvis.domain.pre_change import PreChangeAssessment
from jarvis.learning.collector import (
    AssessmentNotFoundError as CollectorAssessmentNotFoundError,
    PostChangeTelemetryCollector,
    TenantMismatchError as CollectorTenantMismatchError,
)
from jarvis.learning.evaluator import (
    PredictionAccuracyEvaluator,
    TenantMismatchError as EvaluatorTenantMismatchError,
)
from jarvis.learning.repository import PostgresPostChangeRepository
from jarvis.memory.learning import (
    PostIncidentLearningService,
    get_post_incident_learning_service,
)
from jarvis.memory.repository import PostgresIncidentMemoryRepository
from jarvis.memory.timeline import (
    IncidentTimelineService,
    get_timeline_service,
)
from jarvis.pre_change.repository import PostgresPreChangeRepository

logger = logging.getLogger("jarvis.learning.service")

# Standard delay seconds per observation horizon
HORIZON_DELAYS_SECONDS: dict[ObservationWindowHorizon, int] = {
    ObservationWindowHorizon.IMMEDIATE_5M: 300,
    ObservationWindowHorizon.PROPAGATION_15M: 900,
    ObservationWindowHorizon.EQUILIBRIUM_60M: 3600,
}


class PostChangeLifecycleError(Exception):
    """Base exception for post-change learning lifecycle operations."""


class AssessmentNotFoundError(PostChangeLifecycleError):
    """Raised when the specified PreChangeAssessment cannot be found."""


class TenantMismatchError(PostChangeLifecycleError):
    """Raised when an operation attempts to cross tenant boundaries."""


class IneligibleDeploymentError(PostChangeLifecycleError):
    """Raised when an assessment or deployment is ineligible for post-change evaluation."""


@dataclass(frozen=True)
class LifecycleEvaluationResult:
    """Result of a single horizon evaluation and memory integration."""

    verification: PostChangeVerification
    calibration: CalibrationRecord
    is_provisional: bool
    memory_integrated: bool
    incident_id: str | None


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class PostChangeLearningLifecycleService:
    """
    Coordinates post-change prediction-accuracy evaluation across observation horizons
    and integrates verified findings with M4.2 organizational memory.
    """

    def __init__(
        self,
        *,
        queue: PostgresOperationalWorkQueue | None = None,
        collector: PostChangeTelemetryCollector | None = None,
        evaluator: PredictionAccuracyEvaluator | None = None,
        post_change_repo: PostgresPostChangeRepository | None = None,
        pre_change_repo: PostgresPreChangeRepository | None = None,
        memory_service: PostIncidentLearningService | None = None,
        memory_repo: PostgresIncidentMemoryRepository | None = None,
        timeline_service: IncidentTimelineService | None = None,
    ) -> None:
        self._queue = queue or PostgresOperationalWorkQueue()
        self._collector = collector or PostChangeTelemetryCollector(
            post_change_repo=post_change_repo,
            pre_change_repo=pre_change_repo,
        )
        self._evaluator = evaluator or PredictionAccuracyEvaluator(
            post_change_repo=post_change_repo,
            pre_change_repo=pre_change_repo,
        )
        self._post_change_repo = post_change_repo or PostgresPostChangeRepository()
        self._pre_change_repo = pre_change_repo or PostgresPreChangeRepository()
        self._memory_service = memory_service or get_post_incident_learning_service()
        self._memory_repo = memory_repo or PostgresIncidentMemoryRepository()
        self._timeline_service = timeline_service or get_timeline_service()

    # -----------------------------------------------------------------------
    # 1. Observation Scheduling (Durable, Non-Blocking)
    # -----------------------------------------------------------------------

    def schedule_observation(
        self,
        *,
        tenant_id: str,
        assessment_id: str,
        completed_at: datetime | None = None,
        deployment_execution_succeeded: bool = True,
        rollback_occurred: bool = False,
        incident_id: str | None = None,
        task_id: str | None = None,
        action_id: str | None = None,
        horizons: Sequence[ObservationWindowHorizon] | None = None,
    ) -> list[ControlLoopEvent]:
        """
        Durably enqueues observation events for each specified horizon.

        Idempotency:
        Uses deterministic event UUIDs derived from (tenant_id, assessment_id, horizon).
        Repeated calls for the same assessment will safely hit unique constraints
        without generating duplicate queue entries or redundant executions.
        """
        if not tenant_id or not tenant_id.strip():
            raise ValueError("tenant_id must not be empty")
        if not assessment_id or not assessment_id.strip():
            raise ValueError("assessment_id must not be empty")

        assessment = self._pre_change_repo.get_assessment(tenant_id, assessment_id)
        if not assessment:
            raise AssessmentNotFoundError(
                f"PreChangeAssessment {assessment_id} not found for tenant {tenant_id}"
            )
        if assessment.tenant_id != tenant_id:
            raise TenantMismatchError(
                f"Assessment belongs to tenant {assessment.tenant_id}, not {tenant_id}"
            )

        now = _ensure_utc(completed_at) or datetime.now(timezone.utc)
        target_horizons = list(
            horizons
            or [
                ObservationWindowHorizon.IMMEDIATE_5M,
                ObservationWindowHorizon.PROPAGATION_15M,
                ObservationWindowHorizon.EQUILIBRIUM_60M,
            ]
        )

        enqueued_events: list[ControlLoopEvent] = []

        for h in target_horizons:
            delay_sec = HORIZON_DELAYS_SECONDS.get(h, 300)
            target_time = now + timedelta(seconds=delay_sec)

            # Deterministic UUID ensures queue idempotency across duplicate completion events
            deterministic_event_id = str(
                uuid.uuid5(
                    uuid.NAMESPACE_URL,
                    f"urn:devops-jarvis:m6-post-change:{tenant_id}:{assessment_id}:{h.value}",
                )
            )

            payload = {
                "assessment_id": assessment_id,
                "horizon": h.value,
                "deployment_execution_succeeded": deployment_execution_succeeded,
                "rollback_occurred": rollback_occurred,
                "incident_id": incident_id,
                "task_id": task_id or assessment.task_id,
                "action_id": action_id or assessment.action_id,
                "workload_name": assessment.workload_name,
                "scheduled_at": now.isoformat(),
                "target_time": target_time.isoformat(),
            }

            event = ControlLoopEvent(
                event_id=deterministic_event_id,
                tenant_id=tenant_id,
                event_type=ControlLoopEventType.POST_CHANGE_OBSERVATION_SCHEDULED,
                aggregate_id=assessment_id,
                priority=EventPriority.LOW,
                payload=payload,
                next_retry_at=target_time,
            )

            saved_event = self._queue.enqueue(event)
            enqueued_events.append(saved_event)
            logger.info(
                "Scheduled post-change observation horizon=%s for assessment=%s at %s (event=%s)",
                h.value,
                assessment_id,
                target_time.isoformat(),
                saved_event.event_id,
            )

        return enqueued_events

    # -----------------------------------------------------------------------
    # 2. Horizon Processing & Evaluation
    # -----------------------------------------------------------------------

    def process_horizon(
        self,
        *,
        tenant_id: str,
        assessment_id: str,
        horizon: str | ObservationWindowHorizon,
        deployment_execution_succeeded: bool = True,
        rollback_occurred: bool = False,
        incident_id: str | None = None,
        task_id: str | None = None,
        action_id: str | None = None,
        target_telemetry: Any = None,
        dependencies_telemetry: Sequence[Any] | None = None,
    ) -> LifecycleEvaluationResult:
        """
        Executes telemetry collection for a single horizon, recalculates
        prediction accuracy calibration across all completed horizons, and
        integrates with organizational memory if an incident is linked.
        """
        if not tenant_id or not tenant_id.strip():
            raise ValueError("tenant_id must not be empty")
        if not assessment_id or not assessment_id.strip():
            raise ValueError("assessment_id must not be empty")

        assessment = self._pre_change_repo.get_assessment(tenant_id, assessment_id)
        if not assessment:
            raise AssessmentNotFoundError(
                f"PreChangeAssessment {assessment_id} not found for tenant {tenant_id}"
            )
        if assessment.tenant_id != tenant_id:
            raise TenantMismatchError(
                f"Assessment belongs to tenant {assessment.tenant_id}, not {tenant_id}"
            )

        horizon_enum = (
            horizon
            if isinstance(horizon, ObservationWindowHorizon)
            else ObservationWindowHorizon(str(horizon))
        )

        # 1. Collect telemetry & save verification record (idempotent upsert in repo)
        try:
            verification = self._collector.collect_verification(
                tenant_id=tenant_id,
                assessment_id=assessment_id,
                horizon=horizon_enum,
                deployment_execution_succeeded=deployment_execution_succeeded,
                rollback_occurred=rollback_occurred,
                target_telemetry=target_telemetry,
                dependencies_telemetry=list(dependencies_telemetry) if dependencies_telemetry is not None else None,
                persist=True,
            )
        except CollectorAssessmentNotFoundError as exc:
            raise AssessmentNotFoundError(str(exc)) from exc
        except CollectorTenantMismatchError as exc:
            raise TenantMismatchError(str(exc)) from exc

        # 2. Synthesize multi-horizon calibration record (idempotent upsert in repo)
        try:
            calibration = self._evaluator.evaluate_assessment(
                tenant_id=tenant_id,
                assessment_id=assessment_id,
                persist=True,
            )
        except EvaluatorTenantMismatchError as exc:
            raise TenantMismatchError(str(exc)) from exc

        # Check provisional status: partial observations remain provisional
        is_provisional = (
            "PROVISIONAL" in calibration.accuracy_score.deviation_summary
        )

        # 3. Integrate with M4.2 organizational memory if incident linked
        memory_integrated = False
        if incident_id:
            calibration = self.integrate_organizational_memory(
                tenant_id=tenant_id,
                calibration=calibration,
                incident_id=incident_id,
            )
            memory_integrated = calibration.learning_record_id is not None
        else:
            # Routine change without an incident: do not manufacture a fake incident or postmortem
            logger.debug(
                "No incident_id associated with assessment %s; skipping incident memory integration.",
                assessment_id,
            )

        return LifecycleEvaluationResult(
            verification=verification,
            calibration=calibration,
            is_provisional=is_provisional,
            memory_integrated=memory_integrated,
            incident_id=incident_id,
        )

    # -----------------------------------------------------------------------
    # 3. M4.2 Organizational Memory Integration
    # -----------------------------------------------------------------------

    def integrate_organizational_memory(
        self,
        *,
        tenant_id: str,
        calibration: CalibrationRecord,
        incident_id: str,
    ) -> CalibrationRecord:
        """
        Integrates verified M6 calibration findings into an existing M4.2
        PostIncidentLearningRecord and IncidentTimeline.

        Preserves epistemic boundaries:
        - Advisory only.
        - Inconclusive results remain inconclusive.
        - Provisional partial evaluations remain marked provisional.
        - Distinguishes observed facts from correlation and inferences.
        - Never fabricates causal assertions or overwrites existing postmortem history.
        - Idempotent: repeated evaluations update in place without duplicate entries.
        """
        if not tenant_id or not tenant_id.strip():
            raise ValueError("tenant_id must not be empty")
        if not incident_id or not incident_id.strip():
            raise ValueError("incident_id must not be empty")
        if calibration.tenant_id != tenant_id:
            raise TenantMismatchError(
                f"Calibration tenant {calibration.tenant_id} does not match {tenant_id}"
            )

        learning_record = self._memory_service.get_learning_record(
            tenant_id=tenant_id,
            incident_id=incident_id,
        )

        if not learning_record:
            logger.warning(
                "PostIncidentLearningRecord not found for tenant=%s incident=%s. "
                "Calibration %s recorded independently.",
                tenant_id,
                incident_id,
                calibration.calibration_id,
            )
            return calibration

        # 1. Associate calibration with organizational memory record
        if calibration.learning_record_id != learning_record.learning_id:
            calibration = calibration.model_copy(
                update={"learning_record_id": learning_record.learning_id}
            )
            calibration = self._post_change_repo.save_accuracy_record(calibration)

        # 2. Formulate structured advisory lesson
        is_provisional = (
            "PROVISIONAL" in calibration.accuracy_score.deviation_summary
        )
        prov_tag = "PROVISIONAL" if is_provisional else "FINAL"
        marker = f"[M6_{prov_tag}_CALIBRATION_ADVISORY:{calibration.assessment_id}]"

        lesson_text = (
            f"{marker} Workload '{calibration.workload_name}' "
            f"Prediction Accuracy={calibration.accuracy_score.overall_accuracy_score:.2f}, "
            f"Tier={calibration.accuracy_score.accuracy_tier.value}, "
            f"Drift={calibration.accuracy_score.calibration_drift:+.2f}. "
            f"{calibration.advisory_recommendation} (ADVISORY ONLY; does not prove causality)."
        )

        # Idempotently update lessons_learned
        existing_lessons = list(learning_record.lessons_learned or [])
        updated_lessons: list[str] = []
        replaced = False
        for item in existing_lessons:
            if marker in item or (
                calibration.assessment_id in item and "[M6_" in item and "_CALIBRATION_ADVISORY" in item
            ):
                updated_lessons.append(lesson_text)
                replaced = True
            else:
                updated_lessons.append(item)
        if not replaced:
            updated_lessons.append(lesson_text)

        # Idempotently update prevention_recommendations
        rec_marker = f"[M6_PREDICTION_ACCURACY:{calibration.assessment_id}]"
        rec_text = (
            f"{rec_marker} Tier={calibration.accuracy_score.accuracy_tier.value}: "
            f"{calibration.advisory_recommendation}"
        )
        existing_recs = list(learning_record.prevention_recommendations or [])
        updated_recs: list[str] = []
        rec_replaced = False
        for item in existing_recs:
            if rec_marker in item or (
                calibration.assessment_id in item and "[M6_PREDICTION_ACCURACY" in item
            ):
                updated_recs.append(rec_text)
                rec_replaced = True
            else:
                updated_recs.append(item)
        if not rec_replaced:
            updated_recs.append(rec_text)

        updated_learning_record = learning_record.model_copy(
            update={
                "lessons_learned": updated_lessons,
                "prevention_recommendations": updated_recs,
                "updated_at": datetime.now(timezone.utc),
            }
        )
        self._memory_repo.save_learning_record(updated_learning_record)

        # 3. Log timeline event
        try:
            self._timeline_service.record_event(
                tenant_id=tenant_id,
                incident_id=incident_id,
                event_type=IncidentTimelineEventType.LEARNING_RECORDED,
                source="m6_lifecycle_service",
                payload={
                    "assessment_id": calibration.assessment_id,
                    "calibration_id": calibration.calibration_id,
                    "learning_record_id": learning_record.learning_id,
                    "overall_accuracy_score": calibration.accuracy_score.overall_accuracy_score,
                    "accuracy_tier": calibration.accuracy_score.accuracy_tier.value,
                    "calibration_drift": calibration.accuracy_score.calibration_drift,
                    "is_provisional": is_provisional,
                    "advisory_recommendation": calibration.advisory_recommendation,
                    "disclaimer": M6_ADVISORY_DISCLAIMER,
                },
            )
        except Exception as exc:
            logger.warning("Failed to record timeline event for calibration: %s", exc)

        logger.info(
            "Integrated M6 calibration %s into organizational memory for incident %s (provisional=%s)",
            calibration.calibration_id,
            incident_id,
            is_provisional,
        )
        return calibration

    # -----------------------------------------------------------------------
    # 4. Observability & Status Inspection
    # -----------------------------------------------------------------------

    def get_horizon_status(
        self,
        *,
        tenant_id: str,
        assessment_id: str,
    ) -> dict[str, Any]:
        """
        Inspects the post-change observation status across all horizons
        for a given assessment.
        """
        if not tenant_id or not tenant_id.strip():
            raise ValueError("tenant_id must not be empty")
        if not assessment_id or not assessment_id.strip():
            raise ValueError("assessment_id must not be empty")

        assessment = self._pre_change_repo.get_assessment(tenant_id, assessment_id)
        if not assessment:
            raise AssessmentNotFoundError(
                f"PreChangeAssessment {assessment_id} not found for tenant {tenant_id}"
            )
        if assessment.tenant_id != tenant_id:
            raise TenantMismatchError(
                f"Assessment belongs to tenant {assessment.tenant_id}, not {tenant_id}"
            )

        verifications = self._post_change_repo.list_verifications_by_assessment(
            tenant_id, assessment_id
        )
        calibration = self._post_change_repo.get_accuracy_record(tenant_id, assessment_id)

        horizons_completed = [v.horizon.value for v in verifications]

        return {
            "tenant_id": tenant_id,
            "assessment_id": assessment_id,
            "workload_name": assessment.workload_name,
            "completed_horizons": sorted(horizons_completed),
            "is_complete": set(horizons_completed) >= {"5m", "15m", "60m"},
            "calibration_available": calibration is not None,
            "accuracy_tier": calibration.accuracy_score.accuracy_tier.value if calibration else None,
            "overall_accuracy_score": calibration.accuracy_score.overall_accuracy_score if calibration else None,
            "calibration_drift": calibration.accuracy_score.calibration_drift if calibration else None,
            "is_provisional": (
                "PROVISIONAL" in calibration.accuracy_score.deviation_summary
                if calibration
                else None
            ),
            "learning_record_id": calibration.learning_record_id if calibration else None,
        }


_global_lifecycle_service: PostChangeLearningLifecycleService | None = None


def get_post_change_learning_lifecycle_service() -> PostChangeLearningLifecycleService:
    global _global_lifecycle_service
    if _global_lifecycle_service is None:
        _global_lifecycle_service = PostChangeLearningLifecycleService()
    return _global_lifecycle_service
