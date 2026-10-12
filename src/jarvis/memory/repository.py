"""
PostgreSQL Persistence Repository for M4 Phase 2 Incident Management & Memory.

Provides atomic, tenant-scoped storage and retrieval for:
- Incident timeline events
- Remediation outcome records
- Post-incident learning records
- Incident operator feedback
- Incident evidence snapshots
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any

from sqlalchemy import desc, select

from jarvis.db.models import (
    IncidentEvidenceSnapshotModel,
    IncidentModel,
    IncidentOperatorFeedbackModel,
    IncidentTimelineEventModel,
    PostIncidentLearningModel,
    RemediationOutcomeModel,
)
from jarvis.db.session import SessionLocal
from jarvis.domain.memory import (
    EvidenceSnapshotItem,
    IncidentEvidenceSnapshot,
    IncidentTimelineEntry,
    IncidentTimelineEventType,
    OperatorFeedback,
    PostIncidentLearningRecord,
    RemediationOutcomeRecord,
)

logger = logging.getLogger(__name__)


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class PostgresIncidentMemoryRepository:
    """PostgreSQL storage and query engine for incident timelines, outcomes, and organizational memory."""

    # -----------------------------------------------------------------------
    # Timeline Events
    # -----------------------------------------------------------------------

    def record_timeline_event(self, entry: IncidentTimelineEntry) -> IncidentTimelineEntry:
        """Persist a single structured timeline event."""
        with SessionLocal() as session:
            model = IncidentTimelineEventModel(
                timeline_id=entry.timeline_id,
                incident_id=entry.incident_id,
                tenant_id=entry.tenant_id,
                event_type=entry.event_type.value,
                source=entry.source,
                timestamp=entry.timestamp,
                correlation_id=entry.correlation_id,
                causation_id=entry.causation_id,
                task_id=entry.task_id,
                proposal_id=entry.proposal_id,
                rca_analysis_id=entry.rca_analysis_id,
                payload=entry.payload,
                created_at=entry.created_at,
            )
            session.add(model)
            session.commit()
            return entry

    save_timeline_event = record_timeline_event

    def list_timeline_events(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        limit: int = 200,
        ascending: bool = True,
    ) -> list[IncidentTimelineEntry]:
        """Retrieve chronological timeline entries for an incident within tenant scope."""
        with SessionLocal() as session:
            stmt = select(IncidentTimelineEventModel).where(
                IncidentTimelineEventModel.tenant_id == tenant_id,
                IncidentTimelineEventModel.incident_id == incident_id,
            )
            if ascending:
                stmt = stmt.order_by(IncidentTimelineEventModel.timestamp.asc(), IncidentTimelineEventModel.created_at.asc())
            else:
                stmt = stmt.order_by(IncidentTimelineEventModel.timestamp.desc(), IncidentTimelineEventModel.created_at.desc())

            stmt = stmt.limit(limit)
            models = session.execute(stmt).scalars().all()

            entries: list[IncidentTimelineEntry] = []
            for m in models:
                try:
                    et = IncidentTimelineEventType(m.event_type)
                except ValueError:
                    et = IncidentTimelineEventType.STATUS_CHANGED

                entries.append(
                    IncidentTimelineEntry(
                        timeline_id=m.timeline_id,
                        incident_id=m.incident_id,
                        tenant_id=m.tenant_id,
                        event_type=et,
                        source=m.source,
                        timestamp=_ensure_utc(m.timestamp) or datetime.now(timezone.utc),
                        correlation_id=m.correlation_id,
                        causation_id=m.causation_id,
                        task_id=m.task_id,
                        proposal_id=m.proposal_id,
                        rca_analysis_id=m.rca_analysis_id,
                        payload=m.payload or {},
                        created_at=_ensure_utc(m.created_at) or datetime.now(timezone.utc),
                    )
                )
            return entries

    get_timeline_events = list_timeline_events

    # -----------------------------------------------------------------------
    # Remediation Outcomes
    # -----------------------------------------------------------------------

    def save_remediation_outcome(self, record: RemediationOutcomeRecord) -> RemediationOutcomeRecord:
        """Persist or update a remediation outcome record."""
        with SessionLocal() as session:
            existing = session.execute(
                select(RemediationOutcomeModel).where(
                    RemediationOutcomeModel.tenant_id == record.tenant_id,
                    RemediationOutcomeModel.outcome_id == record.outcome_id,
                )
            ).scalar_one_or_none()

            if existing:
                existing.action_type = record.action_type
                existing.target_service = record.target_service
                existing.target_workload = record.target_workload
                existing.target_environment = record.target_environment
                existing.target_namespace = record.target_namespace
                existing.target_cluster_id = record.target_cluster_id
                existing.proposed_intent = record.proposed_intent
                existing.risk_level = record.risk_level
                existing.risk_assessment = record.risk_assessment
                existing.policy_status = record.policy_status
                existing.policy_evaluation = record.policy_evaluation
                existing.requires_approval = record.requires_approval
                existing.approval_status = record.approval_status
                existing.simulation_passed = record.simulation_passed
                existing.simulation_result = record.simulation_result
                existing.task_id = record.task_id
                existing.execution_status = record.execution_status
                existing.execution_result = record.execution_result
                existing.verification_status = record.verification_status
                existing.verification_result = record.verification_result
                existing.rollback_occurred = record.rollback_occurred
                existing.rollback_result = record.rollback_result
                existing.final_outcome = record.final_outcome
                existing.recovery_duration_seconds = record.recovery_duration_seconds
                existing.updated_at = datetime.now(timezone.utc)
            else:
                model = RemediationOutcomeModel(
                    outcome_id=record.outcome_id,
                    tenant_id=record.tenant_id,
                    incident_id=record.incident_id,
                    proposal_id=record.proposal_id,
                    rca_analysis_id=record.rca_analysis_id,
                    action_type=record.action_type,
                    target_service=record.target_service,
                    target_workload=record.target_workload,
                    target_environment=record.target_environment,
                    target_namespace=record.target_namespace,
                    target_cluster_id=record.target_cluster_id,
                    proposed_intent=record.proposed_intent,
                    risk_level=record.risk_level,
                    risk_assessment=record.risk_assessment,
                    policy_status=record.policy_status,
                    policy_evaluation=record.policy_evaluation,
                    requires_approval=record.requires_approval,
                    approval_status=record.approval_status,
                    simulation_passed=record.simulation_passed,
                    simulation_result=record.simulation_result,
                    task_id=record.task_id,
                    execution_status=record.execution_status,
                    execution_result=record.execution_result,
                    verification_status=record.verification_status,
                    verification_result=record.verification_result,
                    rollback_occurred=record.rollback_occurred,
                    rollback_result=record.rollback_result,
                    final_outcome=record.final_outcome,
                    recovery_duration_seconds=record.recovery_duration_seconds,
                    created_at=record.created_at,
                    updated_at=record.updated_at,
                )
                session.add(model)

            session.commit()
            return record

    def get_outcome_by_proposal_id(
        self,
        *,
        tenant_id: str,
        proposal_id: str,
    ) -> RemediationOutcomeRecord | None:
        """Find outcome record by proposal ID."""
        with SessionLocal() as session:
            model = session.execute(
                select(RemediationOutcomeModel).where(
                    RemediationOutcomeModel.tenant_id == tenant_id,
                    RemediationOutcomeModel.proposal_id == proposal_id,
                )
            ).scalar_one_or_none()

            if not model:
                return None
            return self._outcome_to_domain(model)

    def list_outcomes_for_incident(
        self,
        *,
        tenant_id: str,
        incident_id: str,
    ) -> list[RemediationOutcomeRecord]:
        """List all remediation outcome records for an incident."""
        with SessionLocal() as session:
            models = (
                session.execute(
                    select(RemediationOutcomeModel)
                    .where(
                        RemediationOutcomeModel.tenant_id == tenant_id,
                        RemediationOutcomeModel.incident_id == incident_id,
                    )
                    .order_by(RemediationOutcomeModel.created_at.asc())
                )
                .scalars()
                .all()
            )
            return [self._outcome_to_domain(m) for m in models]

    def _outcome_to_domain(self, m: RemediationOutcomeModel) -> RemediationOutcomeRecord:
        return RemediationOutcomeRecord(
            outcome_id=m.outcome_id,
            tenant_id=m.tenant_id,
            incident_id=m.incident_id,
            proposal_id=m.proposal_id,
            rca_analysis_id=m.rca_analysis_id,
            action_type=m.action_type,
            target_service=m.target_service,
            target_workload=m.target_workload,
            target_environment=m.target_environment,
            target_namespace=m.target_namespace,
            target_cluster_id=m.target_cluster_id,
            proposed_intent=m.proposed_intent,
            risk_level=m.risk_level,
            risk_assessment=m.risk_assessment,
            policy_status=m.policy_status,
            policy_evaluation=m.policy_evaluation,
            requires_approval=m.requires_approval,
            approval_status=m.approval_status,
            simulation_passed=m.simulation_passed,
            simulation_result=m.simulation_result,
            task_id=m.task_id,
            execution_status=m.execution_status,
            execution_result=m.execution_result,
            verification_status=m.verification_status,
            verification_result=m.verification_result,
            rollback_occurred=m.rollback_occurred,
            rollback_result=m.rollback_result,
            final_outcome=m.final_outcome,
            recovery_duration_seconds=m.recovery_duration_seconds,
            created_at=_ensure_utc(m.created_at) or datetime.now(timezone.utc),
            updated_at=_ensure_utc(m.updated_at) or datetime.now(timezone.utc),
        )

    # -----------------------------------------------------------------------
    # Post-Incident Learning Records
    # -----------------------------------------------------------------------

    def save_learning_record(self, record: PostIncidentLearningRecord) -> PostIncidentLearningRecord:
        """Persist or update a post-incident learning record."""
        with SessionLocal() as session:
            existing = session.execute(
                select(PostIncidentLearningModel).where(
                    PostIncidentLearningModel.tenant_id == record.tenant_id,
                    PostIncidentLearningModel.incident_id == record.incident_id,
                )
            ).scalar_one_or_none()

            if existing:
                existing.incident_signature = record.incident_signature
                existing.signature_summary = record.signature_summary
                existing.environment = record.environment
                existing.cluster_id = record.cluster_id
                existing.namespace = record.namespace
                existing.service = record.service
                existing.workload = record.workload
                existing.fault_category = record.fault_category
                existing.symptoms = record.symptoms
                existing.evidence_summary = record.evidence_summary
                existing.root_cause_summary = record.root_cause_summary
                existing.contributing_factors = record.contributing_factors
                existing.successful_remediations = record.successful_remediations
                existing.unsuccessful_remediations = record.unsuccessful_remediations
                existing.final_remediation_outcome = record.final_remediation_outcome
                existing.verification_result = record.verification_result
                existing.rollback_required = record.rollback_required
                existing.recovery_duration_seconds = record.recovery_duration_seconds
                existing.operator_interventions = record.operator_interventions
                existing.lessons_learned = record.lessons_learned
                existing.prevention_recommendations = record.prevention_recommendations
                existing.is_recurrence = record.is_recurrence
                existing.recurrence_count = record.recurrence_count
                existing.updated_at = datetime.now(timezone.utc)
            else:
                model = PostIncidentLearningModel(
                    learning_id=record.learning_id,
                    tenant_id=record.tenant_id,
                    incident_id=record.incident_id,
                    incident_signature=record.incident_signature,
                    signature_summary=record.signature_summary,
                    environment=record.environment,
                    cluster_id=record.cluster_id,
                    namespace=record.namespace,
                    service=record.service,
                    workload=record.workload,
                    fault_category=record.fault_category,
                    symptoms=record.symptoms,
                    evidence_summary=record.evidence_summary,
                    root_cause_summary=record.root_cause_summary,
                    contributing_factors=record.contributing_factors,
                    successful_remediations=record.successful_remediations,
                    unsuccessful_remediations=record.unsuccessful_remediations,
                    final_remediation_outcome=record.final_remediation_outcome,
                    verification_result=record.verification_result,
                    rollback_required=record.rollback_required,
                    recovery_duration_seconds=record.recovery_duration_seconds,
                    operator_interventions=record.operator_interventions,
                    lessons_learned=record.lessons_learned,
                    prevention_recommendations=record.prevention_recommendations,
                    is_recurrence=record.is_recurrence,
                    recurrence_count=record.recurrence_count,
                    created_at=record.created_at,
                    updated_at=record.updated_at,
                )
                session.add(model)

            session.commit()
            return record

    def get_learning_record_by_incident(
        self,
        *,
        tenant_id: str,
        incident_id: str,
    ) -> PostIncidentLearningRecord | None:
        """Retrieve learning record by incident ID."""
        with SessionLocal() as session:
            model = session.execute(
                select(PostIncidentLearningModel).where(
                    PostIncidentLearningModel.tenant_id == tenant_id,
                    PostIncidentLearningModel.incident_id == incident_id,
                )
            ).scalar_one_or_none()

            if not model:
                return None
            return self._learning_to_domain(model)

    def find_learning_by_signature(
        self,
        *,
        tenant_id: str,
        signature: str,
    ) -> list[PostIncidentLearningRecord]:
        """Find historical learning records matching an exact incident signature."""
        with SessionLocal() as session:
            models = (
                session.execute(
                    select(PostIncidentLearningModel)
                    .where(
                        PostIncidentLearningModel.tenant_id == tenant_id,
                        PostIncidentLearningModel.incident_signature == signature,
                    )
                    .order_by(desc(PostIncidentLearningModel.created_at))
                )
                .scalars()
                .all()
            )
            return [self._learning_to_domain(m) for m in models]

    def find_similar_learning_candidates(
        self,
        *,
        tenant_id: str,
        environment: str,
        service: str | None = None,
        workload: str | None = None,
        fault_category: str | None = None,
        exclude_incident_id: str | None = None,
        limit: int = 50,
    ) -> list[PostIncidentLearningRecord]:
        """
        Structured candidate retrieval: fetches historical learning records matching
        at least one primary structural attribute (service, workload, fault category, or environment).
        """
        with SessionLocal() as session:
            stmt = select(PostIncidentLearningModel).where(
                PostIncidentLearningModel.tenant_id == tenant_id,
            )
            if exclude_incident_id:
                stmt = stmt.where(PostIncidentLearningModel.incident_id != exclude_incident_id)

            # Match at least one primary attribute
            conditions = []
            if service:
                conditions.append(PostIncidentLearningModel.service == service)
            if workload:
                conditions.append(PostIncidentLearningModel.workload == workload)
            if fault_category:
                conditions.append(PostIncidentLearningModel.fault_category == fault_category)
            if environment:
                conditions.append(PostIncidentLearningModel.environment == environment)

            from sqlalchemy import or_
            if conditions:
                stmt = stmt.where(or_(*conditions))

            stmt = stmt.order_by(desc(PostIncidentLearningModel.created_at)).limit(limit)
            models = session.execute(stmt).scalars().all()
            return [self._learning_to_domain(m) for m in models]

    def _learning_to_domain(self, m: PostIncidentLearningModel) -> PostIncidentLearningRecord:
        return PostIncidentLearningRecord(
            learning_id=m.learning_id,
            tenant_id=m.tenant_id,
            incident_id=m.incident_id,
            incident_signature=m.incident_signature,
            signature_summary=m.signature_summary,
            environment=m.environment,
            cluster_id=m.cluster_id,
            namespace=m.namespace,
            service=m.service,
            workload=m.workload,
            fault_category=m.fault_category,
            symptoms=m.symptoms or [],
            evidence_summary=m.evidence_summary or [],
            root_cause_summary=m.root_cause_summary,
            contributing_factors=m.contributing_factors or [],
            successful_remediations=m.successful_remediations or [],
            unsuccessful_remediations=m.unsuccessful_remediations or [],
            final_remediation_outcome=m.final_remediation_outcome,
            verification_result=m.verification_result,
            rollback_required=m.rollback_required,
            recovery_duration_seconds=m.recovery_duration_seconds,
            operator_interventions=m.operator_interventions or [],
            lessons_learned=m.lessons_learned or [],
            prevention_recommendations=m.prevention_recommendations or [],
            is_recurrence=m.is_recurrence,
            recurrence_count=m.recurrence_count,
            created_at=_ensure_utc(m.created_at) or datetime.now(timezone.utc),
            updated_at=_ensure_utc(m.updated_at) or datetime.now(timezone.utc),
        )

    # -----------------------------------------------------------------------
    # Operator Feedback
    # -----------------------------------------------------------------------

    def save_operator_feedback(self, feedback: OperatorFeedback) -> OperatorFeedback:
        """Persist structured human operator feedback."""
        with SessionLocal() as session:
            model = IncidentOperatorFeedbackModel(
                feedback_id=feedback.feedback_id,
                tenant_id=feedback.tenant_id,
                incident_id=feedback.incident_id,
                user_id=feedback.user_id,
                feedback_type=feedback.feedback_type,
                root_cause_accurate=feedback.root_cause_accurate,
                remediation_effective=feedback.remediation_effective,
                corrected_root_cause=feedback.corrected_root_cause,
                corrected_fault_category=feedback.corrected_fault_category,
                lesson=feedback.lesson,
                comments=feedback.comments,
                metadata_json=feedback.metadata_json,
                created_at=feedback.created_at,
            )
            session.add(model)
            session.commit()
            return feedback

    def list_feedback_for_incident(
        self,
        *,
        tenant_id: str,
        incident_id: str,
    ) -> list[OperatorFeedback]:
        """List all operator feedback entries for an incident."""
        with SessionLocal() as session:
            models = (
                session.execute(
                    select(IncidentOperatorFeedbackModel)
                    .where(
                        IncidentOperatorFeedbackModel.tenant_id == tenant_id,
                        IncidentOperatorFeedbackModel.incident_id == incident_id,
                    )
                    .order_by(IncidentOperatorFeedbackModel.created_at.asc())
                )
                .scalars()
                .all()
            )
            return [
                OperatorFeedback(
                    feedback_id=m.feedback_id,
                    tenant_id=m.tenant_id,
                    incident_id=m.incident_id,
                    user_id=m.user_id,
                    feedback_type=m.feedback_type,
                    root_cause_accurate=m.root_cause_accurate,
                    remediation_effective=m.remediation_effective,
                    corrected_root_cause=m.corrected_root_cause,
                    corrected_fault_category=m.corrected_fault_category,
                    lesson=m.lesson,
                    comments=m.comments,
                    metadata_json=m.metadata_json or {},
                    created_at=_ensure_utc(m.created_at) or datetime.now(timezone.utc),
                )
                for m in models
            ]

    # -----------------------------------------------------------------------
    # Evidence Snapshots
    # -----------------------------------------------------------------------

    def save_evidence_snapshot(self, snapshot: IncidentEvidenceSnapshot) -> IncidentEvidenceSnapshot:
        """Persist an incident evidence snapshot."""
        with SessionLocal() as session:
            existing = session.execute(
                select(IncidentEvidenceSnapshotModel).where(
                    IncidentEvidenceSnapshotModel.tenant_id == snapshot.tenant_id,
                    IncidentEvidenceSnapshotModel.incident_id == snapshot.incident_id,
                )
            ).scalar_one_or_none()

            items_json = [item.model_dump() for item in snapshot.evidence_items]

            if existing:
                existing.fingerprint = snapshot.fingerprint
                existing.item_count = snapshot.item_count
                existing.evidence_items = items_json
            else:
                model = IncidentEvidenceSnapshotModel(
                    snapshot_id=snapshot.snapshot_id,
                    tenant_id=snapshot.tenant_id,
                    incident_id=snapshot.incident_id,
                    fingerprint=snapshot.fingerprint,
                    item_count=snapshot.item_count,
                    evidence_items=items_json,
                    created_at=snapshot.created_at,
                )
                session.add(model)

            session.commit()
            return snapshot

    def get_evidence_snapshot(
        self,
        *,
        tenant_id: str,
        incident_id: str,
    ) -> IncidentEvidenceSnapshot | None:
        """Retrieve evidence snapshot for an incident."""
        with SessionLocal() as session:
            model = session.execute(
                select(IncidentEvidenceSnapshotModel).where(
                    IncidentEvidenceSnapshotModel.tenant_id == tenant_id,
                    IncidentEvidenceSnapshotModel.incident_id == incident_id,
                )
            ).scalar_one_or_none()

            if not model:
                return None

            items = [EvidenceSnapshotItem(**item) for item in (model.evidence_items or [])]
            return IncidentEvidenceSnapshot(
                snapshot_id=model.snapshot_id,
                incident_id=model.incident_id,
                tenant_id=model.tenant_id,
                fingerprint=model.fingerprint,
                item_count=model.item_count,
                evidence_items=items,
                created_at=_ensure_utc(model.created_at) or datetime.now(timezone.utc),
            )
