"""
Post-Incident Learning and Organizational Memory Service for DevOps Jarvis (M4 Phase 2).

Transforms operational incident resolutions into structured organizational memory:
- Synthesizes PostIncidentLearningRecords upon incident resolution
- Computes deterministic incident signatures and detects recurrence
- Implements structured, explainable similarity matching across historical incidents
- Supplies strictly ADVISORY historical context to RCA without authorizing actions
- Records auditable human operator feedback
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any
from uuid import uuid4

from jarvis.domain.incident import Incident
from jarvis.domain.memory import (
    HistoricalIncidentAdvisory,
    IncidentTimelineEventType,
    OperatorFeedback,
    PostIncidentLearningRecord,
    SimilarIncidentMatch,
    SimilarityReason,
    compute_incident_signature,
)
from jarvis.domain.rca import RCAAnalysis
from jarvis.memory.repository import PostgresIncidentMemoryRepository
from jarvis.memory.timeline import get_timeline_service

logger = logging.getLogger(__name__)


class PostIncidentLearningService:
    """
    Manages organizational memory, incident learning records, and historical similarity.
    """

    def __init__(
        self,
        repo: PostgresIncidentMemoryRepository | None = None,
        memory_repo: PostgresIncidentMemoryRepository | None = None,
    ) -> None:
        self._repo = repo or memory_repo or PostgresIncidentMemoryRepository()
        self._timeline = get_timeline_service()

    # -----------------------------------------------------------------------
    # Learning Record Finalization
    # -----------------------------------------------------------------------

    def finalize_learning_record(
        self,
        *,
        incident: Incident,
        rca_analysis: RCAAnalysis | None = None,
        recovery_duration_seconds: float | None = None,
        lessons_learned: list[str] | None = None,
        prevention_recommendations: list[str] | None = None,
        root_cause_summary: str | None = None,
        fault_category: str | None = None,
    ) -> PostIncidentLearningRecord:
        """
        Synthesizes and stores an authoritative post-incident learning record upon incident resolution.
        """
        tenant_id = incident.tenant_id
        incident_id = incident.incident_id

        # 1. Gather symptoms from evidence messages
        symptoms: list[str] = []
        for ev in (incident.evidence or []):
            msg = (ev.message or "").strip()
            if msg and len(msg) > 5 and msg not in symptoms:
                symptoms.append(msg[:120])
            if len(symptoms) >= 10:
                break

        # 2. Extract fault category and root cause if not explicitly provided
        contributing_factors: list[str] = []

        if rca_analysis:
            if not fault_category:
                fault_category = (
                    rca_analysis.primary_category.value
                    if hasattr(rca_analysis.primary_category, "value")
                    else str(rca_analysis.primary_category)
                )
            if not root_cause_summary:
                root_cause_summary = rca_analysis.summary
                if rca_analysis.root_cause_proposal:
                    root_cause_summary = rca_analysis.root_cause_proposal.explanation
            for h in (rca_analysis.hypotheses or []):
                if h.explanation and h.explanation != root_cause_summary:
                    contributing_factors.append(h.explanation[:150])

        # Fallback to incident summary if RCA was not completed
        if not root_cause_summary:
            root_cause_summary = incident.summary or "Inconclusive or unanalyzed incident"

        # 3. Compute deterministic signature
        sig_hash, sig_summary = compute_incident_signature(
            tenant_id=tenant_id,
            environment=incident.environment,
            service=incident.service,
            workload=incident.workload,
            namespace=incident.namespace,
            fault_category=fault_category,
            symptoms=symptoms,
            topology=incident.affected_resources,
        )

        # 4. Check for recurrence
        past_matching = self._repo.find_learning_by_signature(tenant_id=tenant_id, signature=sig_hash)
        is_recurrence = len(past_matching) > 0
        recurrence_count = len(past_matching)

        # 5. Partition remediation outcomes
        outcomes = self._repo.list_outcomes_for_incident(tenant_id=tenant_id, incident_id=incident_id)
        successful_remediations: list[dict[str, Any]] = []
        unsuccessful_remediations: list[dict[str, Any]] = []
        final_remediation_outcome = None
        verification_result = None
        rollback_required = False

        for out in outcomes:
            summary_item = {
                "proposal_id": out.proposal_id,
                "action_type": out.action_type,
                "target_service": out.target_service,
                "outcome": out.final_outcome,
                "recovery_duration_seconds": out.recovery_duration_seconds,
            }
            if out.final_outcome in ("SUCCEEDED", "EXECUTED"):
                successful_remediations.append(summary_item)
            else:
                unsuccessful_remediations.append(summary_item)

            if out.rollback_occurred:
                rollback_required = True
            final_remediation_outcome = out.final_outcome
            verification_result = out.verification_status

        # Evidence summary
        evidence_summary = [f"[{e.source}] {e.message[:100]}" for e in (incident.evidence or [])[:5]]

        now = datetime.now(timezone.utc)
        record = PostIncidentLearningRecord(
            learning_id=str(uuid4()),
            tenant_id=tenant_id,
            incident_id=incident_id,
            incident_signature=sig_hash,
            signature_summary=sig_summary,
            environment=incident.environment,
            cluster_id=incident.cluster_id,
            namespace=incident.namespace,
            service=incident.service,
            workload=incident.workload,
            fault_category=fault_category,
            symptoms=symptoms,
            evidence_summary=evidence_summary,
            root_cause_summary=root_cause_summary,
            contributing_factors=contributing_factors[:5],
            successful_remediations=successful_remediations,
            unsuccessful_remediations=unsuccessful_remediations,
            final_remediation_outcome=final_remediation_outcome or "RESOLVED",
            verification_result=verification_result or "VERIFIED",
            rollback_required=rollback_required,
            recovery_duration_seconds=recovery_duration_seconds,
            lessons_learned=lessons_learned or [],
            prevention_recommendations=prevention_recommendations or [],
            is_recurrence=is_recurrence,
            recurrence_count=recurrence_count,
            created_at=now,
            updated_at=now,
        )

        saved = self._repo.save_learning_record(record)

        # Log timeline event
        self._timeline.record_event(
            tenant_id=tenant_id,
            incident_id=incident_id,
            event_type=IncidentTimelineEventType.LEARNING_RECORDED,
            source="learning_service",
            payload={
                "learning_id": saved.learning_id,
                "signature": sig_hash,
                "is_recurrence": is_recurrence,
                "recurrence_count": recurrence_count,
                "successful_remediations_count": len(successful_remediations),
            },
        )

        if is_recurrence:
            self._timeline.record_event(
                tenant_id=tenant_id,
                incident_id=incident_id,
                event_type=IncidentTimelineEventType.RECURRENCE_DETECTED,
                source="learning_service",
                payload={
                    "signature": sig_hash,
                    "previous_occurrences": recurrence_count,
                },
            )

        logger.info(
            "LEARNING_RECORD_FINALIZED: incident=%s tenant=%s sig=%s recurrence=%s count=%d",
            incident_id, tenant_id, sig_hash, is_recurrence, recurrence_count,
        )
        return saved

    finalize_incident_learning = finalize_learning_record

    # -----------------------------------------------------------------------
    # Structured Similarity Search & Advisory
    # -----------------------------------------------------------------------

    def find_similar_incidents(
        self,
        *,
        tenant_id: str,
        environment: str,
        service: str | None = None,
        workload: str | None = None,
        fault_category: str | None = None,
        namespace: str | None = None,
        symptoms: list[str] | None = None,
        current_incident_id: str | None = None,
        limit: int = 5,
    ) -> list[SimilarIncidentMatch]:
        """
        Executes deterministic, explainable similarity scoring against historical learning records.
        """
        candidates = self._repo.find_similar_learning_candidates(
            tenant_id=tenant_id,
            environment=environment,
            service=service,
            workload=workload,
            fault_category=fault_category,
            exclude_incident_id=current_incident_id,
            limit=50,
        )

        matches: list[SimilarIncidentMatch] = []
        norm_symptoms = set(s.strip().lower() for s in (symptoms or []) if s)

        for c in candidates:
            score = 0.0
            reasons: list[SimilarityReason] = []

            # 1. Exact Workload match (highest weight)
            if workload and c.workload and workload.strip().lower() == c.workload.strip().lower():
                score += 0.35
                reasons.append(SimilarityReason(dimension="workload", description=f"Identical workload: {workload}", weight=0.35))

            # 2. Logical Service match
            if service and c.service and service.strip().lower() == c.service.strip().lower():
                score += 0.25
                reasons.append(SimilarityReason(dimension="service", description=f"Identical service: {service}", weight=0.25))

            # 3. Fault Category match
            if fault_category and c.fault_category and fault_category.strip().upper() == c.fault_category.strip().upper():
                score += 0.20
                reasons.append(SimilarityReason(dimension="fault_category", description=f"Same fault category: {fault_category}", weight=0.20))

            # 4. Target Environment match
            if environment and c.environment and environment.strip().lower() == c.environment.strip().lower():
                score += 0.10
                reasons.append(SimilarityReason(dimension="environment", description=f"Same environment: {environment}", weight=0.10))

            # 5. Namespace match
            if namespace and c.namespace and namespace.strip().lower() == c.namespace.strip().lower():
                score += 0.10
                reasons.append(SimilarityReason(dimension="namespace", description=f"Same namespace: {namespace}", weight=0.10))

            # 6. Symptom overlap
            if norm_symptoms and c.symptoms:
                c_symptoms = set(s.strip().lower() for s in c.symptoms if s)
                overlap = norm_symptoms.intersection(c_symptoms)
                if overlap:
                    overlap_ratio = len(overlap) / max(len(norm_symptoms), len(c_symptoms))
                    symptom_pts = round(0.15 * overlap_ratio, 2)
                    score += symptom_pts
                    reasons.append(SimilarityReason(dimension="symptoms", description=f"Shared symptom signals ({len(overlap)} matching)", weight=symptom_pts))

            # Bound score to [0.0, 1.0]
            final_score = min(1.0, round(score, 2))

            if final_score >= 0.25:  # Relevance threshold
                successful_act = None
                if c.successful_remediations:
                    successful_act = c.successful_remediations[0].get("action_type")

                is_probable_rec = final_score >= 0.85

                matches.append(
                    SimilarIncidentMatch(
                        incident_id=c.incident_id,
                        tenant_id=c.tenant_id,
                        incident_signature=c.incident_signature,
                        similarity_score=final_score,
                        reasons=reasons,
                        title=c.signature_summary,
                        environment=c.environment,
                        service=c.service,
                        workload=c.workload,
                        fault_category=c.fault_category,
                        root_cause_summary=c.root_cause_summary,
                        successful_action=successful_act,
                        outcome=c.final_remediation_outcome,
                        recovery_duration_seconds=c.recovery_duration_seconds,
                        resolved_at=c.created_at.isoformat(),
                        is_probable_recurrence=is_probable_rec,
                    )
                )

        matches.sort(key=lambda m: m.similarity_score, reverse=True)
        return matches[:limit]

    def get_historical_advisory_context(
        self,
        *,
        tenant_id: str,
        incident: Incident,
        fault_category: str | None = None,
        limit: int = 3,
    ) -> HistoricalIncidentAdvisory:
        """
        Builds a structured, explicitly advisory context package to inform RCA.
        """
        symptoms = [e.message for e in (incident.evidence or []) if e.message]
        matches = self.find_similar_incidents(
            tenant_id=tenant_id,
            environment=incident.environment,
            service=incident.service,
            workload=incident.workload,
            namespace=incident.namespace,
            fault_category=fault_category,
            symptoms=symptoms,
            current_incident_id=incident.incident_id,
            limit=limit,
        )

        common_causes: list[str] = []
        proven_rem: list[str] = []
        disproven_rem: list[str] = []
        is_rec = False

        for m in matches:
            if m.is_probable_recurrence:
                is_rec = True
            if m.root_cause_summary and m.root_cause_summary not in common_causes:
                common_causes.append(m.root_cause_summary)
            if m.successful_action and m.successful_action not in proven_rem:
                proven_rem.append(m.successful_action)

        return HistoricalIncidentAdvisory(
            matches=matches,
            is_probable_recurrence=is_rec,
            recurrence_count=len(matches),
            common_root_causes=common_causes[:3],
            proven_remediations=proven_rem[:3],
            disproven_remediations=disproven_rem[:3],
        )

    # -----------------------------------------------------------------------
    # Operator Feedback
    # -----------------------------------------------------------------------

    def submit_operator_feedback(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        user_id: str,
        feedback_type: str,
        root_cause_accurate: bool | None = None,
        remediation_effective: bool | None = None,
        corrected_root_cause: str | None = None,
        corrected_fault_category: str | None = None,
        lesson: str | None = None,
        comments: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> OperatorFeedback:
        """
        Records structured, auditable human operator feedback on an incident or diagnosis.
        """
        feedback = OperatorFeedback(
            feedback_id=str(uuid4()),
            tenant_id=tenant_id,
            incident_id=incident_id,
            user_id=user_id,
            feedback_type=feedback_type,
            root_cause_accurate=root_cause_accurate,
            remediation_effective=remediation_effective,
            corrected_root_cause=corrected_root_cause,
            corrected_fault_category=corrected_fault_category,
            lesson=lesson,
            comments=comments,
            metadata_json=metadata or {},
            created_at=datetime.now(timezone.utc),
        )

        saved = self._repo.save_operator_feedback(feedback)

        # Log timeline event
        self._timeline.record_event(
            tenant_id=tenant_id,
            incident_id=incident_id,
            event_type=IncidentTimelineEventType.OPERATOR_FEEDBACK_RECORDED,
            source=f"operator:{user_id}",
            payload={
                "feedback_id": saved.feedback_id,
                "feedback_type": feedback_type,
                "root_cause_accurate": root_cause_accurate,
                "remediation_effective": remediation_effective,
                "lesson": lesson,
            },
        )

        # If a lesson was provided, update the learning record if present
        learning = self._repo.get_learning_record_by_incident(tenant_id=tenant_id, incident_id=incident_id)
        if learning and lesson:
            if lesson not in learning.lessons_learned:
                learning.lessons_learned.append(lesson)
                self._repo.save_learning_record(learning)

        logger.info(
            "OPERATOR_FEEDBACK_SUBMITTED: incident=%s tenant=%s user=%s type=%s",
            incident_id, tenant_id, user_id, feedback_type,
        )
        return saved

    record_operator_feedback = submit_operator_feedback

    def get_learning_record(self, *, tenant_id: str, incident_id: str) -> PostIncidentLearningRecord | None:
        return self._repo.get_learning_record_by_incident(tenant_id=tenant_id, incident_id=incident_id)

    def list_operator_feedback(self, *, tenant_id: str, incident_id: str) -> list[OperatorFeedback]:
        return self._repo.list_feedback_for_incident(tenant_id=tenant_id, incident_id=incident_id)


_global_post_incident_learning_service: PostIncidentLearningService | None = None


def get_post_incident_learning_service() -> PostIncidentLearningService:
    global _global_post_incident_learning_service
    if _global_post_incident_learning_service is None:
        _global_post_incident_learning_service = PostIncidentLearningService()
    return _global_post_incident_learning_service
