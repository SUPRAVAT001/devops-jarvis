"""
AI Root-Cause Analysis (RCA) Engine for DevOps Jarvis Milestone 2 (M2).

Consumes Incident entities, Evidence Graphs, and operational telemetry to produce
explainable, evidence-backed diagnostic hypotheses, root-cause proposals, and
remediation proposals.

CRITICAL ARCHITECTURAL INVARIANT:
RCA IS NOT EXECUTION.
RCA produces explainable hypotheses and remediation proposals synthesized as
typed IntentSchema. RCA NEVER directly executes actions, mutates Kubernetes,
or calls the ExecutionController.
"""

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from jarvis.domain.graph import ChangeRecord, EngineeringContext
from jarvis.domain.health import (
    CapacityHeadroom,
    DriftFinding,
    HealthFinding,
    ResourcePressure,
)
from jarvis.domain.incident import Incident, IncidentEvidence
from jarvis.domain.intent import IntentSchema
from jarvis.domain.rca import (
    DiagnosticHypothesis,
    EvidenceReference,
    FaultCategory,
    RCAAnalysis,
    RemediationProposal,
    RootCauseProposal,
    RootCauseStatus,
)
from jarvis.llm.base import BaseLLMProvider
from jarvis.rca.context import (
    DependencyContextBuilder,
    EvidenceSelector,
    MultiSourceEvidenceSelector,
    RCAContext,
    StructuredRCAContext,
)
from jarvis.rca.patterns import DeterministicPatternDetector, DeterministicSignal
from jarvis.rca.prompts import (
    LLMRCAResponse,
    build_rca_prompt,
)


class RCAEngine:
    """
    Core diagnostic reasoning engine combining rule-based deterministic pattern detection
    with structured LLM diagnostic reasoning.
    """

    def __init__(
        self,
        llm_provider: BaseLLMProvider,
        evidence_selector: EvidenceSelector | None = None,
        pattern_detector: DeterministicPatternDetector | None = None,
        dependency_builder: DependencyContextBuilder | None = None,
    ) -> None:
        self.llm_provider = llm_provider
        self.evidence_selector = evidence_selector or MultiSourceEvidenceSelector()
        self.pattern_detector = pattern_detector or DeterministicPatternDetector()
        self.dependency_builder = dependency_builder or DependencyContextBuilder()

    async def analyze(
        self,
        incident: Incident,
        version: int = 1,
        historical_advisory: dict[str, Any] | None = None,
        engineering_context: EngineeringContext | None = None,
        changes: list[ChangeRecord] | None = None,
        health_findings: list[HealthFinding] | None = None,
        drift_findings: list[DriftFinding] | None = None,
        resource_pressures: list[ResourcePressure] | None = None,
        capacity_headroom: CapacityHeadroom | None = None,
    ) -> RCAAnalysis:
        """
        Execute full end-to-end diagnostic analysis for an incident.

        Workflow:
        1. Select bounded, relevant multi-source evidence
        2. Build structured RCAContext / StructuredRCAContext
        3. Run deterministic pattern detectors
        4. Assemble structured prompt with untrusted data isolation
        5. Invoke schema-constrained LLM completion
        6. Validate and synthesize DiagnosticHypotheses grounded in evidence
        7. Synthesize RootCauseProposal
        8. Synthesize optional RemediationProposal and typed IntentSchema
        9. Assemble immutable RCAAnalysis
        """
        # 1 & 2. Structured Evidence Context Assembly
        if hasattr(self.evidence_selector, "build_structured_context"):
            rca_context = self.evidence_selector.build_structured_context(
                incident=incident,
                engineering_context=engineering_context,
                historical_advisory=historical_advisory,
                changes=changes,
                health_findings=health_findings,
                drift_findings=drift_findings,
                resource_pressures=resource_pressures,
                capacity_headroom=capacity_headroom,
            )
            sanitized_evidence = rca_context.selected_evidence
            evidence_refs = rca_context.evidence_references
        else:
            sanitized_evidence, evidence_refs = self.evidence_selector.select(incident)
            dep_context = self.dependency_builder.build(incident, sanitized_evidence)
            rca_context = RCAContext(
                incident_id=incident.incident_id,
                tenant_id=incident.tenant_id,
                title=incident.title,
                summary=incident.summary,
                severity=str(incident.severity),
                service=incident.service,
                workload=incident.workload,
                namespace=incident.namespace,
                environment=incident.environment,
                cluster_id=incident.cluster_id,
                started_at=incident.started_at.isoformat(),
                last_observed_at=incident.last_observed_at.isoformat(),
                selected_evidence=sanitized_evidence,
                evidence_references=evidence_refs,
                dependency_context=dep_context,
                trace_ids=list(incident.trace_ids),
                correlation_ids=list(incident.correlation_ids),
                historical_advisory=historical_advisory,
            )

        # Build comprehensive reference lookup across operational & multi-source evidence
        ref_lookup: dict[str, EvidenceReference] = {ref.event_id: ref for ref in evidence_refs}
        for item in getattr(rca_context, "evidence_items", []):
            item_ref = EvidenceReference(
                event_id=item.source_id,
                event_type=item.source_type.value if hasattr(item.source_type, "value") else str(item.source_type),
                source=item.source_type.value if hasattr(item.source_type, "value") else str(item.source_type),
                timestamp=item.timestamp or incident.started_at,
                summary=item.summary,
                relevance_score=item.relevance_score,
                source_type=item.source_type.value if hasattr(item.source_type, "value") else str(item.source_type),
                relevance_reason=item.relevance_reason,
                quality=item.quality.value if hasattr(item.quality, "value") else str(item.quality),
            )
            ref_lookup[item.source_id] = item_ref
            ref_lookup[item.evidence_id] = item_ref

        # 3. Deterministic Pattern Detection
        deterministic_signals = self.pattern_detector.detect_all(sanitized_evidence)

        # 4. Build prompt and invoke LLM diagnostic reasoning
        prompt = build_rca_prompt(rca_context, deterministic_signals)

        try:
            llm_result: LLMRCAResponse = await self.llm_provider.complete(
                prompt,
                LLMRCAResponse,
            )
        except Exception as exc:
            # Safe fallback if LLM completion encounters parsing or API failure
            llm_result = self._fallback_from_deterministic_signals(
                incident=incident,
                deterministic_signals=deterministic_signals,
                evidence_refs=evidence_refs,
                error_msg=str(exc),
            )

        # 5. Map and calibrate hypotheses
        domain_hypotheses: list[DiagnosticHypothesis] = []
        for h in llm_result.hypotheses:
            supporting_refs = [
                ref_lookup[eid] for eid in h.supporting_event_ids if eid in ref_lookup
            ]
            # If LLM didn't attach specific refs, include high-relevance refs matching category
            if not supporting_refs and evidence_refs:
                supporting_refs = evidence_refs[:3]

            contradicting_refs = [
                ref_lookup[eid] for eid in h.contradicting_event_ids if eid in ref_lookup
            ]

            domain_hypotheses.append(
                DiagnosticHypothesis(
                    incident_id=incident.incident_id,
                    category=h.category,
                    title=h.title,
                    explanation=h.explanation,
                    confidence=max(0.0, min(1.0, float(h.confidence))),
                    supporting_evidence=supporting_refs,
                    contradicting_evidence=contradicting_refs,
                    affected_resources=h.affected_resources or (
                        [f"deployment/{incident.workload}"] if incident.workload else []
                    ),
                    reasoning_summary=h.reasoning_summary,
                    uncertainty=h.uncertainty,
                    missing_evidence=h.missing_evidence or getattr(rca_context, "missing_information", []),
                    recommended_next_evidence=h.recommended_next_evidence,
                    historical_support=h.historical_support,
                    historical_conflict=h.historical_conflict,
                )
            )

        # If deterministic pattern detected strong signals, ensure primary hypothesis reflects it
        if deterministic_signals and domain_hypotheses:
            top_signal = deterministic_signals[0]
            # Corroborate top hypothesis confidence
            if domain_hypotheses[0].category == top_signal.category:
                domain_hypotheses[0].confidence = max(
                    domain_hypotheses[0].confidence, top_signal.confidence
                )

        # 6. Synthesize Root Cause Proposal
        primary_hypothesis = domain_hypotheses[0] if domain_hypotheses else None
        root_cause_proposal: RootCauseProposal | None = None

        analysis_status = llm_result.status
        overall_confidence = max(0.0, min(1.0, float(llm_result.confidence)))

        if primary_hypothesis is not None:
            if primary_hypothesis.confidence < 0.40 or analysis_status == RootCauseStatus.INCONCLUSIVE:
                root_cause_status = RootCauseStatus.INCONCLUSIVE
            else:
                root_cause_status = RootCauseStatus.HYPOTHESIS_FORMULATED

            root_cause_proposal = RootCauseProposal(
                incident_id=incident.incident_id,
                selected_hypothesis=primary_hypothesis,
                status=root_cause_status,
                confidence=overall_confidence,
                explanation=llm_result.root_cause_explanation or primary_hypothesis.explanation,
                unresolved_uncertainty=llm_result.unresolved_uncertainty or primary_hypothesis.uncertainty,
                supporting_evidence=primary_hypothesis.supporting_evidence,
            )

        # 7. Synthesize Remediation Proposal (Bridge to M1 via IntentSchema)
        remediation_proposal: RemediationProposal | None = None
        if llm_result.remediation is not None and primary_hypothesis is not None:
            rem = llm_result.remediation
            target_svc = rem.target_service or incident.service or "unknown-service"
            target_env = rem.target_environment or incident.environment
            target_wl = rem.target_workload or incident.workload or target_svc

            # Build proposed IntentSchema if applicable
            proposed_intent: IntentSchema | None = None
            if rem.proposed_intent_action:
                proposed_intent = IntentSchema(
                    request_id=f"rca-intent-{uuid4().hex[:8]}",
                    tenant_id=incident.tenant_id,
                    user_id="jarvis-rca-agent",
                    action=rem.proposed_intent_action,
                    service=target_svc,
                    environment=target_env,
                    version=rem.proposed_intent_version,
                    replicas=rem.proposed_intent_replicas,
                )

            remediation_proposal = RemediationProposal(
                incident_id=incident.incident_id,
                tenant_id=incident.tenant_id,
                hypothesis_id=primary_hypothesis.hypothesis_id,
                action_type=rem.action_type,
                target_service=target_svc,
                target_environment=target_env,
                target_workload=target_wl,
                target_namespace=rem.target_namespace or incident.namespace,
                description=rem.description,
                rationale=rem.rationale,
                reversibility=rem.reversibility,
                affected_scope=rem.affected_scope or [f"deployment/{target_wl}"],
                uncertainty=rem.uncertainty or primary_hypothesis.uncertainty,
                requires_human_review=True,
                proposed_intent=proposed_intent,
            )

        # Snapshot evidence evaluated
        if hasattr(rca_context, "evidence_items") and rca_context.evidence_items:
            evidence_snapshot = [item.model_dump(mode="json") for item in rca_context.evidence_items]
        else:
            evidence_snapshot = [e.model_dump(mode="json") for e in sanitized_evidence]

        # 8. Assemble RCAAnalysis
        return RCAAnalysis(
            incident_id=incident.incident_id,
            tenant_id=incident.tenant_id,
            version=version,
            status=root_cause_proposal.status if root_cause_proposal else RootCauseStatus.INCONCLUSIVE,
            primary_category=llm_result.primary_category,
            confidence=overall_confidence,
            summary=llm_result.summary,
            hypotheses=domain_hypotheses,
            root_cause_proposal=root_cause_proposal,
            remediation_proposal=remediation_proposal,
            deterministic_signals=[s.model_dump(mode="json") for s in deterministic_signals],
            evidence_snapshot=evidence_snapshot,
            provider_metadata={
                "provider": self.llm_provider.__class__.__name__,
                "analyzed_at": datetime.now(timezone.utc).isoformat(),
                "evidence_summary": getattr(rca_context, "evidence_summary", {}),
                "conflicts_count": len(getattr(rca_context, "conflicts", [])),
                "missing_info_count": len(getattr(rca_context, "missing_information", [])),
            },
        )

    def _fallback_from_deterministic_signals(
        self,
        incident: Incident,
        deterministic_signals: list[DeterministicSignal],
        evidence_refs: list[EvidenceReference],
        error_msg: str,
    ) -> LLMRCAResponse:
        """Fallback when LLM reasoning fails, using deterministic signals."""
        from jarvis.rca.prompts import LLMHypothesis, LLMRemediationProposal

        if deterministic_signals:
            top_signal = deterministic_signals[0]
            cat = top_signal.category
            conf = top_signal.confidence
            title = f"Deterministic diagnosis: {cat.value}"
            expl = top_signal.summary
            action = top_signal.suggested_action or "investigate"
        else:
            cat = FaultCategory.UNKNOWN
            conf = 0.20
            title = "Telemetry Inconclusive"
            expl = f"Could not determine root cause due to completion error: {error_msg}"
            action = "investigate"

        hypo = LLMHypothesis(
            category=cat,
            title=title,
            explanation=expl,
            confidence=conf,
            supporting_event_ids=[ref.event_id for ref in evidence_refs[:3]],
            affected_resources=[f"deployment/{incident.workload}"] if incident.workload else [],
            reasoning_summary=f"Fallback rule-based diagnosis ({error_msg}).",
        )

        return LLMRCAResponse(
            hypotheses=[hypo],
            primary_category=cat,
            status=RootCauseStatus.HYPOTHESIS_FORMULATED if conf >= 0.50 else RootCauseStatus.INCONCLUSIVE,
            confidence=conf,
            summary=f"Automated rule-based diagnosis for {cat.value}.",
            root_cause_explanation=expl,
            unresolved_uncertainty=f"LLM diagnostic evaluation encountered an error: {error_msg}",
            remediation=LLMRemediationProposal(
                action_type=action,
                target_service=incident.service or "unknown-service",
                target_environment=incident.environment,
                description=f"Perform {action} on {incident.service or 'service'}",
                rationale="Derived from deterministic signal indicators.",
                reversibility="reversible",
            ) if conf >= 0.50 else None,
        )
