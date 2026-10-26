"""
DevOps Jarvis — M10.8: End-to-End Incident Lifecycle and Governed SRE Decisioning
Deterministic Next-Action Decision Engine.

Evaluates current incident lifecycle state, host observations, incident analysis,
remediation plans, and verification outcomes to produce a deterministic, explainable
next action without arbitrary confidence scores or speculative execution.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any

from jarvis.domain.host_health import HostHealthAssessment
from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentHypothesis,
    HostIncidentHypothesisStatus,
)
from jarvis.domain.host_observation import HostObservation, ObservationStatus
from jarvis.domain.incident_lifecycle import (
    IncidentDecision,
    IncidentLifecycleRecord,
    IncidentLifecycleState,
    NextActionType,
)
from jarvis.domain.remediation_plan import (
    OutcomeVerificationStatus,
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanStatus,
)

logger = logging.getLogger("jarvis.incident.decision_engine")

STALE_OBSERVATION_THRESHOLD_SECONDS = 300


class DeterministicSREDecisionEngine:
    """
    Evaluates incident state, observation freshness, RCA hypotheses, and execution progress
    to determine the single next permitted workflow step.
    """

    def __init__(self, freshness_window_seconds: int = STALE_OBSERVATION_THRESHOLD_SECONDS) -> None:
        self.freshness_window_seconds = freshness_window_seconds

    def evaluate_decision(
        self,
        record: IncidentLifecycleRecord,
        *,
        analysis: HostIncidentAnalysis | None = None,
        plan: RemediationPlan | None = None,
        observation: HostObservation | None = None,
        health: HostHealthAssessment | None = None,
    ) -> IncidentDecision:
        """
        Deterministic decision evaluation.
        Produces typed next action, target state, supporting evidence, and blocking conditions.
        """
        decision = self._evaluate_decision_internal(
            record,
            analysis=analysis,
            plan=plan,
            observation=observation,
            health=health,
        )
        is_provider_failure = False
        if observation is not None:
            is_provider_failure = (
                getattr(observation, "error_category", None) is not None
                or observation.overall_status == ObservationStatus.FAILED
            )
        decision.operational_phase = self._compute_operational_phase(
            record,
            decision,
            plan=plan,
            observation=observation,
            is_provider_failure=is_provider_failure,
        )
        return decision

    def _compute_operational_phase(
        self,
        record: IncidentLifecycleRecord,
        decision: IncidentDecision,
        *,
        plan: RemediationPlan | None = None,
        observation: HostObservation | None = None,
        is_provider_failure: bool = False,
    ) -> str:
        # 1. Telemetry restoration / Provider outage
        if is_provider_failure:
            return "waiting_for_telemetry_restoration"

        if record.state in [IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED, IncidentLifecycleState.UNKNOWN_OUTCOME]:
            if any("telemetry" in bc.lower() for bc in decision.blocking_conditions):
                return "waiting_for_telemetry_restoration"
            if record.transition_history and any("telemetry" in t.reason.lower() for t in record.transition_history[-1:]):
                return "waiting_for_telemetry_restoration"

        # 2. Fresh evidence collection
        if record.state in [IncidentLifecycleState.DETECTED, IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED]:
            if decision.selected_action == NextActionType.COLLECT_FRESH_OBSERVATIONS:
                return "waiting_for_fresh_evidence"

        # 3. Approval
        if record.state == IncidentLifecycleState.APPROVAL_REQUIRED or decision.selected_action == NextActionType.AWAIT_APPROVAL:
            return "waiting_for_approval"

        # 4. Execution / Uncertainty
        if record.state == IncidentLifecycleState.EXECUTING:
            if plan and any(a.status == PlanActionStatus.UNCERTAIN for a in plan.actions):
                return "execution_outcome_uncertain"
            return "execution_in_progress"
        if record.state == IncidentLifecycleState.UNKNOWN_OUTCOME:
            return "execution_outcome_uncertain"

        # 5. Recovery
        if record.state == IncidentLifecycleState.RECOVERY_REQUIRED or (plan and plan.status == RemediationPlanStatus.RECOVERY_REQUIRED):
            if plan and any(a.status == PlanActionStatus.COMPENSATION_FAILED for a in plan.actions):
                return "recovery_blocked_or_failed"
            return "recovery_in_progress"

        # 6. Verified Success & Closure
        if record.state in [IncidentLifecycleState.VERIFIED_SUCCESS, IncidentLifecycleState.CLOSURE_ELIGIBLE]:
            return "verified_success_and_eligible_closure"

        if record.state == IncidentLifecycleState.CLOSED:
            return "closed"

        if record.state in [IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS, IncidentLifecycleState.INVESTIGATION_REQUIRED]:
            return "investigation_in_progress"

        if record.state in [
            IncidentLifecycleState.HYPOTHESES_FORMULATED,
            IncidentLifecycleState.REMEDIATION_PLANNING,
            IncidentLifecycleState.RISK_ASSESSMENT,
            IncidentLifecycleState.SIMULATION,
        ]:
            return "planning_and_governance"

        return record.state.value

    def _evaluate_decision_internal(
        self,
        record: IncidentLifecycleRecord,
        *,
        analysis: HostIncidentAnalysis | None = None,
        plan: RemediationPlan | None = None,
        observation: HostObservation | None = None,
        health: HostHealthAssessment | None = None,
    ) -> IncidentDecision:
        now = datetime.now(timezone.utc)
        evidence: list[dict[str, Any]] = []
        blocking_conditions: list[str] = []
        object_versions: dict[str, Any] = {
            "record_version": record.version,
            "incident_id": record.incident_id,
            "state": record.state.value,
        }
        if analysis:
            object_versions["analysis_id"] = analysis.analysis_id
        if plan:
            object_versions["plan_id"] = plan.plan_id
            object_versions["material_signature"] = plan.material_content_signature

        # -------------------------------------------------------------------
        # Helper: Observation Freshness Check
        # -------------------------------------------------------------------
        obs_is_fresh = False
        obs_age_seconds: float | None = None
        is_provider_failure = False
        if observation and getattr(observation, "collected_at", None) and isinstance(observation.collected_at, datetime):
            obs_age = (now - observation.collected_at).total_seconds()
            obs_age_seconds = obs_age
            has_failed_status = observation.overall_status in (ObservationStatus.STALE, ObservationStatus.FAILED)
            is_provider_failure = getattr(observation, "error_category", None) is not None or observation.overall_status == ObservationStatus.FAILED
            obs_is_fresh = obs_age <= self.freshness_window_seconds and not has_failed_status and not is_provider_failure
            evidence.append({
                "type": "observation_freshness",
                "is_fresh": obs_is_fresh,
                "is_provider_failure": is_provider_failure,
                "age_seconds": round(obs_age, 1),
                "threshold_seconds": STALE_OBSERVATION_THRESHOLD_SECONDS,
                "status": observation.overall_status.value if hasattr(observation.overall_status, "value") else str(observation.overall_status),
            })
        else:
            evidence.append({
                "type": "observation_freshness",
                "is_fresh": False,
                "reason": "No host observation available",
            })

        # -------------------------------------------------------------------
        # State: DETECTED
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.DETECTED:
            if not observation or not obs_is_fresh:
                b_cond = (
                    ["Telemetry provider unavailable or degraded; awaiting telemetry restoration."]
                    if is_provider_failure
                    else ["Fresh host telemetry required before diagnosis."]
                )
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.COLLECT_FRESH_OBSERVATIONS,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=b_cond,
                    required_role="operator",
                    reason="Incident detected. Fresh telemetry must be probed from host to establish ground truth.",
                )
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.REFRESH_CORRELATION,
                current_state=record.state,
                target_state=IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason="Fresh telemetry available. Ready to initiate root-cause correlation and timeline construction.",
            )

        # -------------------------------------------------------------------
        # State: EVIDENCE_COLLECTION_REQUIRED
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED:
            if not observation or not obs_is_fresh:
                b_cond = (
                    ["Telemetry provider unavailable or degraded; awaiting telemetry restoration."]
                    if is_provider_failure
                    else ["Awaiting fresh observation from host monitoring provider."]
                )
                r_msg = (
                    "Host telemetry provider outage detected. Awaiting telemetry restoration before workflow can proceed."
                    if is_provider_failure
                    else "Telemetry collection required. Probing host for fresh reachability and supervisor status."
                )
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.COLLECT_FRESH_OBSERVATIONS,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=b_cond,
                    required_role="operator",
                    reason=r_msg,
                )
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.REFRESH_CORRELATION,
                current_state=record.state,
                target_state=IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason="Fresh host observation collected. Proceeding to diagnostic correlation.",
            )

        # -------------------------------------------------------------------
        # State: EVIDENCE_AVAILABLE
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.EVIDENCE_AVAILABLE:
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.REFRESH_CORRELATION,
                current_state=record.state,
                target_state=IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason="Fresh evidence is present. Launching diagnostic correlation across timeline, health, and topology.",
            )

        # -------------------------------------------------------------------
        # State: DIAGNOSIS_IN_PROGRESS
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS:
            if not analysis:
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.REFRESH_CORRELATION,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.HYPOTHESES_FORMULATED,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=["Diagnosis in progress."],
                    required_role="operator",
                    reason="Formulating root-cause hypotheses from correlated incident signals.",
                )

            # Evaluate formulated hypotheses
            hyp: HostIncidentHypothesis | None = analysis.selected_hypothesis
            if not hyp and analysis.hypotheses:
                hyp = analysis.hypotheses[0]

            if hyp:
                evidence.append({
                    "hypothesis_id": hyp.hypothesis_id,
                    "status": hyp.status.value,
                    "confidence": hyp.confidence,
                    "supporting_evidence_count": len(hyp.supporting_evidence),
                    "missing_evidence_count": len(hyp.missing_evidence),
                })

            if not hyp or hyp.status == HostIncidentHypothesisStatus.UNVERIFIED or hyp.confidence < 0.6 or len(hyp.missing_evidence) > 0:
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.GENERATE_INVESTIGATION_PLAN,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.INVESTIGATION_REQUIRED,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=["Hypothesis lacks verified evidence; speculative remediation prohibited."],
                    required_role="operator",
                    reason="Hypothesis is unverified or missing critical signals. Safe investigation plan must be generated.",
                )

            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.GENERATE_REMEDIATION_PLAN,
                current_state=record.state,
                target_state=IncidentLifecycleState.HYPOTHESES_FORMULATED,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason=f"Supported hypothesis '{hyp.title}' (confidence: {hyp.confidence:.2f}). Ready to synthesize candidate remediation plan.",
            )

        # -------------------------------------------------------------------
        # State: HYPOTHESES_FORMULATED
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.HYPOTHESES_FORMULATED:
            hyp = analysis.selected_hypothesis if analysis else None
            if not hyp and analysis and analysis.hypotheses:
                hyp = analysis.hypotheses[0]
            if not hyp or hyp.status != HostIncidentHypothesisStatus.SUPPORTED:
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.GENERATE_INVESTIGATION_PLAN,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.INVESTIGATION_REQUIRED,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=["Selected hypothesis not supported."],
                    required_role="operator",
                    reason="Hypothesis requires further investigation before proposing remediation.",
                )
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.GENERATE_REMEDIATION_PLAN,
                current_state=record.state,
                target_state=IncidentLifecycleState.REMEDIATION_PLANNING,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason=f"Candidate remediation plan translation permitted for supported hypothesis '{hyp.title}'.",
            )

        # -------------------------------------------------------------------
        # State: INVESTIGATION_REQUIRED
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.INVESTIGATION_REQUIRED:
            if not plan:
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.GENERATE_INVESTIGATION_PLAN,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.REMEDIATION_PLANNING,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=[],
                    required_role="operator",
                    reason="Investigation required. Synthesizing read-only probe investigation plan.",
                )
            if any(a.risk_level is None for a in plan.actions):
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.ASSESS_PLAN_RISK,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.RISK_ASSESSMENT,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=[],
                    required_role="operator",
                    reason="Investigation plan created. Evaluating plan risk.",
                )
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.RUN_SIMULATION,
                current_state=record.state,
                target_state=IncidentLifecycleState.SIMULATION,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason="Running safe dry-run simulation of investigation probes.",
            )

        # -------------------------------------------------------------------
        # State: REMEDIATION_PLANNING
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.REMEDIATION_PLANNING:
            if not plan:
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.GENERATE_REMEDIATION_PLAN,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.REMEDIATION_PLANNING,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=["Plan synthesis pending."],
                    required_role="operator",
                    reason="Translating root-cause hypothesis to candidate remediation plan.",
                )
            if any(a.status == PlanActionStatus.BLOCKED for a in plan.actions):
                blocking_conditions.append("Plan contains blocked or prohibited actions.")
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.ASSESS_PLAN_RISK,
                current_state=record.state,
                target_state=IncidentLifecycleState.RISK_ASSESSMENT,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=blocking_conditions,
                required_role="operator",
                reason="Candidate plan generated. Running risk evaluation against protected resources.",
            )

        # -------------------------------------------------------------------
        # State: RISK_ASSESSMENT
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.RISK_ASSESSMENT:
            if plan and any(a.status == PlanActionStatus.BLOCKED for a in plan.actions):
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.INVESTIGATE_SIGNAL,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.INVESTIGATION_REQUIRED,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=["Plan contains prohibited actions (e.g. system service mutation)."],
                    required_role="operator",
                    reason="Plan contains prohibited actions that failed risk policy. Must investigate alternative.",
                )
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.RUN_SIMULATION,
                current_state=record.state,
                target_state=IncidentLifecycleState.SIMULATION,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason="Risk evaluation complete. Initiating pre-dispatch simulation.",
            )

        # -------------------------------------------------------------------
        # State: SIMULATION
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.SIMULATION:
            if plan:
                unapproved = [a for a in plan.actions if a.requires_approval and a.approval_status != "APPROVED"]
                if unapproved:
                    blocking_conditions.append(f"{len(unapproved)} action(s) require human approval.")
                    return IncidentDecision(
                        incident_id=record.incident_id,
                        tenant_id=record.tenant_id,
                        selected_action=NextActionType.AWAIT_APPROVAL,
                        current_state=record.state,
                        target_state=IncidentLifecycleState.APPROVAL_REQUIRED,
                        object_versions=object_versions,
                        evidence=evidence,
                        blocking_conditions=blocking_conditions,
                        required_role="admin",
                        reason="Simulation complete. Mutating actions require explicit human operator approval.",
                    )
            # Read-only or pre-approved
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.EXECUTE_GOVERNED_PLAN,
                current_state=record.state,
                target_state=IncidentLifecycleState.APPROVED,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason="Simulation succeeded without requiring additional approval. Ready to dispatch.",
            )

        # -------------------------------------------------------------------
        # State: APPROVAL_REQUIRED
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.APPROVAL_REQUIRED:
            if plan:
                # Check for approval invalidation due to material tampering
                if plan.invalidate_approvals_if_material_contents_changed():
                    blocking_conditions.append("Material plan content changed after approval; re-approval mandatory.")
                    return IncidentDecision(
                        incident_id=record.incident_id,
                        tenant_id=record.tenant_id,
                        selected_action=NextActionType.AWAIT_APPROVAL,
                        current_state=record.state,
                        target_state=IncidentLifecycleState.APPROVAL_REQUIRED,
                        object_versions=object_versions,
                        evidence=evidence,
                        blocking_conditions=blocking_conditions,
                        required_role="admin",
                        reason="Approval invalidated due to plan content modification. Awaiting re-approval.",
                    )

                unapproved = [a for a in plan.actions if a.requires_approval and a.approval_status != "APPROVED"]
                if not unapproved:
                    return IncidentDecision(
                        incident_id=record.incident_id,
                        tenant_id=record.tenant_id,
                        selected_action=NextActionType.EXECUTE_GOVERNED_PLAN,
                        current_state=record.state,
                        target_state=IncidentLifecycleState.APPROVED,
                        object_versions=object_versions,
                        evidence=evidence,
                        blocking_conditions=[],
                        required_role="operator",
                        reason="All required approvals granted. Ready for governed dispatch.",
                    )

            blocking_conditions.append("Awaiting operator/admin approval signature.")
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.WAIT_EXTERNAL,
                current_state=record.state,
                target_state=IncidentLifecycleState.APPROVAL_REQUIRED,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=blocking_conditions,
                required_role="admin",
                reason="Awaiting operator approval before governed execution.",
            )

        # -------------------------------------------------------------------
        # State: APPROVED
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.APPROVED:
            if plan and plan.invalidate_approvals_if_material_contents_changed():
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.AWAIT_APPROVAL,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.APPROVAL_REQUIRED,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=["Material plan tampering detected."],
                    required_role="admin",
                    reason="Material contents modified after approval. Execution blocked; re-approval required.",
                )
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.EXECUTE_GOVERNED_PLAN,
                current_state=record.state,
                target_state=IncidentLifecycleState.EXECUTING,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason="Plan is approved and cryptographically bound. Disagreeing mutations are blocked.",
            )

        # -------------------------------------------------------------------
        # State: REJECTED
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.REJECTED:
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.INVESTIGATE_SIGNAL,
                current_state=record.state,
                target_state=IncidentLifecycleState.INVESTIGATION_REQUIRED,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=["Remediation plan was rejected by operator."],
                required_role="operator",
                reason="Plan rejected. Investigating alternative diagnostic paths.",
            )

        # -------------------------------------------------------------------
        # State: EXECUTING
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.EXECUTING:
            if plan and any(a.status == PlanActionStatus.UNCERTAIN for a in plan.actions):
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.INVESTIGATE_SIGNAL,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.UNKNOWN_OUTCOME,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=["Action execution outcome is uncertain; outcome reconciliation required before retry."],
                    required_role="operator",
                    reason="Execution outcome uncertain due to process interruption or transport loss. Reconcile state before redispatch.",
                )
            if plan and plan.status in [RemediationPlanStatus.COMPLETED, RemediationPlanStatus.PARTIALLY_COMPLETED]:
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.VERIFY_OUTCOME,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.OUTCOME_VERIFICATION,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=[],
                    required_role="operator",
                    reason="Forward plan execution completed. Verifying postconditions using fresh observations.",
                )
            if plan and plan.status == RemediationPlanStatus.RECOVERY_REQUIRED:
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.HANDLE_RECOVERY,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.RECOVERY_REQUIRED,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=["Compensation failure detected."],
                    required_role="admin",
                    reason="Execution failed and automated rollback was unsuccessful. Recovery required.",
                )
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.WAIT_EXTERNAL,
                current_state=record.state,
                target_state=IncidentLifecycleState.EXECUTING,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=["ExecutionController dispatch in progress."],
                required_role="operator",
                reason="Remediation actions are actively executing through governed orchestration.",
            )

        # -------------------------------------------------------------------
        # State: OUTCOME_VERIFICATION
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.OUTCOME_VERIFICATION:
            if plan:
                if plan.verification_status == OutcomeVerificationStatus.VERIFIED_SUCCESS.value:
                    return IncidentDecision(
                        incident_id=record.incident_id,
                        tenant_id=record.tenant_id,
                        selected_action=NextActionType.PREPARE_CLOSURE,
                        current_state=record.state,
                        target_state=IncidentLifecycleState.CLOSURE_ELIGIBLE,
                        object_versions=object_versions,
                        evidence=evidence,
                        blocking_conditions=[],
                        required_role="operator",
                        reason="All expected postconditions verified against fresh observations. Incident is eligible for closure.",
                    )
                if plan.verification_status == OutcomeVerificationStatus.VERIFIED_FAILURE.value:
                    return IncidentDecision(
                        incident_id=record.incident_id,
                        tenant_id=record.tenant_id,
                        selected_action=NextActionType.INVESTIGATE_SIGNAL,
                        current_state=record.state,
                        target_state=IncidentLifecycleState.VERIFIED_FAILURE,
                        object_versions=object_versions,
                        evidence=evidence,
                        blocking_conditions=["Postconditions violated in fresh observations."],
                        required_role="operator",
                        reason="Observed telemetry contradicts expected postconditions. Verification failed.",
                    )
                if plan.verification_status in [
                    OutcomeVerificationStatus.UNKNOWN_OUTCOME.value,
                    OutcomeVerificationStatus.STALE_EVIDENCE.value,
                ]:
                    return IncidentDecision(
                        incident_id=record.incident_id,
                        tenant_id=record.tenant_id,
                        selected_action=NextActionType.INVESTIGATE_SIGNAL,
                        current_state=record.state,
                        target_state=IncidentLifecycleState.UNKNOWN_OUTCOME,
                        object_versions=object_versions,
                        evidence=evidence,
                        blocking_conditions=["Telemetry is stale or missing for target postconditions."],
                        required_role="operator",
                        reason="Verification outcome is unknown due to missing/stale telemetry.",
                    )

            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.VERIFY_OUTCOME,
                current_state=record.state,
                target_state=IncidentLifecycleState.OUTCOME_VERIFICATION,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason="Probing host telemetry to verify service steady state and reachability.",
            )

        # -------------------------------------------------------------------
        # State: VERIFIED_SUCCESS
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.VERIFIED_SUCCESS:
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.PREPARE_CLOSURE,
                current_state=record.state,
                target_state=IncidentLifecycleState.CLOSURE_ELIGIBLE,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason="Verified success confirmed. Ready to prepare organizational memory record and close incident.",
            )

        # -------------------------------------------------------------------
        # State: VERIFIED_FAILURE
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.VERIFIED_FAILURE:
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.INVESTIGATE_SIGNAL,
                current_state=record.state,
                target_state=IncidentLifecycleState.INVESTIGATION_REQUIRED,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=["Remediation failed to restore steady state."],
                required_role="operator",
                reason="Outcome verification proved failure. Re-investigating root cause.",
            )

        # -------------------------------------------------------------------
        # State: UNKNOWN_OUTCOME
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.UNKNOWN_OUTCOME:
            blocking_conditions.append("Closure blocked: verification outcome is unknown.")
            if is_provider_failure or (record.transition_history and any("telemetry" in t.reason.lower() for t in record.transition_history[-1:])):
                blocking_conditions.append("Telemetry provider unavailable or degraded; awaiting telemetry restoration.")
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.COLLECT_FRESH_OBSERVATIONS,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.UNKNOWN_OUTCOME,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=blocking_conditions,
                    required_role="operator",
                    reason="Telemetry provider is unavailable or degraded. Awaiting telemetry restoration before continuing.",
                )
            if plan and any(a.status == PlanActionStatus.UNCERTAIN for a in plan.actions):
                blocking_conditions.append("Action execution outcome is uncertain; outcome reconciliation required before retry.")
                return IncidentDecision(
                    incident_id=record.incident_id,
                    tenant_id=record.tenant_id,
                    selected_action=NextActionType.INVESTIGATE_SIGNAL,
                    current_state=record.state,
                    target_state=IncidentLifecycleState.UNKNOWN_OUTCOME,
                    object_versions=object_versions,
                    evidence=evidence,
                    blocking_conditions=blocking_conditions,
                    required_role="operator",
                    reason="Execution outcome is uncertain due to process interruption or transport loss. Reconcile state before redispatch.",
                )
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.COLLECT_FRESH_OBSERVATIONS,
                current_state=record.state,
                target_state=IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=blocking_conditions,
                required_role="operator",
                reason="Telemetry missing or stale. Fresh telemetry must be probed before verification can succeed.",
            )

        # -------------------------------------------------------------------
        # State: RECOVERY_REQUIRED
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.RECOVERY_REQUIRED:
            blocking_conditions.append("Closure blocked: unresolved recovery-required condition.")
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.HANDLE_RECOVERY,
                current_state=record.state,
                target_state=IncidentLifecycleState.RECOVERY_REQUIRED,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=blocking_conditions,
                required_role="admin",
                reason="Infrastructure left in inconsistent state after failed action/compensation. Manual operator recovery required.",
            )

        # -------------------------------------------------------------------
        # State: CLOSURE_ELIGIBLE
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.CLOSURE_ELIGIBLE:
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.CLOSE_INCIDENT,
                current_state=record.state,
                target_state=IncidentLifecycleState.CLOSED,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role="operator",
                reason="Incident satisfied all closure eligibility criteria. Ready for formal resolution.",
            )

        # -------------------------------------------------------------------
        # State: CLOSED
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.CLOSED:
            return IncidentDecision(
                incident_id=record.incident_id,
                tenant_id=record.tenant_id,
                selected_action=NextActionType.WAIT_EXTERNAL,
                current_state=record.state,
                target_state=IncidentLifecycleState.CLOSED,
                object_versions=object_versions,
                evidence=evidence,
                blocking_conditions=[],
                required_role=None,
                reason="Incident is resolved and closed. Historical learning record finalized.",
            )

        # Default fallback
        return IncidentDecision(
            incident_id=record.incident_id,
            tenant_id=record.tenant_id,
            selected_action=NextActionType.WAIT_EXTERNAL,
            current_state=record.state,
            target_state=None,
            object_versions=object_versions,
            evidence=evidence,
            blocking_conditions=["Unrecognized state."],
            required_role="operator",
            reason=f"Current lifecycle state '{record.state}' awaiting external event.",
        )
