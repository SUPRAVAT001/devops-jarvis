"""
DevOps Jarvis — M10.8: End-to-End Incident Lifecycle and Governed SRE Decisioning
Incident Lifecycle Coordinator.

Coordinates the end-to-end incident lifecycle from detection through diagnosis,
planning, risk assessment, simulation, approval, governed execution, deterministic
outcome verification, recovery handling, and closure into organizational memory.
"""

from __future__ import annotations

from datetime import datetime, timezone
import inspect
import logging
from typing import Any
from uuid import uuid4

from jarvis.domain.actions import ActionType
from jarvis.domain.approval import ApprovalStatus
from jarvis.domain.execution import ConcurrentExecutionConflictError
from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentHypothesisStatus,
)
from jarvis.domain.host_observation import (
    HostObservation,
    HostReachability,
    ObservationErrorCategory,
    ObservationStatus,
    ObservedServiceState,
)
from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.incident_lifecycle import (
    IncidentClosureIneligibleError,
    IncidentClosureSummary,
    IncidentDecision,
    IncidentLifecycleRecord,
    IncidentLifecycleState,
    IncidentLifecycleTransition,
    InvalidIncidentLifecycleTransitionError,
    NextActionType,
)
from jarvis.domain.recovery import RecoveryStatus
from jarvis.domain.remediation_plan import (
    OutcomeVerificationResult,
    OutcomeVerificationStatus,
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanStatus,
)
from jarvis.host.incident_service import HostIncidentAnalysisService
from jarvis.host.observation import HostObservationService
from jarvis.incident.decision_engine import DeterministicSREDecisionEngine
from jarvis.incident.repository import (
    IncidentLifecycleConcurrencyError,
    IncidentLifecycleRepository,
    InMemoryIncidentLifecycleRepository,
)
from jarvis.memory.learning import PostIncidentLearningService
from jarvis.remediation.exceptions import TenantMismatchError
from jarvis.remediation.service import RemediationService

logger = logging.getLogger("jarvis.incident.coordinator")


class UnauthorizedWorkflowActionError(PermissionError):
    """Raised when an actor lacks the required role to execute a lifecycle action."""


class IncidentLifecycleCoordinator:
    """
    Stateful workflow coordinator connecting observation, diagnosis, remediation,
    verification, and organizational learning.
    """

    def __init__(
        self,
        *,
        lifecycle_repository: IncidentLifecycleRepository | None = None,
        observation_service: HostObservationService | None = None,
        analysis_service: HostIncidentAnalysisService | None = None,
        remediation_service: RemediationService | None = None,
        learning_service: PostIncidentLearningService | None = None,
        decision_engine: DeterministicSREDecisionEngine | None = None,
        recovery_repository: Any | None = None,
    ) -> None:
        self._repo = lifecycle_repository or InMemoryIncidentLifecycleRepository()
        self._obs_svc = observation_service
        self._analysis_svc = analysis_service
        self._remediation_svc = remediation_service
        self._learning_svc = learning_service
        self._decision_engine = decision_engine or DeterministicSREDecisionEngine()
        self._recovery_repo = recovery_repository

    @property
    def repository(self) -> IncidentLifecycleRepository:
        """Access the underlying lifecycle repository."""
        return self._repo

    def list_active(
        self,
        *,
        tenant_id: str,
        limit: int = 50,
        offset: int = 0,
        caller_role: str = "viewer",
    ) -> list[IncidentLifecycleRecord]:
        """List active (non-closed) incident lifecycle records for a tenant."""
        self._check_role(caller_role, required_roles=("viewer", "operator", "admin"))
        return self._repo.list_active(tenant_id=tenant_id, limit=limit, offset=offset)

    # -----------------------------------------------------------------------
    # 1. Start or Resume Workflow
    # -----------------------------------------------------------------------
    async def start_or_resume_lifecycle(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        host_id: str | None = None,
        environment: str = "production",
        actor: str = "system",
        caller_role: str = "operator",
        metadata: dict[str, Any] | None = None,
    ) -> IncidentLifecycleRecord:
        """
        Starts a new incident lifecycle or safely resumes an existing one without
        duplicating ongoing execution.
        """
        self._check_role(caller_role, required_roles=("viewer", "operator", "admin"))

        existing = self._repo.get(tenant_id=tenant_id, incident_id=incident_id)
        if existing is not None:
            # Resuming existing lifecycle safely (viewers are allowed to resume/view)
            decision = await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id)
            existing.latest_decision = decision
            self._repo.save(existing)
            logger.info("Resumed incident lifecycle for '%s' in state '%s'", incident_id, existing.state)
            return existing

        # Only operators and admins can initialize a new lifecycle record
        self._check_role(caller_role, required_roles=("operator", "admin"))

        # Initialize new lifecycle record
        now = datetime.now(timezone.utc)
        record = IncidentLifecycleRecord(
            incident_id=incident_id,
            tenant_id=tenant_id,
            host_id=host_id,
            environment=environment,
            state=IncidentLifecycleState.DETECTED,
            version=1,
            metadata=metadata or {},
            created_at=now,
            updated_at=now,
            transition_history=[
                IncidentLifecycleTransition(
                    from_state=IncidentLifecycleState.DETECTED,
                    to_state=IncidentLifecycleState.DETECTED,
                    actor=actor,
                    reason="Incident lifecycle initialized.",
                    trigger="start_or_resume_lifecycle",
                    timestamp=now,
                )
            ],
        )

        # Initial deterministic decision
        decision = self._decision_engine.evaluate_decision(record)
        record.latest_decision = decision
        record.blocking_conditions = decision.blocking_conditions

        self._repo.save(record)
        self._audit_transition(
            record,
            from_state=IncidentLifecycleState.DETECTED,
            to_state=IncidentLifecycleState.DETECTED,
            actor=actor,
            reason="Incident lifecycle initialized.",
        )
        return record

    # -----------------------------------------------------------------------
    # 2. State & Decision Inspection
    # -----------------------------------------------------------------------
    def get_lifecycle(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        caller_role: str = "viewer",
    ) -> IncidentLifecycleRecord | None:
        """Retrieve authoritative lifecycle record within tenant boundary."""
        self._check_role(caller_role, required_roles=("viewer", "operator", "admin"))
        return self._repo.get(tenant_id=tenant_id, incident_id=incident_id)

    async def evaluate_decision(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        record: IncidentLifecycleRecord | None = None,
        observation: HostObservation | None = None,
    ) -> IncidentDecision:
        """Evaluate deterministic next action and update record blocking conditions."""
        if record is None:
            record = self._repo.get(tenant_id=tenant_id, incident_id=incident_id)
        if record is None:
            raise KeyError(f"Incident lifecycle '{incident_id}' not found for tenant '{tenant_id}'.")

        # Fetch associated objects
        analysis = None
        if record.analysis_id and self._analysis_svc:
            analysis = await self._analysis_svc.get_analysis(
                tenant_id=tenant_id,
                analysis_id=record.analysis_id,
                caller_role="operator",
            )
        elif self._analysis_svc and record.host_id:
            analysis = await self._analysis_svc.get_latest_analysis_for_host(
                tenant_id=tenant_id,
                host_id=record.host_id,
                caller_role="operator",
            )
            if analysis:
                record.analysis_id = analysis.analysis_id

        plan = None
        if record.plan_id and self._remediation_svc:
            plan = self._remediation_svc.get_plan(record.plan_id, tenant_id=tenant_id)

        if observation is None and self._obs_svc and record.host_id:
            try:
                obs_repo = getattr(self._obs_svc, "_repository", None)
                if obs_repo and hasattr(obs_repo, "get_latest"):
                    observation = obs_repo.get_latest(tenant_id=tenant_id, host_id=record.host_id)
            except Exception:
                pass

        decision = self._decision_engine.evaluate_decision(
            record,
            analysis=analysis,
            plan=plan,
            observation=observation,
        )

        record.latest_decision = decision
        record.blocking_conditions = decision.blocking_conditions
        self._repo.save(record)
        return decision

    # -----------------------------------------------------------------------
    # 3. Advance Next Permitted Step
    # -----------------------------------------------------------------------
    async def step_lifecycle(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        actor: str = "operator",
        caller_role: str = "operator",
        force_investigation: bool = False,
    ) -> IncidentLifecycleRecord:
        """
        Executes the deterministic next action permitted by the decision component.
        Enforces tenant isolation, approval boundaries, and safe transition rules.
        """
        self._check_role(caller_role, required_roles=("operator", "admin"))

        decision = await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id)

        record = self._repo.get(tenant_id=tenant_id, incident_id=incident_id)
        if record is None:
            raise KeyError(f"Incident lifecycle '{incident_id}' not found for tenant '{tenant_id}'.")

        if record.state == IncidentLifecycleState.CLOSED:
            return record

        initial_version = record.version

        # -------------------------------------------------------------------
        # Reconcile interrupted execution if process restarted in EXECUTING state
        # -------------------------------------------------------------------
        if record.state == IncidentLifecycleState.EXECUTING and decision.selected_action not in [
            NextActionType.VERIFY_OUTCOME,
            NextActionType.HANDLE_RECOVERY,
        ]:
            if record.plan_id and self._remediation_svc:
                plan = self._remediation_svc.get_plan(record.plan_id, tenant_id=tenant_id)
                if plan and (
                    plan.status in [RemediationPlanStatus.EXECUTING, RemediationPlanStatus.PARTIALLY_COMPLETED, RemediationPlanStatus.COMPLETED]
                    or any(a.status in [PlanActionStatus.EXECUTING, PlanActionStatus.UNCERTAIN] for a in plan.actions)
                ):
                    return await self.reconcile_incident_execution(
                        tenant_id=tenant_id,
                        incident_id=incident_id,
                        actor=actor,
                        caller_role=caller_role,
                    )

        # -------------------------------------------------------------------
        # Action: WAIT_EXTERNAL or AWAIT_APPROVAL
        # -------------------------------------------------------------------
        if decision.selected_action in [NextActionType.WAIT_EXTERNAL, NextActionType.AWAIT_APPROVAL]:
            logger.info("Lifecycle '%s' awaiting external event/approval: %s", incident_id, decision.reason)
            if decision.target_state and decision.target_state != record.state and record.can_transition_to(decision.target_state):
                record.transition_to(
                    decision.target_state,
                    actor=actor,
                    reason=decision.reason,
                    trigger="coordinator_step",
                )
                self._repo.save(record, expected_version=initial_version)
            return record

        # -------------------------------------------------------------------
        # Action: COLLECT_FRESH_OBSERVATIONS
        # -------------------------------------------------------------------
        if decision.selected_action == NextActionType.COLLECT_FRESH_OBSERVATIONS:
            if not record.host_id:
                raise ValueError("Cannot collect observations: host_id is not set on lifecycle record.")

            # Record transition to collection state if not already there
            if record.state != IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED:
                record.transition_to(
                    IncidentLifecycleState.EVIDENCE_COLLECTION_REQUIRED,
                    actor=actor,
                    reason="Collecting fresh host observations to establish ground truth.",
                )
                self._repo.save(record, expected_version=initial_version)
                initial_version = record.version

            if self._obs_svc:
                try:
                    obs = await self._obs_svc.probe_host(tenant_id=tenant_id, host_id=record.host_id)
                    is_prov_err = (
                        getattr(obs, "error_category", None) is not None
                        or obs.overall_status in (ObservationStatus.FAILED, ObservationStatus.UNREACHABLE)
                    )
                    if obs.overall_status == ObservationStatus.STALE:
                        record.transition_to(
                            IncidentLifecycleState.UNKNOWN_OUTCOME,
                            actor=actor,
                            reason="Collected observation is stale; telemetry degraded.",
                        )
                    elif is_prov_err:
                        err_detail = getattr(obs, "error_category", None) or getattr(obs, "error_message", None) or "provider_unavailable"
                        record.transition_to(
                            IncidentLifecycleState.UNKNOWN_OUTCOME,
                            actor=actor,
                            reason=f"Telemetry provider outage or degraded ({obs.overall_status}, {err_detail}); awaiting telemetry restoration.",
                        )
                    else:
                        record.transition_to(
                            IncidentLifecycleState.EVIDENCE_AVAILABLE,
                            actor=actor,
                            reason=f"Fresh observation collected from host '{record.host_id}'.",
                        )
                except Exception as exc:
                    logger.warning("Observation probe failed: %s", exc)
                    record.transition_to(
                        IncidentLifecycleState.UNKNOWN_OUTCOME,
                        actor=actor,
                        reason=f"Telemetry probe error: {exc}",
                    )
            else:
                record.transition_to(
                    IncidentLifecycleState.EVIDENCE_AVAILABLE,
                    actor=actor,
                    reason="Simulated observation available.",
                )

            self._repo.save(record, expected_version=initial_version)
            await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        # -------------------------------------------------------------------
        # Action: REFRESH_CORRELATION
        # -------------------------------------------------------------------
        if decision.selected_action == NextActionType.REFRESH_CORRELATION:
            if record.state != IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS:
                record.transition_to(
                    IncidentLifecycleState.DIAGNOSIS_IN_PROGRESS,
                    actor=actor,
                    reason="Initiating incident correlation and hypothesis formulation.",
                )
                self._repo.save(record, expected_version=initial_version)
                initial_version = record.version

            if self._analysis_svc and record.host_id:
                analysis = await self._analysis_svc.correlate_host_incident(
                    tenant_id=tenant_id,
                    host_id=record.host_id,
                    incident_id=incident_id,
                    caller_role=caller_role,
                )
                record.analysis_id = analysis.analysis_id

                hyp = analysis.selected_hypothesis or (analysis.hypotheses[0] if analysis and analysis.hypotheses else None)
                if hyp and hyp.status == HostIncidentHypothesisStatus.SUPPORTED and hyp.confidence >= 0.6 and not hyp.missing_evidence:
                    record.transition_to(
                        IncidentLifecycleState.HYPOTHESES_FORMULATED,
                        actor=actor,
                        reason=f"Supported hypothesis formulated: '{hyp.title}' (confidence: {hyp.confidence:.2f}).",
                        details={"hypothesis_id": hyp.hypothesis_id, "category": hyp.category},
                    )
                else:
                    record.transition_to(
                        IncidentLifecycleState.INVESTIGATION_REQUIRED,
                        actor=actor,
                        reason="Hypothesis is unverified or inconclusive. Investigation required.",
                    )
            else:
                record.transition_to(
                    IncidentLifecycleState.INVESTIGATION_REQUIRED,
                    actor=actor,
                    reason="Analysis service not available; defaulting to investigation.",
                )

            self._repo.save(record, expected_version=initial_version)
            await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        # -------------------------------------------------------------------
        # Action: GENERATE_REMEDIATION_PLAN or GENERATE_INVESTIGATION_PLAN
        # -------------------------------------------------------------------
        if decision.selected_action in [
            NextActionType.GENERATE_REMEDIATION_PLAN,
            NextActionType.GENERATE_INVESTIGATION_PLAN,
        ]:
            if not self._analysis_svc or not record.analysis_id:
                raise ValueError("Cannot synthesize plan without incident analysis.")

            analysis = await self._analysis_svc.get_analysis(
                tenant_id=tenant_id,
                analysis_id=record.analysis_id,
                caller_role=caller_role,
            )
            if not analysis:
                raise KeyError(f"Analysis '{record.analysis_id}' not found.")

            is_investigation = (
                decision.selected_action == NextActionType.GENERATE_INVESTIGATION_PLAN
                or force_investigation
            )

            # Transition to REMEDIATION_PLANNING
            record.transition_to(
                IncidentLifecycleState.REMEDIATION_PLANNING,
                actor=actor,
                reason="Synthesizing candidate remediation/investigation plan.",
            )
            self._repo.save(record, expected_version=initial_version)
            initial_version = record.version

            if self._remediation_svc:
                plan = self._remediation_svc.create_plan_from_incident_analysis(
                    tenant_id=tenant_id,
                    analysis=analysis,
                    force_investigation=is_investigation,
                    operator_id=actor,
                )
                record.plan_id = plan.plan_id

            self._repo.save(record, expected_version=initial_version)
            await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        # -------------------------------------------------------------------
        # Action: ASSESS_PLAN_RISK
        # -------------------------------------------------------------------
        if decision.selected_action == NextActionType.ASSESS_PLAN_RISK:
            if not record.plan_id or not self._remediation_svc:
                raise ValueError("Cannot assess risk: plan_id not established.")

            record.transition_to(
                IncidentLifecycleState.RISK_ASSESSMENT,
                actor=actor,
                reason="Evaluating action risk, intent consistency, and protected resources.",
            )
            self._repo.save(record, expected_version=initial_version)
            initial_version = record.version

            self._remediation_svc.assess_plan_risk(
                record.plan_id,
                tenant_id=tenant_id,
                environment=record.environment,
            )

            self._repo.save(record, expected_version=initial_version)
            await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        # -------------------------------------------------------------------
        # Action: RUN_SIMULATION
        # -------------------------------------------------------------------
        if decision.selected_action == NextActionType.RUN_SIMULATION:
            if not record.plan_id or not self._remediation_svc:
                raise ValueError("Cannot run simulation: plan_id not established.")

            record.transition_to(
                IncidentLifecycleState.SIMULATION,
                actor=actor,
                reason="Executing dry-run simulation of planned operations.",
            )
            self._repo.save(record, expected_version=initial_version)
            initial_version = record.version

            plan = self._remediation_svc.simulate_plan(record.plan_id, tenant_id=tenant_id)

            # Determine whether approval is needed
            unapproved = [a for a in plan.actions if a.requires_approval and a.approval_status != "APPROVED"]
            if unapproved:
                record.transition_to(
                    IncidentLifecycleState.APPROVAL_REQUIRED,
                    actor=actor,
                    reason=f"{len(unapproved)} mutating action(s) require human approval.",
                )
            else:
                record.transition_to(
                    IncidentLifecycleState.APPROVED,
                    actor=actor,
                    reason="Plan simulated successfully without requiring human approval.",
                )

            self._repo.save(record, expected_version=initial_version)
            await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        # -------------------------------------------------------------------
        # Action: EXECUTE_GOVERNED_PLAN
        # -------------------------------------------------------------------
        if decision.selected_action == NextActionType.EXECUTE_GOVERNED_PLAN:
            if not record.plan_id or not self._remediation_svc:
                raise ValueError("Cannot execute: plan_id not established.")

            # Invariant: Execution permitted only from APPROVED or SIMULATION state
            if record.state not in [IncidentLifecycleState.APPROVED, IncidentLifecycleState.SIMULATION]:
                raise InvalidIncidentLifecycleTransitionError(
                    from_state=record.state,
                    to_state=IncidentLifecycleState.EXECUTING,
                    reason=f"Execution permitted only from APPROVED or SIMULATION state, currently '{record.state}'.",
                )

            plan = self._remediation_svc.get_plan(record.plan_id, tenant_id=tenant_id)
            if not plan:
                raise KeyError(f"Plan '{record.plan_id}' not found.")

            if plan.tenant_id != tenant_id:
                raise TenantMismatchError(f"Plan tenant '{plan.tenant_id}' does not match incident tenant '{tenant_id}'.")

            # Check if any action approval was explicitly rejected
            rejected_actions = [a for a in plan.actions if a.approval_status == "REJECTED"]
            if rejected_actions:
                plan.status = RemediationPlanStatus.REJECTED
                record.transition_to(
                    IncidentLifecycleState.REJECTED,
                    actor=actor,
                    reason=f"Execution rejected: action '{rejected_actions[0].action_id}' approval was rejected.",
                )
                self._repo.save(record, expected_version=initial_version)
                return record

            # Validate that plan material contents have not changed
            if plan.invalidate_approvals_if_material_contents_changed():
                record.transition_to(
                    IncidentLifecycleState.APPROVAL_REQUIRED,
                    actor=actor,
                    reason="Material contents changed after approval. Execution rejected.",
                )
                self._repo.save(record, expected_version=initial_version)
                return record

            # Validate per-action approval signatures against calculated signatures
            tampered = [
                a
                for a in plan.actions
                if a.requires_approval
                and (a.approval_signature is None or a.approval_signature != a.calculate_signature())
            ]
            if tampered:
                for a in tampered:
                    a.approval_status = "INVALIDATED"
                record.transition_to(
                    IncidentLifecycleState.APPROVAL_REQUIRED,
                    actor=actor,
                    reason=f"Action '{tampered[0].action_id}' signature mismatch; approval invalidated. Execution rejected.",
                )
                self._repo.save(record, expected_version=initial_version)
                return record

            # Check for missing approvals on mutating actions
            unapproved = [a for a in plan.actions if a.requires_approval and a.approval_status != "APPROVED"]
            if unapproved:
                record.transition_to(
                    IncidentLifecycleState.APPROVAL_REQUIRED,
                    actor=actor,
                    reason=f"{len(unapproved)} mutating action(s) require human approval before execution.",
                )
                self._repo.save(record, expected_version=initial_version)
                return record

            # Transition to EXECUTING if not already in EXECUTING state
            if record.state != IncidentLifecycleState.EXECUTING:
                record.transition_to(
                    IncidentLifecycleState.EXECUTING,
                    actor=actor,
                    reason="Dispatching plan through governed ExecutionController.",
                )
                self._repo.save(record, expected_version=initial_version)
                initial_version = record.version

            # Idempotency guard: do not re-dispatch if plan was already completed
            if plan.status in [RemediationPlanStatus.COMPLETED, RemediationPlanStatus.AWAITING_VERIFICATION]:
                logger.info("Plan '%s' already executed; advancing to outcome verification without re-dispatch.", plan.plan_id)
                record.transition_to(
                    IncidentLifecycleState.OUTCOME_VERIFICATION,
                    actor=actor,
                    reason="Plan was already executed; proceeding to outcome verification.",
                )
                self._repo.save(record, expected_version=initial_version)
                await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
                return record

            try:
                res = self._remediation_svc.execute_multi_action_remediation(plan)
            except ConcurrentExecutionConflictError:
                # Concurrent worker is actively executing this plan; propagate conflict without corrupting lifecycle state
                raise
            except Exception as exec_err:
                logger.error("Execution interrupted or failed with unexpected error: %s", exec_err)
                # An interrupted operation is not automatically assumed to have failed or succeeded
                record.transition_to(
                    IncidentLifecycleState.UNKNOWN_OUTCOME,
                    actor=actor,
                    reason=f"Execution interrupted or encountered error ({type(exec_err).__name__}: {exec_err}); outcome reconciliation required.",
                )
                self._repo.save(record, expected_version=initial_version)
                await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
                return record

            if any(a.status == PlanActionStatus.UNCERTAIN for a in plan.actions):
                record.transition_to(
                    IncidentLifecycleState.UNKNOWN_OUTCOME,
                    actor=actor,
                    reason="Plan execution finished with uncertain action outcome; manual investigation or outcome reconciliation required before retry.",
                )
            elif res.status == RemediationPlanStatus.RECOVERY_REQUIRED:
                record.transition_to(
                    IncidentLifecycleState.RECOVERY_REQUIRED,
                    actor=actor,
                    reason="Execution failed and compensation failed. Operator recovery required.",
                )
            elif res.status in [RemediationPlanStatus.COMPLETED, RemediationPlanStatus.PARTIALLY_COMPLETED]:
                record.transition_to(
                    IncidentLifecycleState.OUTCOME_VERIFICATION,
                    actor=actor,
                    reason="Execution complete. Verification required.",
                )
            elif res.status == RemediationPlanStatus.AWAITING_APPROVAL:
                record.transition_to(
                    IncidentLifecycleState.APPROVAL_REQUIRED,
                    actor=actor,
                    reason="Plan execution requires human approval.",
                )
            elif res.status == RemediationPlanStatus.REJECTED:
                record.transition_to(
                    IncidentLifecycleState.REJECTED,
                    actor=actor,
                    reason=f"Plan execution rejected: {res.message}",
                )
            else:
                record.transition_to(
                    IncidentLifecycleState.VERIFIED_FAILURE,
                    actor=actor,
                    reason=f"Plan execution failed: {res.message}",
                )

            self._repo.save(record, expected_version=initial_version)
            await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        # -------------------------------------------------------------------
        # Action: VERIFY_OUTCOME
        # -------------------------------------------------------------------
        if decision.selected_action == NextActionType.VERIFY_OUTCOME:
            if not record.plan_id or not self._remediation_svc:
                raise ValueError("Cannot verify outcome: plan_id not established.")

            if record.state != IncidentLifecycleState.OUTCOME_VERIFICATION:
                record.transition_to(
                    IncidentLifecycleState.OUTCOME_VERIFICATION,
                    actor=actor,
                    reason="Initiating deterministic outcome verification with fresh telemetry.",
                )
                self._repo.save(record, expected_version=initial_version)
                initial_version = record.version

            plan = self._remediation_svc.verify_plan_outcome_sync(
                record.plan_id,
                tenant_id=tenant_id,
                observation_service=self._obs_svc,
            )

            if plan.verification_status == OutcomeVerificationStatus.VERIFIED_SUCCESS.value:
                record.transition_to(
                    IncidentLifecycleState.VERIFIED_SUCCESS,
                    actor=actor,
                    reason="Fresh observation confirms all declared postconditions satisfied.",
                )
                self._repo.save(record, expected_version=initial_version)
                initial_version = record.version
                # Advance to closure eligible
                record.transition_to(
                    IncidentLifecycleState.CLOSURE_ELIGIBLE,
                    actor=actor,
                    reason="All remediation and verification criteria satisfied.",
                )
            elif plan.verification_status == OutcomeVerificationStatus.VERIFIED_FAILURE.value:
                record.transition_to(
                    IncidentLifecycleState.VERIFIED_FAILURE,
                    actor=actor,
                    reason="Observed telemetry violates postconditions.",
                )
            elif plan.verification_status in [
                OutcomeVerificationStatus.UNKNOWN_OUTCOME.value,
                OutcomeVerificationStatus.STALE_EVIDENCE.value,
            ]:
                record.transition_to(
                    IncidentLifecycleState.UNKNOWN_OUTCOME,
                    actor=actor,
                    reason="Verification outcome unknown due to missing or stale telemetry.",
                )

            self._repo.save(record, expected_version=initial_version)
            await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        # -------------------------------------------------------------------
        # Action: HANDLE_RECOVERY
        # -------------------------------------------------------------------
        if decision.selected_action == NextActionType.HANDLE_RECOVERY:
            if record.can_transition_to(IncidentLifecycleState.RECOVERY_REQUIRED):
                record.transition_to(
                    IncidentLifecycleState.RECOVERY_REQUIRED,
                    actor=actor,
                    reason=decision.reason,
                )
                self._repo.save(record, expected_version=initial_version)
                await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        # -------------------------------------------------------------------
        # Action: PREPARE_CLOSURE
        # -------------------------------------------------------------------
        if decision.selected_action == NextActionType.PREPARE_CLOSURE:
            if record.state == IncidentLifecycleState.OUTCOME_VERIFICATION and record.can_transition_to(IncidentLifecycleState.VERIFIED_SUCCESS):
                record.transition_to(
                    IncidentLifecycleState.VERIFIED_SUCCESS,
                    actor=actor,
                    reason="Verification confirms all postconditions satisfied.",
                )
                self._repo.save(record, expected_version=initial_version)
                initial_version = record.version
            if record.can_transition_to(IncidentLifecycleState.CLOSURE_ELIGIBLE):
                record.transition_to(
                    IncidentLifecycleState.CLOSURE_ELIGIBLE,
                    actor=actor,
                    reason=decision.reason,
                )
                self._repo.save(record, expected_version=initial_version)
            await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        # -------------------------------------------------------------------
        # Action: INVESTIGATE_SIGNAL
        # -------------------------------------------------------------------
        if decision.selected_action == NextActionType.INVESTIGATE_SIGNAL:
            if decision.target_state and record.can_transition_to(decision.target_state):
                record.transition_to(
                    decision.target_state,
                    actor=actor,
                    reason=decision.reason,
                )
                self._repo.save(record, expected_version=initial_version)
            await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        # -------------------------------------------------------------------
        # Action: CLOSE_INCIDENT
        # -------------------------------------------------------------------
        if decision.selected_action == NextActionType.CLOSE_INCIDENT:
            return await self.close_incident(
                tenant_id=tenant_id,
                incident_id=incident_id,
                actor=actor,
                caller_role=caller_role,
                reason="Automatic closure upon verified outcome completion.",
            )

        return record

    # -----------------------------------------------------------------------
    # 4. Governed Action Approval
    # -----------------------------------------------------------------------
    def approve_plan_action(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        action_id: str,
        actor: str,
        caller_role: str = "admin",
    ) -> IncidentLifecycleRecord:
        """
        Records human approval for an action within the incident's remediation plan.
        If all actions become approved, transitions the lifecycle from APPROVAL_REQUIRED to APPROVED.
        """
        self._check_role(caller_role, required_roles=("admin", "operator"))

        record = self._repo.get(tenant_id=tenant_id, incident_id=incident_id)
        if record is None:
            raise KeyError(f"Incident lifecycle '{incident_id}' not found for tenant '{tenant_id}'.")

        initial_version = record.version

        if record.state in [IncidentLifecycleState.CLOSED, IncidentLifecycleState.EXECUTING]:
            raise ValueError(f"Cannot approve action in lifecycle state '{record.state}'.")

        if not record.plan_id or not self._remediation_svc:
            raise ValueError("Plan not established on lifecycle record.")

        plan = self._remediation_svc.get_plan(record.plan_id, tenant_id=tenant_id)
        if not plan:
            raise KeyError(f"Plan '{record.plan_id}' not found.")

        target_act = next((a for a in plan.actions if a.action_id == action_id), None)
        if not target_act:
            raise KeyError(f"Action '{action_id}' not found in plan '{plan.plan_id}'.")

        # Idempotency check: if action already approved with valid signature, return cleanly
        if (
            target_act.approval_status == "APPROVED"
            and target_act.approval_signature is not None
            and target_act.approval_signature == target_act.calculate_signature()
        ):
            logger.info("Action '%s' on incident '%s' already approved; idempotent return.", action_id, incident_id)
            return record

        target_act.approval_status = "APPROVED"
        target_act.approved_by = actor
        target_act.status = PlanActionStatus.VALIDATED
        target_act.approval_signature = target_act.calculate_signature()
        plan.material_content_signature = plan.calculate_content_signature()

        unapproved = [a for a in plan.actions if a.requires_approval and a.approval_status != "APPROVED"]
        if not unapproved and record.state == IncidentLifecycleState.APPROVAL_REQUIRED:
            record.transition_to(
                IncidentLifecycleState.APPROVED,
                actor=actor,
                reason=f"All required actions approved by '{actor}'.",
            )
            self._repo.save(record, expected_version=initial_version)
        else:
            record.updated_at = datetime.now(timezone.utc)
            self._repo.save(record, expected_version=initial_version)

        logger.info("Approved action '%s' on incident '%s' by '%s'", action_id, incident_id, actor)
        return record

    # -----------------------------------------------------------------------
    # 4b. Reconcile Interrupted or Uncertain Execution
    # -----------------------------------------------------------------------
    async def reconcile_incident_execution(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        actor: str = "operator",
        caller_role: str = "operator",
    ) -> IncidentLifecycleRecord:
        """
        Reconciles an incident whose execution was interrupted by process restart or failure.
        Inspects persisted plan and action records, queries external execution state without
        blind redispatch, and advances the lifecycle record to the deterministic next state.
        """
        self._check_role(caller_role, required_roles=("operator", "admin"))

        record = self._repo.get(tenant_id=tenant_id, incident_id=incident_id)
        if record is None:
            raise KeyError(f"Incident lifecycle '{incident_id}' not found for tenant '{tenant_id}'.")

        if record.tenant_id != tenant_id:
            raise TenantMismatchError(f"Incident tenant '{record.tenant_id}' does not match '{tenant_id}'.")

        if record.state == IncidentLifecycleState.CLOSED:
            return record

        initial_version = record.version

        if not record.plan_id or not self._remediation_svc:
            if record.state == IncidentLifecycleState.EXECUTING:
                record.transition_to(
                    IncidentLifecycleState.UNKNOWN_OUTCOME,
                    actor=actor,
                    reason="Execution reconciliation: no remediation plan or service found.",
                )
                self._repo.save(record, expected_version=initial_version)
            await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        plan = self._remediation_svc.get_plan(record.plan_id, tenant_id=tenant_id)
        if not plan:
            if record.state == IncidentLifecycleState.EXECUTING:
                record.transition_to(
                    IncidentLifecycleState.UNKNOWN_OUTCOME,
                    actor=actor,
                    reason=f"Execution reconciliation: plan '{record.plan_id}' not found.",
                )
                self._repo.save(record, expected_version=initial_version)
            await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
            return record

        if plan.tenant_id != tenant_id:
            raise TenantMismatchError(f"Plan tenant '{plan.tenant_id}' does not match incident tenant '{tenant_id}'.")

        # Check if telemetry provider is unavailable / outage
        telemetry_outage = False
        telemetry_err_msg = ""
        stale_telemetry = False

        # Attempt to probe fresh host observation if observation service is available
        obs: HostObservation | None = None
        if self._obs_svc and record.host_id:
            try:
                maybe_coro = self._obs_svc.probe_host(tenant_id=tenant_id, host_id=record.host_id)
                if inspect.isawaitable(maybe_coro):
                    obs = await maybe_coro
                else:
                    obs = maybe_coro

                if obs is not None and not isinstance(obs, HostObservation):
                    obs = None

                if obs is not None:
                    # Distinguish provider failure/outage
                    if (
                        getattr(obs, "error_category", None) in [
                            ObservationErrorCategory.PROVIDER_UNAVAILABLE,
                            ObservationErrorCategory.TIMEOUT,
                            ObservationErrorCategory.COLLECTION_FAILED,
                        ]
                        or obs.overall_status == ObservationStatus.FAILED
                    ):
                        telemetry_outage = True
                        telemetry_err_msg = getattr(obs, "error_message", None) or str(obs.error_category or "Telemetry provider unavailable")
                    elif not obs.is_fresh or obs.overall_status == ObservationStatus.STALE:
                        stale_telemetry = True
            except Exception as p_err:
                logger.warning("Telemetry probe error during reconciliation: %s", p_err)
                telemetry_outage = True
                telemetry_err_msg = str(p_err)

        # Attempt outcome reconciliation on uncertain executions
        exec_ctrl = None
        if hasattr(self._remediation_svc, "_m1_service"):
            exec_ctrl = getattr(self._remediation_svc._m1_service, "_execution_controller", None)

        any_uncertain = False
        any_failed = False
        all_completed = True

        for act in plan.actions:
            if act.status == PlanActionStatus.COMPLETED:
                continue

            if act.status == PlanActionStatus.COMPENSATED:
                continue

            if act.status in [PlanActionStatus.EXECUTING, PlanActionStatus.UNCERTAIN]:
                reconciled = False
                act_type = getattr(act.action, "action_type", None) or getattr(act, "action_type", None)
                svc_name = (
                    getattr(act.action, "service_name", None)
                    or (act.parameters.get("service_name") if hasattr(act, "parameters") and act.parameters else None)
                    or (act.parameters.get("unit") if hasattr(act, "parameters") and act.parameters else None)
                )
                host_id = (
                    getattr(act.action, "host_id", None)
                    or (act.parameters.get("host_id") if hasattr(act, "parameters") and act.parameters else None)
                    or record.host_id
                )

                # 1. Primary evaluation: Authoritative HostObservation from observation service
                if obs is not None and isinstance(obs, HostObservation) and not telemetry_outage and not stale_telemetry:
                    if obs.reachability == HostReachability.REACHABLE and svc_name in obs.services:
                        svc_obs = obs.services[svc_name]
                        obs_state = (
                            svc_obs.state.value
                            if hasattr(svc_obs.state, "value") and isinstance(svc_obs.state.value, str)
                            else str(svc_obs.state).lower()
                        )

                        if act_type == ActionType.HOST_SERVICE_START:
                            if obs_state in ("active", "running"):
                                act.status = PlanActionStatus.COMPLETED
                                act.outcome_verification = OutcomeVerificationResult(
                                    action_id=act.action_id,
                                    status=OutcomeVerificationStatus.VERIFIED_SUCCESS,
                                    target_host_id=str(host_id),
                                    target_resource=str(svc_name),
                                    expected_postconditions=[f"service:{svc_name}:state==active"],
                                    observed_state={"service_state": obs_state},
                                    is_simulated=obs.is_simulated,
                                    message=f"Fresh observation confirms service '{svc_name}' is active.",
                                )
                                reconciled = True
                        elif act_type == ActionType.HOST_SERVICE_STOP:
                            if obs_state in ("inactive", "stopped"):
                                act.status = PlanActionStatus.COMPLETED
                                act.outcome_verification = OutcomeVerificationResult(
                                    action_id=act.action_id,
                                    status=OutcomeVerificationStatus.VERIFIED_SUCCESS,
                                    target_host_id=str(host_id),
                                    target_resource=str(svc_name),
                                    expected_postconditions=[f"service:{svc_name}:state==inactive"],
                                    observed_state={"service_state": obs_state},
                                    is_simulated=obs.is_simulated,
                                    message=f"Fresh observation confirms service '{svc_name}' is inactive.",
                                )
                                reconciled = True
                            # If obs_state in ("active", "running"), service remains active: must NOT mark completed!
                        elif act_type == ActionType.HOST_SERVICE_RESTART:
                            # An active service alone must not prove that a restart occurred.
                            # Require evidence sufficient under the contract to establish restart happened.
                            act_start = getattr(act, "updated_at", None) or plan.created_at or record.created_at
                            if (
                                svc_obs.last_changed_at is not None
                                and act_start is not None
                                and svc_obs.last_changed_at >= act_start
                                and obs_state in ("active", "running")
                            ):
                                act.status = PlanActionStatus.COMPLETED
                                act.outcome_verification = OutcomeVerificationResult(
                                    action_id=act.action_id,
                                    status=OutcomeVerificationStatus.VERIFIED_SUCCESS,
                                    target_host_id=str(host_id),
                                    target_resource=str(svc_name),
                                    expected_postconditions=[f"service:{svc_name}:state==active", "service:restarted"],
                                    observed_state={"service_state": obs_state, "last_changed_at": svc_obs.last_changed_at.isoformat()},
                                    is_simulated=obs.is_simulated,
                                    message=f"Observation confirms service '{svc_name}' restarted at {svc_obs.last_changed_at}.",
                                )
                                reconciled = True

                # 2. Secondary evaluation: transport adapter (if obs was not available or didn't reconcile)
                if not reconciled and not telemetry_outage and not stale_telemetry:
                    if exec_ctrl and hasattr(exec_ctrl, "_host_dispatcher"):
                        try:
                            host_disp = getattr(exec_ctrl, "_host_dispatcher", None)
                            if host_disp and hasattr(host_disp, "_transport_adapter"):
                                adapter = host_disp._transport_adapter
                                is_sim_adapter = getattr(adapter, "is_simulated", True)
                                allow_sim = getattr(exec_ctrl, "_allow_simulated_host_execution", True)

                                # Evidence from simulated adapter must not be represented as proof of actual external infrastructure state
                                if not allow_sim and is_sim_adapter:
                                    logger.warning("Simulated adapter evidence cannot establish real host execution state.")
                                else:
                                    curr = None
                                    if hasattr(adapter, "_service_states"):
                                        states = adapter._service_states
                                        if isinstance(states, dict):
                                            curr = states.get((host_id, svc_name)) or states.get(host_id, {}).get(svc_name)

                                    if curr is not None:
                                        if hasattr(curr, "active_state") and isinstance(curr.active_state, str):
                                            curr_str = curr.active_state.lower()
                                        elif hasattr(curr, "value") and isinstance(curr.value, str):
                                            curr_str = curr.value.lower()
                                        else:
                                            curr_str = str(getattr(curr, "value", curr)).lower()

                                        if act_type == ActionType.HOST_SERVICE_START:
                                            if curr_str in ("active", "running"):
                                                act.status = PlanActionStatus.COMPLETED
                                                act.outcome_verification = OutcomeVerificationResult(
                                                    action_id=act.action_id,
                                                    status=OutcomeVerificationStatus.VERIFIED_SUCCESS,
                                                    target_host_id=str(host_id),
                                                    target_resource=str(svc_name),
                                                    expected_postconditions=[f"service:{svc_name}:state==active"],
                                                    observed_state={"service_state": curr_str},
                                                    is_simulated=is_sim_adapter,
                                                    message=f"Transport inspection confirms service '{svc_name}' is active.",
                                                )
                                                reconciled = True
                                        elif act_type == ActionType.HOST_SERVICE_STOP:
                                            if curr_str in ("inactive", "stopped"):
                                                act.status = PlanActionStatus.COMPLETED
                                                act.outcome_verification = OutcomeVerificationResult(
                                                    action_id=act.action_id,
                                                    status=OutcomeVerificationStatus.VERIFIED_SUCCESS,
                                                    target_host_id=str(host_id),
                                                    target_resource=str(svc_name),
                                                    expected_postconditions=[f"service:{svc_name}:state==inactive"],
                                                    observed_state={"service_state": curr_str},
                                                    is_simulated=is_sim_adapter,
                                                    message=f"Transport inspection confirms service '{svc_name}' is inactive.",
                                                )
                                                reconciled = True
                                            # If curr_str == "active", remains active: must NOT mark completed!
                                        elif act_type == ActionType.HOST_SERVICE_RESTART:
                                            # An active service alone must not prove that a restart occurred.
                                            restart_ts = getattr(curr, "last_changed_at", None) or getattr(curr, "restart_timestamp", None)
                                            act_start = getattr(act, "updated_at", None) or plan.created_at or record.created_at
                                            if restart_ts is not None and (act_start is None or restart_ts >= act_start) and curr_str in ("active", "running"):
                                                act.status = PlanActionStatus.COMPLETED
                                                act.outcome_verification = OutcomeVerificationResult(
                                                    action_id=act.action_id,
                                                    status=OutcomeVerificationStatus.VERIFIED_SUCCESS,
                                                    target_host_id=str(host_id),
                                                    target_resource=str(svc_name),
                                                    expected_postconditions=[f"service:{svc_name}:state==active", "service:restarted"],
                                                    observed_state={"service_state": curr_str, "last_changed_at": str(restart_ts)},
                                                    is_simulated=is_sim_adapter,
                                                    message=f"Transport inspection confirms service '{svc_name}' restarted at {restart_ts}.",
                                                )
                                                reconciled = True
                                            # Active alone without restart timestamp cannot establish restart.
                        except Exception as rec_err:
                            logger.warning("Error during transport outcome reconciliation: %s", rec_err)

                if not reconciled:
                    # Mark as UNCERTAIN to prevent blind redispatch
                    act.status = PlanActionStatus.UNCERTAIN
                    any_uncertain = True
                    all_completed = False
            elif act.status in [PlanActionStatus.FAILED, PlanActionStatus.COMPENSATION_FAILED]:
                any_failed = True
                all_completed = False
            else:
                all_completed = False

        # Determine target lifecycle state based on reconciled plan and telemetry status
        if telemetry_outage:
            if record.can_transition_to(IncidentLifecycleState.UNKNOWN_OUTCOME):
                record.transition_to(
                    IncidentLifecycleState.UNKNOWN_OUTCOME,
                    actor=actor,
                    reason=f"Execution reconciliation: telemetry provider outage ({telemetry_err_msg}); awaiting telemetry restoration.",
                )
            else:
                record.transition_history.append(
                    IncidentLifecycleTransition(
                        from_state=record.state,
                        to_state=record.state,
                        actor=actor,
                        reason=f"Execution reconciliation: telemetry provider outage ({telemetry_err_msg}); awaiting telemetry restoration.",
                        trigger="reconcile_incident_execution",
                    )
                )
        elif all_completed or plan.status in [RemediationPlanStatus.COMPLETED, RemediationPlanStatus.AWAITING_VERIFICATION]:
            plan.status = RemediationPlanStatus.AWAITING_VERIFICATION
            if record.can_transition_to(IncidentLifecycleState.OUTCOME_VERIFICATION):
                record.transition_to(
                    IncidentLifecycleState.OUTCOME_VERIFICATION,
                    actor=actor,
                    reason="Execution reconciliation: all actions completed or verified. Proceeding to outcome verification.",
                )
        elif any_uncertain:
            if record.can_transition_to(IncidentLifecycleState.UNKNOWN_OUTCOME):
                record.transition_to(
                    IncidentLifecycleState.UNKNOWN_OUTCOME,
                    actor=actor,
                    reason="Execution reconciliation: uncertain action side-effects detected; manual inspection required before retry.",
                )
        elif any_failed:
            if record.can_transition_to(IncidentLifecycleState.RECOVERY_REQUIRED):
                record.transition_to(
                    IncidentLifecycleState.RECOVERY_REQUIRED,
                    actor=actor,
                    reason="Execution reconciliation: failed actions detected; recovery required.",
                )
            elif record.can_transition_to(IncidentLifecycleState.VERIFIED_FAILURE):
                record.transition_to(
                    IncidentLifecycleState.VERIFIED_FAILURE,
                    actor=actor,
                    reason="Execution reconciliation: plan failed.",
                )
        elif record.state == IncidentLifecycleState.EXECUTING:
            record.transition_to(
                IncidentLifecycleState.UNKNOWN_OUTCOME,
                actor=actor,
                reason="Execution reconciliation: interrupted while executing; outcome reconciliation required.",
            )

        self._repo.save(record, expected_version=initial_version)
        await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record, observation=obs)
        return record

    # -----------------------------------------------------------------------
    # 5. Incident Closure & Organizational Memory
    # -----------------------------------------------------------------------
    async def close_incident(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        actor: str,
        caller_role: str = "operator",
        reason: str = "Incident resolved and verified.",
        lessons_learned: list[str] | None = None,
    ) -> IncidentLifecycleRecord:
        """
        Validates closure eligibility and transitions incident to CLOSED.
        Guarantees that unknown outcomes or unresolved recovery block closure.
        Synthesizes organizational memory and emits audit lineage.
        """
        if not actor or not actor.strip():
            raise ValueError("Authorized actor is required for incident closure.")

        self._check_role(caller_role, required_roles=("operator", "admin"))

        record = self._repo.get(tenant_id=tenant_id, incident_id=incident_id)
        if record is None:
            raise KeyError(f"Incident lifecycle '{incident_id}' not found for tenant '{tenant_id}'.")

        # Idempotency: already closed incident returns immediately without duplicate learning
        if record.state == IncidentLifecycleState.CLOSED:
            return record

        initial_version = record.version

        # -------------------------------------------------------------------
        # Strict Closure Invariants
        # -------------------------------------------------------------------
        if record.state in [
            IncidentLifecycleState.UNKNOWN_OUTCOME,
            IncidentLifecycleState.RECOVERY_REQUIRED,
            IncidentLifecycleState.VERIFIED_FAILURE,
            IncidentLifecycleState.APPROVAL_REQUIRED,
            IncidentLifecycleState.EXECUTING,
        ]:
            raise IncidentClosureIneligibleError(
                f"Incident '{incident_id}' cannot be closed in state '{record.state}'. "
                f"All postconditions must be verified and recovery resolved."
            )

        # Check active recovery observation if recovery repo is available
        recovery_repo = self._recovery_repo
        if recovery_repo is None and self._remediation_svc and hasattr(self._remediation_svc, "_self_healing_service"):
            sh = getattr(self._remediation_svc, "_self_healing_service", None)
            if sh and hasattr(sh, "_recovery_repo"):
                recovery_repo = sh._recovery_repo

        if recovery_repo:
            try:
                rec_obs = recovery_repo.get_by_incident_id(incident_id, tenant_id=tenant_id)
                if rec_obs and rec_obs.status in (
                    RecoveryStatus.OBSERVING,
                    RecoveryStatus.RECOVERING,
                    RecoveryStatus.STILL_FAILING,
                    RecoveryStatus.RECURRENCE_DETECTED,
                    RecoveryStatus.INSUFFICIENT_EVIDENCE,
                    RecoveryStatus.ESCALATED,
                ):
                    raise IncidentClosureIneligibleError(
                        f"Incident '{incident_id}' cannot be closed: active or unresolved recovery observation exists in status '{rec_obs.status}'."
                    )
            except IncidentClosureIneligibleError:
                raise
            except Exception as r_err:
                logger.warning("Could not check recovery repository during closure check: %s", r_err)

        plan = None
        verified_postconditions: list[str] = []
        if record.plan_id and self._remediation_svc:
            plan = self._remediation_svc.get_plan(record.plan_id, tenant_id=tenant_id)
            if plan:
                if plan.status in [
                    RemediationPlanStatus.EXECUTING,
                    RemediationPlanStatus.RECOVERY_REQUIRED,
                    RemediationPlanStatus.AWAITING_APPROVAL,
                    RemediationPlanStatus.AWAITING_VERIFICATION,
                ]:
                    raise IncidentClosureIneligibleError(
                        f"Incident '{incident_id}' cannot be closed: plan '{plan.plan_id}' is in state '{plan.status}'."
                    )
                if any(
                    a.status in [
                        PlanActionStatus.COMPENSATION_FAILED,
                        PlanActionStatus.FAILED,
                        PlanActionStatus.EXECUTING,
                        PlanActionStatus.UNCERTAIN,
                        PlanActionStatus.BLOCKED,
                    ]
                    for a in plan.actions
                ):
                    raise IncidentClosureIneligibleError(
                        f"Incident '{incident_id}' cannot be closed: unresolved recovery or failed actions exist in plan '{plan.plan_id}'."
                    )
                if (
                    any(a.approval_status in ["REJECTED", "AWAITING_APPROVAL"] for a in plan.actions)
                    and plan.status != RemediationPlanStatus.REJECTED
                ):
                    raise IncidentClosureIneligibleError(
                        f"Incident '{incident_id}' cannot be closed: plan '{plan.plan_id}' has pending or rejected action approvals."
                    )

        # Enforce authoritative closure path through CLOSURE_ELIGIBLE
        if record.state == IncidentLifecycleState.VERIFIED_SUCCESS:
            if plan:
                if plan.verification_status != OutcomeVerificationStatus.VERIFIED_SUCCESS.value:
                    raise IncidentClosureIneligibleError(
                        f"Remediation plan '{plan.plan_id}' verification status is "
                        f"'{plan.verification_status}'; verified success required for closure."
                    )
                for act in plan.actions:
                    verified_postconditions.extend(act.expected_postconditions)
            record.transition_to(
                IncidentLifecycleState.CLOSURE_ELIGIBLE,
                actor=actor,
                reason="Advancing verified success to closure eligible.",
            )
        elif record.state == IncidentLifecycleState.CLOSURE_ELIGIBLE:
            if plan and not plan.is_investigation_plan and plan.status != RemediationPlanStatus.REJECTED:
                if plan.verification_status != OutcomeVerificationStatus.VERIFIED_SUCCESS.value:
                    raise IncidentClosureIneligibleError(
                        f"Remediation plan '{plan.plan_id}' verification status is "
                        f"'{plan.verification_status}'; verified success required for closure."
                    )
                for act in plan.actions:
                    verified_postconditions.extend(act.expected_postconditions)
        elif record.state == IncidentLifecycleState.REJECTED:
            if not plan or plan.status != RemediationPlanStatus.REJECTED:
                raise IncidentClosureIneligibleError(
                    f"Incident '{incident_id}' in state 'rejected' requires an explicitly rejected plan to close."
                )
            record.transition_to(
                IncidentLifecycleState.CLOSURE_ELIGIBLE,
                actor=actor,
                reason=f"Plan '{plan.plan_id}' was explicitly rejected; transitioning through closure eligible.",
            )
        elif record.state == IncidentLifecycleState.INVESTIGATION_REQUIRED:
            if not plan or not plan.is_investigation_plan:
                raise IncidentClosureIneligibleError(
                    f"Incident '{incident_id}' in state 'investigation_required' cannot be closed without a completed investigation plan."
                )
            record.transition_to(
                IncidentLifecycleState.CLOSURE_ELIGIBLE,
                actor=actor,
                reason=f"Investigation plan '{plan.plan_id}' completed; transitioning through closure eligible.",
            )
        else:
            raise IncidentClosureIneligibleError(
                f"Incident '{incident_id}' in state '{record.state}' is not closure eligible."
            )

        now = datetime.now(timezone.utc)
        closure_summary = IncidentClosureSummary(
            closed_by=actor,
            closed_at=now,
            reason=reason,
            verified_postconditions=verified_postconditions,
            remediation_plan_id=record.plan_id,
            analysis_id=record.analysis_id,
            lessons_learned=lessons_learned or [],
            evidence_summary={
                "incident_id": incident_id,
                "host_id": record.host_id,
                "postconditions_count": len(verified_postconditions),
            },
        )
        record.closure_summary = closure_summary

        # Authoritative transition from CLOSURE_ELIGIBLE to CLOSED
        record.transition_to(
            IncidentLifecycleState.CLOSED,
            actor=actor,
            reason=reason,
            details=closure_summary.model_dump(mode="json"),
        )

        # -------------------------------------------------------------------
        # Organizational Memory Finalization
        # -------------------------------------------------------------------
        if self._learning_svc:
            try:
                # Build domain Incident entity for organizational memory
                incident_entity = Incident(
                    incident_id=incident_id,
                    tenant_id=tenant_id,
                    status=IncidentStatus.RESOLVED,
                    severity=getattr(plan, "metadata", {}).get("severity", "error"),
                    title=f"Host Incident on {record.host_id or 'unknown'}",
                    summary=reason,
                    started_at=record.created_at,
                    last_observed_at=now,
                    resolved_at=now,
                    dedup_key=f"inc-dedup:{tenant_id}:{incident_id}",
                    metadata=record.metadata,
                )
                self._learning_svc.finalize_learning_record(
                    incident=incident_entity,
                    lessons_learned=lessons_learned or [f"Resolution verified via postconditions: {verified_postconditions}"],
                    prevention_recommendations=["Maintain proactive telemetry probes."],
                )
            except Exception as l_exc:
                logger.warning("Organizational memory learning finalization warning: %s", l_exc)

        self._repo.save(record, expected_version=initial_version)
        await self.evaluate_decision(tenant_id=tenant_id, incident_id=incident_id, record=record)
        logger.info("Successfully closed incident '%s' under tenant '%s'", incident_id, tenant_id)
        return record

    # -----------------------------------------------------------------------
    # Helper: Authorization Check
    # -----------------------------------------------------------------------
    def _check_role(self, caller_role: str, required_roles: tuple[str, ...]) -> None:
        if caller_role not in required_roles:
            raise UnauthorizedWorkflowActionError(
                f"Role '{caller_role}' is not authorized. Required: {required_roles}."
            )

    # -----------------------------------------------------------------------
    # Helper: Audit Logger
    # -----------------------------------------------------------------------
    def _audit_transition(
        self,
        record: IncidentLifecycleRecord,
        *,
        from_state: IncidentLifecycleState,
        to_state: IncidentLifecycleState,
        actor: str,
        reason: str,
    ) -> None:
        logger.info(
            "INCIDENT_LIFECYCLE_AUDIT: tenant=%s incident=%s from=%s to=%s actor=%s reason=%s",
            record.tenant_id,
            record.incident_id,
            from_state.value,
            to_state.value,
            actor,
            reason,
        )
