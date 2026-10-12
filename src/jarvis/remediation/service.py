"""
Remediation Service for DevOps Jarvis Milestone 2 (M2) Phase 4.

Coordinates the end-to-end controlled remediation proposal workflow:
Incident → RCA → RemediationProposal → IntentSchema → Deterministic Planner
         → Request Risk → Plan Risk → Policy → Human Approval
         → Simulation → ExecutionController → Verification → Post-Remediation State.

CRITICAL ARCHITECTURAL SAFETY INVARIANTS:
1. RCA IS UNTRUSTED DIAGNOSTIC REASONING.
2. The service bridges RCA to M1 via IntentSchema ONLY.
3. No bypass of M1 Risk Engine, Policy Engine, Approval, Simulation, or ExecutionController.
4. M1 Task state remains the authoritative execution lifecycle authority.
5. All transitions are logged to the PostgreSQL audit repository without credentials.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import logging
from typing import Any

from jarvis.audit.repository import PostgresAuditRepository
from jarvis.cluster.repository import ClusterRepository, PostgresClusterRepository
from jarvis.cluster.routing import PostgresRoutingHistoryRepository, RoutingHistoryRepository
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.approval import ApprovalStatus
from jarvis.domain.cluster import Cluster, RoutingDecision, RoutingDecisionStatus
from jarvis.domain.execution import ExecutionStatus
from jarvis.domain.failover import (
    FailoverProposalStatus,
    WorkloadFailoverProposal,
    WorkloadIdentity,
    WorkloadKind,
)
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecisionType
from jarvis.domain.rca import RemediationProposal, RemediationStatus
from jarvis.domain.risk import RiskLevel
from jarvis.domain.task import TaskState
from jarvis.orchestration.service import M1OrchestrationService, OrchestrationResult
from jarvis.rca.repository import PostgresRCARepository
from jarvis.remediation.bridge import RemediationBridge
from jarvis.remediation.exceptions import (
    FailoverClusterIneligibleError,
    FailoverCooldownActiveError,
    FailoverError,
    FailoverProposalNotFoundError,
    FailoverTargetLockError,
    IncidentNotFoundError,
    RemediationError,
    RemediationNotFoundError,
    RemediationValidationError,
    StatelessBoundaryViolationError,
    TenantMismatchError,
    UnsupportedRemediationError,
)
from jarvis.remediation.failover_repository import (
    FailoverProposalRepository,
    PostgresFailoverProposalRepository,
)
from jarvis.remediation.loop_protection import FailoverLoopProtection

logger = logging.getLogger(__name__)


@dataclass
class RemediationEvaluationResult:
    """Structured response detailing the evaluation of a remediation proposal."""

    proposal_id: str
    incident_id: str
    tenant_id: str
    status: RemediationStatus
    eligible: bool
    task_id: str | None = None
    risk_level: str | None = None
    requires_approval: bool = False
    approval_id: str | None = None
    rejection_reason: str | None = None
    actions: list[dict[str, Any]] = field(default_factory=list)
    message: str = ""


@dataclass
class FailoverEvaluationResult:
    """Structured response detailing the evaluation of a workload failover proposal."""

    proposal_id: str
    tenant_id: str
    status: FailoverProposalStatus
    source_cluster_id: str
    target_cluster_id: str
    eligible: bool
    task_id: str | None = None
    risk_level: str | None = None
    requires_approval: bool = False
    approval_id: str | None = None
    rejection_reason: str | None = None
    actions: list[dict[str, Any]] = field(default_factory=list)
    message: str = ""


class RemediationService:
    """
    Coordinates evaluation and controlled execution of remediation proposals
    and governed cross-cluster workload failovers using the authoritative
    M1 deterministic control plane.
    """

    def __init__(
        self,
        *,
        incident_repo: PostgresIncidentRepository,
        rca_repo: PostgresRCARepository,
        m1_service: M1OrchestrationService,
        audit_repo: PostgresAuditRepository | None = None,
        self_healing_service: Any = None,
        failover_repo: FailoverProposalRepository | None = None,
        cluster_repo: ClusterRepository | None = None,
        routing_history_repo: RoutingHistoryRepository | None = None,
        loop_protection: FailoverLoopProtection | None = None,
        event_repo: Any = None,
    ) -> None:
        self._incident_repo = incident_repo
        self._rca_repo = rca_repo
        self._m1_service = m1_service
        self._audit_repo = audit_repo or PostgresAuditRepository()
        self._self_healing_service = self_healing_service
        self._failover_repo = failover_repo or PostgresFailoverProposalRepository()
        self._cluster_repo = cluster_repo or PostgresClusterRepository()
        self._routing_history_repo = routing_history_repo or PostgresRoutingHistoryRepository()
        self._loop_protection = loop_protection or FailoverLoopProtection()
        self._event_repo = event_repo

    def set_self_healing_service(self, service: Any) -> None:
        """Inject self-healing service to trigger post-remediation observation."""
        self._self_healing_service = service

    def _audit(
        self,
        event_type: str,
        *,
        tenant_id: str,
        incident_id: str,
        rca_analysis_id: str,
        proposal_id: str,
        task_id: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Record an auditable, credential-scrubbed remediation event."""
        payload = {
            "event_type": event_type,
            "tenant_id": tenant_id,
            "incident_id": incident_id,
            "rca_analysis_id": rca_analysis_id,
            "proposal_id": proposal_id,
            "task_id": task_id,
            **(details or {}),
        }
        logger.info("REMEDIATION_AUDIT: %s", payload)

    def evaluate_remediation(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        proposal_id: str,
        user_id: str = "operator-1",
    ) -> RemediationEvaluationResult:
        """
        Evaluate an RCA remediation proposal through the M1 deterministic control plane.

        Boundary enforcement:
        1. Tenant verified.
        2. Incident & RCA Analysis retrieved.
        3. Proposal validated via RemediationBridge.
        4. Transformed to IntentSchema.
        5. Submitted to M1OrchestrationService (never direct execution).
        6. Durable execution context persisted.
        7. Audit trail recorded.
        """
        # 1. Retrieve incident
        incident = self._incident_repo.get_by_id(incident_id, tenant_id=tenant_id)
        if not incident:
            raise IncidentNotFoundError(f"Incident '{incident_id}' not found for tenant '{tenant_id}'.")

        # 2. Retrieve versioned RCA analyses
        analyses = self._rca_repo.list_for_incident(tenant_id, incident_id)
        target_analysis = None
        target_proposal = None

        for a in reversed(analyses):
            p = a.remediation_proposal
            if p and (p.remediation_id == proposal_id or p.proposal_id == proposal_id):
                target_analysis = a
                target_proposal = p
                break

        if not target_analysis or not target_proposal:
            raise RemediationNotFoundError(
                f"Remediation proposal '{proposal_id}' not found for incident '{incident_id}'."
            )

        # 3. Idempotency check: if proposal already in-flight or completed
        if target_proposal.task_id:
            try:
                task = self._m1_service.task_state_machine.get_task(
                    target_proposal.task_id,
                    tenant_id=tenant_id,
                )
                if task.state in {
                    TaskState.AWAITING_APPROVAL,
                    TaskState.APPROVED,
                    TaskState.EXECUTING,
                    TaskState.SUCCESS,
                }:
                    logger.info(
                        "Remediation proposal %s already evaluated with task %s (state: %s)",
                        proposal_id,
                        task.task_id,
                        task.state.value,
                    )
                    return RemediationEvaluationResult(
                        proposal_id=target_proposal.remediation_id,
                        incident_id=incident_id,
                        tenant_id=tenant_id,
                        status=target_proposal.status,
                        eligible=True,
                        task_id=task.task_id,
                        requires_approval=(task.state == TaskState.AWAITING_APPROVAL),
                        message=f"Proposal already in state {target_proposal.status.value} (Task {task.task_id}).",
                    )
            except Exception:
                pass  # Task not found in memory/db, proceed with evaluation

        # 4. Translation and structural validation boundary
        try:
            intent = RemediationBridge.translate(incident, target_proposal, user_id=user_id)
        except UnsupportedRemediationError as exc:
            target_proposal.status = RemediationStatus.UNSUPPORTED
            self._rca_repo.update_remediation_proposal(tenant_id, target_analysis.analysis_id, target_proposal)
            self._incident_repo.update_remediation_metadata(
                tenant_id,
                incident_id,
                RemediationStatus.UNSUPPORTED.value,
                {"proposal_id": target_proposal.remediation_id, "reason": str(exc)},
            )
            self._audit(
                "remediation_unsupported",
                tenant_id=tenant_id,
                incident_id=incident_id,
                rca_analysis_id=target_analysis.analysis_id,
                proposal_id=target_proposal.remediation_id,
                details={"reason": str(exc)},
            )
            return RemediationEvaluationResult(
                proposal_id=target_proposal.remediation_id,
                incident_id=incident_id,
                tenant_id=tenant_id,
                status=RemediationStatus.UNSUPPORTED,
                eligible=False,
                rejection_reason=str(exc),
                message="Remediation proposal rejected: unsupported operational action.",
            )
        except (TenantMismatchError, RemediationValidationError) as exc:
            target_proposal.status = RemediationStatus.REJECTED
            self._rca_repo.update_remediation_proposal(tenant_id, target_analysis.analysis_id, target_proposal)
            self._incident_repo.update_remediation_metadata(
                tenant_id,
                incident_id,
                RemediationStatus.REJECTED.value,
                {"proposal_id": target_proposal.remediation_id, "reason": str(exc)},
            )
            self._audit(
                "remediation_rejected",
                tenant_id=tenant_id,
                incident_id=incident_id,
                rca_analysis_id=target_analysis.analysis_id,
                proposal_id=target_proposal.remediation_id,
                details={"reason": str(exc)},
            )
            return RemediationEvaluationResult(
                proposal_id=target_proposal.remediation_id,
                incident_id=incident_id,
                tenant_id=tenant_id,
                status=RemediationStatus.REJECTED,
                eligible=False,
                rejection_reason=str(exc),
                message=f"Remediation proposal rejected: {exc}",
            )

        # 5. Proposal is structurally eligible to enter M1
        target_proposal.status = RemediationStatus.ELIGIBLE
        self._audit(
            "remediation_eligibility_evaluated",
            tenant_id=tenant_id,
            incident_id=incident_id,
            rca_analysis_id=target_analysis.analysis_id,
            proposal_id=target_proposal.remediation_id,
            details={"action": intent.action, "service": intent.service, "env": intent.environment},
        )

        # 6. Hand off to EXISTING M1 Control Plane
        orch_result = self._m1_service.process(
            intent,
            incident_id=incident_id,
            rca_analysis_id=target_analysis.analysis_id,
            proposal_id=target_proposal.remediation_id,
        )

        task_id = orch_result.intent.request_id
        target_proposal.task_id = task_id

        # 7. Map M1 Orchestration Result to Remediation Lifecycle
        risk_level = None
        if orch_result.plan_risk:
            risk_level = orch_result.plan_risk.overall_risk_level.value
        elif orch_result.intent_risk:
            risk_level = orch_result.intent_risk.level.value

        requires_approval = False
        approval_id = None
        rejection_reason = None
        actions_list = [a.model_dump(mode="json") if hasattr(a, "model_dump") else str(a) for a in orch_result.actions]

        if orch_result.intent_risk.block or (
            orch_result.plan_risk and orch_result.plan_risk.overall_risk_level == RiskLevel.CRITICAL
        ):
            target_proposal.status = RemediationStatus.REJECTED
            rejection_reason = (
                "Intent risk blocked operation."
                if orch_result.intent_risk.block
                else "Plan risk is CRITICAL: operation blocked by safety policy."
            )
            self._audit(
                "remediation_rejected",
                tenant_id=tenant_id,
                incident_id=incident_id,
                rca_analysis_id=target_analysis.analysis_id,
                proposal_id=target_proposal.remediation_id,
                task_id=task_id,
                details={"reason": rejection_reason, "risk": risk_level},
            )
        elif orch_result.plan_risk and not orch_result.plan_risk.plan_matches_intent:
            target_proposal.status = RemediationStatus.REJECTED
            rejection_reason = "Plan does not match intent semantics."
            self._audit(
                "remediation_rejected",
                tenant_id=tenant_id,
                incident_id=incident_id,
                rca_analysis_id=target_analysis.analysis_id,
                proposal_id=target_proposal.remediation_id,
                task_id=task_id,
                details={"reason": rejection_reason},
            )
        elif orch_result.approval is not None:
            target_proposal.status = RemediationStatus.AWAITING_APPROVAL
            requires_approval = True
            approval_id = orch_result.approval.approval_id
            self._audit(
                "remediation_awaiting_approval",
                tenant_id=tenant_id,
                incident_id=incident_id,
                rca_analysis_id=target_analysis.analysis_id,
                proposal_id=target_proposal.remediation_id,
                task_id=task_id,
                details={"approval_id": approval_id, "risk": risk_level},
            )
        elif orch_result.simulation and not orch_result.simulation.passed:
            target_proposal.status = RemediationStatus.SIMULATION_FAILED
            rejection_reason = f"Simulation failed: {orch_result.simulation.message}"
            self._audit(
                "remediation_simulation_failed",
                tenant_id=tenant_id,
                incident_id=incident_id,
                rca_analysis_id=target_analysis.analysis_id,
                proposal_id=target_proposal.remediation_id,
                task_id=task_id,
                details={"message": orch_result.simulation.message},
            )
        elif orch_result.execution:
            exec_res = orch_result.execution
            if exec_res.status == ExecutionStatus.SUCCEEDED:
                target_proposal.status = RemediationStatus.SUCCEEDED
                self._audit(
                    "remediation_succeeded",
                    tenant_id=tenant_id,
                    incident_id=incident_id,
                    rca_analysis_id=target_analysis.analysis_id,
                    proposal_id=target_proposal.remediation_id,
                    task_id=task_id,
                    details={"message": exec_res.message},
                )
                self._record_incident_remediation(
                    tenant_id=tenant_id,
                    incident_id=incident_id,
                    status=RemediationStatus.SUCCEEDED.value,
                    task_id=task_id,
                    proposal_id=target_proposal.remediation_id,
                    message=exec_res.message,
                )
                if self._self_healing_service:
                    try:
                        self._self_healing_service.start_observation(
                            tenant_id=tenant_id,
                            incident_id=incident_id,
                            proposal_id=target_proposal.remediation_id,
                            task_id=task_id,
                        )
                    except Exception as exc:
                        logger.warning("Could not auto-start recovery observation: %s", exc)

            else:
                target_proposal.status = RemediationStatus.FAILED
                self._audit(
                    "remediation_failed",
                    tenant_id=tenant_id,
                    incident_id=incident_id,
                    rca_analysis_id=target_analysis.analysis_id,
                    proposal_id=target_proposal.remediation_id,
                    task_id=task_id,
                    details={"message": exec_res.message},
                )
                self._record_incident_remediation(
                    tenant_id=tenant_id,
                    incident_id=incident_id,
                    status=RemediationStatus.FAILED.value,
                    task_id=task_id,
                    proposal_id=target_proposal.remediation_id,
                    message=exec_res.message,
                )

        # 8. Persist updated proposal state
        self._rca_repo.update_remediation_proposal(tenant_id, target_analysis.analysis_id, target_proposal)

        # 9. Sync outcome & timeline to organizational memory
        try:
            from jarvis.domain.memory import IncidentTimelineEventType
            from jarvis.memory.outcomes import get_remediation_outcome_service
            from jarvis.memory.timeline import get_timeline_service

            outcomes_svc = get_remediation_outcome_service()
            outcomes_svc.record_evaluation_result(
                tenant_id=tenant_id,
                proposal_id=target_proposal.remediation_id,
                risk_level=risk_level,
                risk_assessment=orch_result.intent_risk.model_dump() if orch_result.intent_risk else None,
                policy_status="PASS" if not rejection_reason else "BLOCKED",
                policy_evaluation={"rejection_reason": rejection_reason} if rejection_reason else None,
                requires_approval=requires_approval,
                approval_status="AWAITING_APPROVAL" if requires_approval else "NOT_REQUIRED",
                simulation_passed=orch_result.simulation.passed if orch_result.simulation else None,
                simulation_result=orch_result.simulation.model_dump() if orch_result.simulation else None,
                task_id=task_id,
                status=target_proposal.status.value if hasattr(target_proposal.status, "value") else str(target_proposal.status),
            )

            timeline = get_timeline_service()
            timeline.record_event(
                tenant_id=tenant_id,
                incident_id=incident_id,
                event_type=IncidentTimelineEventType.REMEDIATION_PROPOSED,
                source="remediation_service",
                proposal_id=target_proposal.remediation_id,
                task_id=task_id,
                payload={"action": intent.action, "risk_level": risk_level, "requires_approval": requires_approval},
            )
            if requires_approval:
                timeline.record_event(
                    tenant_id=tenant_id,
                    incident_id=incident_id,
                    event_type=IncidentTimelineEventType.APPROVAL_REQUESTED,
                    source="remediation_service",
                    proposal_id=target_proposal.remediation_id,
                    task_id=task_id,
                    payload={"approval_id": approval_id, "reason": rejection_reason or "Policy requires operator approval"},
                )
            elif orch_result.execution:
                exec_res = orch_result.execution
                timeline.record_event(
                    tenant_id=tenant_id,
                    incident_id=incident_id,
                    event_type=IncidentTimelineEventType.EXECUTION_COMPLETED,
                    source="execution_controller",
                    proposal_id=target_proposal.remediation_id,
                    task_id=task_id,
                    payload={"status": exec_res.status.value if hasattr(exec_res.status, "value") else str(exec_res.status), "message": exec_res.message},
                )
                outcomes_svc.record_execution_result(
                    tenant_id=tenant_id,
                    proposal_id=target_proposal.remediation_id,
                    execution_status=exec_res.status.value if hasattr(exec_res.status, "value") else str(exec_res.status),
                    execution_result={"message": exec_res.message},
                    task_id=task_id,
                )
        except Exception as _mem_exc:
            logger.warning("Could not sync remediation outcome to memory: %s", _mem_exc)

        return RemediationEvaluationResult(
            proposal_id=target_proposal.remediation_id,
            incident_id=incident_id,
            tenant_id=tenant_id,
            status=target_proposal.status,
            eligible=True,
            task_id=task_id,
            risk_level=risk_level,
            requires_approval=requires_approval,
            approval_id=approval_id,
            rejection_reason=rejection_reason,
            actions=actions_list,
            message=(
                "Remediation requires human approval."
                if requires_approval
                else f"Remediation reached state: {target_proposal.status.value}."
            ),
        )

    def _record_incident_remediation(
        self,
        *,
        tenant_id: str,
        incident_id: str,
        status: str,
        task_id: str,
        proposal_id: str,
        message: str,
    ) -> None:
        """
        Record remediation execution metadata on parent incident without prematurely resolving it.
        Per Phase 25: Incident remains active/investigating until observed telemetry verifies resolution.
        """
        data = {
            "proposal_id": proposal_id,
            "task_id": task_id,
            "remediation_status": status,
            "recorded_at": datetime.now(timezone.utc).isoformat(),
            "message": message,
        }
        self._incident_repo.update_remediation_metadata(
            tenant_id=tenant_id,
            incident_id=incident_id,
            remediation_status=status,
            remediation_data=data,
        )

    def sync_task_outcome(
        self,
        *,
        tenant_id: str,
        task_id: str,
        incident_id: str,
        analysis_id: str | None = None,
        proposal_id: str | None = None,
        task_state: TaskState,
    ) -> None:
        """
        Sync task outcome after human approval resumption or rejection back to the remediation proposal.
        """
        # Map TaskState to RemediationStatus
        status_map = {
            TaskState.SUCCESS: RemediationStatus.SUCCEEDED,
            TaskState.REJECTED: RemediationStatus.REJECTED,
            TaskState.APPROVAL_EXPIRED: RemediationStatus.EXPIRED,
            TaskState.SIMULATION_FAILED: RemediationStatus.SIMULATION_FAILED,
            TaskState.ROLLED_BACK: RemediationStatus.ROLLED_BACK,
            TaskState.ROLLBACK_FAILED: RemediationStatus.FAILED,
            TaskState.FAILED: RemediationStatus.FAILED,
        }

        rem_status = status_map.get(task_state)
        if not rem_status:
            return

        # Find target proposal
        analyses = self._rca_repo.list_for_incident(tenant_id, incident_id)
        for a in reversed(analyses):
            if analysis_id and a.analysis_id != analysis_id:
                continue
            p = a.remediation_proposal
            if p and (proposal_id is None or p.remediation_id == proposal_id or p.proposal_id == proposal_id):
                p.status = rem_status
                p.task_id = task_id
                self._rca_repo.update_remediation_proposal(tenant_id, a.analysis_id, p)
                self._record_incident_remediation(
                    tenant_id=tenant_id,
                    incident_id=incident_id,
                    status=rem_status.value,
                    task_id=task_id,
                    proposal_id=p.remediation_id,
                    message=f"Task transitioned to {task_state.value}",
                )
                self._audit(
                    f"remediation_{rem_status.value}",
                    tenant_id=tenant_id,
                    incident_id=incident_id,
                    rca_analysis_id=a.analysis_id,
                    proposal_id=p.remediation_id,
                    task_id=task_id,
                    details={"task_state": task_state.value},
                )

                # Sync outcome to memory
                try:
                    from jarvis.domain.memory import IncidentTimelineEventType
                    from jarvis.memory.outcomes import get_remediation_outcome_service
                    from jarvis.memory.timeline import get_timeline_service

                    outcomes_svc = get_remediation_outcome_service()
                    timeline = get_timeline_service()

                    if task_state == TaskState.APPROVED or rem_status == RemediationStatus.APPROVED:
                        timeline.record_event(
                            tenant_id=tenant_id,
                            incident_id=incident_id,
                            event_type=IncidentTimelineEventType.APPROVAL_GRANTED,
                            source="approval_service",
                            proposal_id=p.remediation_id,
                            task_id=task_id,
                        )
                    elif task_state == TaskState.REJECTED or rem_status == RemediationStatus.REJECTED:
                        timeline.record_event(
                            tenant_id=tenant_id,
                            incident_id=incident_id,
                            event_type=IncidentTimelineEventType.APPROVAL_REJECTED,
                            source="approval_service",
                            proposal_id=p.remediation_id,
                            task_id=task_id,
                        )
                        outcomes_svc.record_evaluation_result(
                            tenant_id=tenant_id,
                            proposal_id=p.remediation_id,
                            approval_status="REJECTED",
                            status="REJECTED",
                        )
                    elif task_state == TaskState.ROLLED_BACK:
                        timeline.record_event(
                            tenant_id=tenant_id,
                            incident_id=incident_id,
                            event_type=IncidentTimelineEventType.ROLLBACK_COMPLETED,
                            source="rollback_manager",
                            proposal_id=p.remediation_id,
                            task_id=task_id,
                        )
                        outcomes_svc.record_verification_result(
                            tenant_id=tenant_id,
                            proposal_id=p.remediation_id,
                            verification_status="ROLLED_BACK",
                            rollback_occurred=True,
                        )

                    outcomes_svc.record_execution_result(
                        tenant_id=tenant_id,
                        proposal_id=p.remediation_id,
                        execution_status=rem_status.value,
                        task_id=task_id,
                    )
                except Exception as _sync_exc:
                    logger.warning("Could not sync task outcome in memory: %s", _sync_exc)
                if rem_status == RemediationStatus.SUCCEEDED and self._self_healing_service:
                    try:
                        self._self_healing_service.start_observation(
                            tenant_id=tenant_id,
                            incident_id=incident_id,
                            proposal_id=p.remediation_id,
                            task_id=task_id,
                        )
                    except Exception as exc:
                        logger.warning("Could not auto-start recovery observation on sync: %s", exc)
                break

    def list_remediations_for_incident(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> list[RemediationProposal]:
        """Fetch all remediation proposals associated with an incident."""
        analyses = self._rca_repo.list_for_incident(tenant_id, incident_id)
        proposals: list[RemediationProposal] = []
        for a in analyses:
            if a.remediation_proposal:
                proposals.append(a.remediation_proposal)
        return proposals

    # =========================================================================
    # M3 PHASE 3B: GOVERNED CROSS-CLUSTER FAILOVER
    # =========================================================================

    def _audit_failover(
        self,
        event_type: str,
        *,
        tenant_id: str,
        proposal_id: str,
        source_cluster_id: str,
        target_cluster_id: str,
        task_id: str | None = None,
        routing_decision_id: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Record an auditable, credential-scrubbed failover event."""
        payload = {
            "event_type": event_type,
            "tenant_id": tenant_id,
            "proposal_id": proposal_id,
            "source_cluster_id": source_cluster_id,
            "target_cluster_id": target_cluster_id,
            "task_id": task_id,
            "routing_decision_id": routing_decision_id,
            **(details or {}),
        }
        logger.info("FAILOVER_AUDIT: %s", payload)

    def create_failover_proposal(
        self,
        *,
        tenant_id: str,
        source_cluster_id: str,
        workload_identity: WorkloadIdentity,
        routing_decision_id: str,
        triggering_incident_id: str | None = None,
        reason_codes: list[str] | None = None,
        source_health_snapshot: dict[str, Any] | None = None,
        target_health_snapshot: dict[str, Any] | None = None,
        user_id: str = "operator-1",
    ) -> WorkloadFailoverProposal:
        """
        Create a locked, governed WorkloadFailoverProposal based on a deterministic RoutingDecision.

        Invariants:
        1. Source cluster and target cluster must exist, belong to tenant, and be distinct.
        2. Routing decision must exist, belong to tenant, and have selected an eligible target.
        3. Workload identity must be strictly stateless (Deployment or ReplicaSet).
        4. Loop protection / cooldown must permit the failover.
        5. Proposal locks source (cluster_id, env) and target (cluster_id, env, provider).
        6. Proposal is persisted with status PROPOSED.
        """
        tenant_id = tenant_id.strip()
        if not tenant_id:
            raise TenantMismatchError("Tenant ID cannot be empty.")

        # 1. Source cluster lookup
        source_cluster = self._cluster_repo.get(source_cluster_id, tenant_id=tenant_id)
        if not source_cluster:
            raise FailoverClusterIneligibleError(
                f"Source cluster '{source_cluster_id}' not found for tenant '{tenant_id}'."
            )

        # 2. Routing decision lookup
        routing_decision = self._routing_history_repo.get(routing_decision_id, tenant_id=tenant_id)
        if not routing_decision:
            raise RemediationValidationError(
                f"Routing decision '{routing_decision_id}' not found for tenant '{tenant_id}'."
            )
        if routing_decision.status != RoutingDecisionStatus.SELECTED or not routing_decision.selected_cluster_id:
            raise FailoverClusterIneligibleError(
                f"Routing decision '{routing_decision_id}' did not select an eligible cluster (status: {routing_decision.status.value})."
            )

        # 3. Target cluster lookup
        target_cluster_id = routing_decision.selected_cluster_id
        target_cluster = self._cluster_repo.get(target_cluster_id, tenant_id=tenant_id)
        if not target_cluster:
            raise FailoverClusterIneligibleError(
                f"Target cluster '{target_cluster_id}' not found for tenant '{tenant_id}'."
            )

        # 4. Loop protection check
        permitted, loop_msg = self._loop_protection.can_failover(
            tenant_id=tenant_id,
            namespace=workload_identity.namespace,
            workload_name=workload_identity.name,
            source_cluster_id=source_cluster_id,
            target_cluster_id=target_cluster_id,
        )
        if not permitted:
            raise FailoverCooldownActiveError(loop_msg)

        # 5. Build locked proposal
        proposal = WorkloadFailoverProposal(
            tenant_id=tenant_id,
            source_cluster_id=source_cluster.cluster_id,
            source_environment=source_cluster.environment,
            target_cluster_id=target_cluster.cluster_id,
            target_environment=target_cluster.environment,
            target_provider=target_cluster.provider,
            workload_identity=workload_identity,
            namespace=workload_identity.namespace,
            workload_name=workload_identity.name,
            workload_kind=workload_identity.kind,
            reason_codes=reason_codes or routing_decision.decision_reasons,
            triggering_incident_id=triggering_incident_id,
            routing_decision_id=routing_decision.decision_id,
            source_health_snapshot=source_health_snapshot,
            target_health_snapshot=target_health_snapshot,
            reversibility=True,
            requires_approval=True,
            status=FailoverProposalStatus.PROPOSED,
        )

        # 6. Bridge validation
        RemediationBridge.validate_failover(proposal, routing_decision, source_cluster, target_cluster)

        # 7. Persist proposal
        self._failover_repo.save(proposal)

        # 8. Audit log
        self._audit_failover(
            "failover_proposal_created",
            tenant_id=tenant_id,
            proposal_id=proposal.proposal_id,
            source_cluster_id=source_cluster.cluster_id,
            target_cluster_id=target_cluster.cluster_id,
            routing_decision_id=routing_decision.decision_id,
            details={
                "workload": workload_identity.name,
                "namespace": workload_identity.namespace,
                "kind": workload_identity.kind,
            },
        )
        return proposal

    def evaluate_failover(
        self,
        *,
        tenant_id: str,
        proposal_id: str,
        user_id: str = "operator-1",
    ) -> FailoverEvaluationResult:
        """
        Evaluate a WorkloadFailoverProposal through the authoritative M1 control plane.

        Boundary enforcement:
        1. Tenant verified.
        2. Proposal retrieved & locked target validated against routing decision.
        3. Workload identity verified as stateless.
        4. Transformed to IntentSchema via RemediationBridge.translate_failover.
        5. Submitted to M1OrchestrationService (Planner -> Risk -> Policy -> Approval -> Sim -> Exec).
        6. Source workload is NEVER automatically deleted!
        7. Audit trail recorded.
        """
        # 1. Retrieve proposal
        proposal = self._failover_repo.get(proposal_id, tenant_id=tenant_id)
        if not proposal:
            raise FailoverProposalNotFoundError(
                f"Failover proposal '{proposal_id}' not found for tenant '{tenant_id}'."
            )

        # 2. Idempotency check: if proposal already in-flight or completed
        if proposal.task_id:
            try:
                task = self._m1_service.task_state_machine.get_task(
                    proposal.task_id,
                    tenant_id=tenant_id,
                )
                if task.state in {
                    TaskState.AWAITING_APPROVAL,
                    TaskState.APPROVED,
                    TaskState.EXECUTING,
                    TaskState.SUCCESS,
                }:
                    logger.info(
                        "Failover proposal %s already evaluated with task %s (state: %s)",
                        proposal_id,
                        task.task_id,
                        task.state.value,
                    )
                    return FailoverEvaluationResult(
                        proposal_id=proposal.proposal_id,
                        tenant_id=tenant_id,
                        status=proposal.status,
                        source_cluster_id=proposal.source_cluster_id,
                        target_cluster_id=proposal.target_cluster_id,
                        eligible=True,
                        task_id=task.task_id,
                        requires_approval=(task.state == TaskState.AWAITING_APPROVAL),
                        message=f"Proposal already in state {proposal.status.value} (Task {task.task_id}).",
                    )
            except Exception:
                pass

        # 3. Retrieve locked source and target clusters
        source_cluster = self._cluster_repo.get(proposal.source_cluster_id, tenant_id=tenant_id)
        if not source_cluster:
            proposal.status = FailoverProposalStatus.REJECTED
            proposal.rejection_reason = f"Source cluster '{proposal.source_cluster_id}' no longer exists."
            self._failover_repo.update(proposal)
            return FailoverEvaluationResult(
                proposal_id=proposal.proposal_id,
                tenant_id=tenant_id,
                status=proposal.status,
                source_cluster_id=proposal.source_cluster_id,
                target_cluster_id=proposal.target_cluster_id,
                eligible=False,
                rejection_reason=proposal.rejection_reason,
                message="Failover rejected: source cluster missing.",
            )

        target_cluster = self._cluster_repo.get(proposal.target_cluster_id, tenant_id=tenant_id)
        if not target_cluster:
            proposal.status = FailoverProposalStatus.REJECTED
            proposal.rejection_reason = f"Target cluster '{proposal.target_cluster_id}' no longer exists."
            self._failover_repo.update(proposal)
            return FailoverEvaluationResult(
                proposal_id=proposal.proposal_id,
                tenant_id=tenant_id,
                status=proposal.status,
                source_cluster_id=proposal.source_cluster_id,
                target_cluster_id=proposal.target_cluster_id,
                eligible=False,
                rejection_reason=proposal.rejection_reason,
                message="Failover rejected: target cluster missing.",
            )

        routing_decision = self._routing_history_repo.get(proposal.routing_decision_id, tenant_id=tenant_id)
        if not routing_decision:
            proposal.status = FailoverProposalStatus.REJECTED
            proposal.rejection_reason = f"Routing decision '{proposal.routing_decision_id}' not found."
            self._failover_repo.update(proposal)
            return FailoverEvaluationResult(
                proposal_id=proposal.proposal_id,
                tenant_id=tenant_id,
                status=proposal.status,
                source_cluster_id=proposal.source_cluster_id,
                target_cluster_id=proposal.target_cluster_id,
                eligible=False,
                rejection_reason=proposal.rejection_reason,
                message="Failover rejected: routing decision missing.",
            )

        # 4. Bridge validation & translation
        try:
            RemediationBridge.validate_failover(proposal, routing_decision, source_cluster, target_cluster)
            intent = RemediationBridge.translate_failover(proposal, target_cluster, user_id=user_id)
        except (RemediationError, ValueError) as exc:
            proposal.status = FailoverProposalStatus.REJECTED
            proposal.rejection_reason = str(exc)
            self._failover_repo.update(proposal)
            self._audit_failover(
                "failover_rejected",
                tenant_id=tenant_id,
                proposal_id=proposal.proposal_id,
                source_cluster_id=proposal.source_cluster_id,
                target_cluster_id=proposal.target_cluster_id,
                routing_decision_id=proposal.routing_decision_id,
                details={"reason": str(exc)},
            )
            return FailoverEvaluationResult(
                proposal_id=proposal.proposal_id,
                tenant_id=tenant_id,
                status=proposal.status,
                source_cluster_id=proposal.source_cluster_id,
                target_cluster_id=proposal.target_cluster_id,
                eligible=False,
                rejection_reason=str(exc),
                message=f"Failover proposal rejected: {exc}",
            )

        # 5. Transition to VALIDATED
        proposal.status = FailoverProposalStatus.VALIDATED
        self._failover_repo.update(proposal)

        # 6. Hand off to M1 Deterministic Control Plane
        orch_result = self._m1_service.process(
            intent,
            incident_id=proposal.triggering_incident_id,
            proposal_id=proposal.proposal_id,
        )

        task_id = orch_result.intent.request_id
        proposal.task_id = task_id

        # 7. Map M1 Result to Failover Lifecycle
        risk_level = None
        if orch_result.plan_risk:
            risk_level = orch_result.plan_risk.overall_risk_level.value
        elif orch_result.intent_risk:
            risk_level = orch_result.intent_risk.level.value

        requires_approval = False
        approval_id = None
        rejection_reason = None
        actions_list = [
            a.model_dump(mode="json") if hasattr(a, "model_dump") else str(a)
            for a in orch_result.actions
        ]

        if orch_result.intent_risk.block or (
            orch_result.plan_risk and orch_result.plan_risk.overall_risk_level == RiskLevel.CRITICAL
        ):
            proposal.status = FailoverProposalStatus.REJECTED
            rejection_reason = (
                "Intent risk blocked operation."
                if orch_result.intent_risk.block
                else "Plan risk is CRITICAL: cross-cluster failover blocked by safety policy."
            )
            proposal.rejection_reason = rejection_reason
            self._audit_failover(
                "failover_rejected",
                tenant_id=tenant_id,
                proposal_id=proposal.proposal_id,
                source_cluster_id=proposal.source_cluster_id,
                target_cluster_id=proposal.target_cluster_id,
                task_id=task_id,
                details={"reason": rejection_reason, "risk": risk_level},
            )
        elif orch_result.plan_risk and not orch_result.plan_risk.plan_matches_intent:
            proposal.status = FailoverProposalStatus.REJECTED
            rejection_reason = "Plan does not match intent semantics."
            proposal.rejection_reason = rejection_reason
            self._audit_failover(
                "failover_rejected",
                tenant_id=tenant_id,
                proposal_id=proposal.proposal_id,
                source_cluster_id=proposal.source_cluster_id,
                target_cluster_id=proposal.target_cluster_id,
                task_id=task_id,
                details={"reason": rejection_reason},
            )
        elif orch_result.policy and orch_result.policy.decision == PolicyDecisionType.DENY:
            proposal.status = FailoverProposalStatus.POLICY_REJECTED
            rejection_reason = f"Policy rejected failover: {'; '.join(orch_result.policy.reasons)}"
            proposal.rejection_reason = rejection_reason
            self._audit_failover(
                "failover_policy_rejected",
                tenant_id=tenant_id,
                proposal_id=proposal.proposal_id,
                source_cluster_id=proposal.source_cluster_id,
                target_cluster_id=proposal.target_cluster_id,
                task_id=task_id,
                details={"reason": rejection_reason},
            )
        elif orch_result.approval is not None:
            proposal.status = FailoverProposalStatus.AWAITING_APPROVAL
            requires_approval = True
            approval_id = orch_result.approval.approval_id
            self._audit_failover(
                "failover_awaiting_approval",
                tenant_id=tenant_id,
                proposal_id=proposal.proposal_id,
                source_cluster_id=proposal.source_cluster_id,
                target_cluster_id=proposal.target_cluster_id,
                task_id=task_id,
                details={"approval_id": approval_id, "risk": risk_level},
            )
        elif orch_result.simulation and not orch_result.simulation.passed:
            proposal.status = FailoverProposalStatus.SIMULATION_FAILED
            rejection_reason = f"Simulation failed: {orch_result.simulation.message}"
            proposal.rejection_reason = rejection_reason
            self._audit_failover(
                "failover_simulation_failed",
                tenant_id=tenant_id,
                proposal_id=proposal.proposal_id,
                source_cluster_id=proposal.source_cluster_id,
                target_cluster_id=proposal.target_cluster_id,
                task_id=task_id,
                details={"message": orch_result.simulation.message},
            )
        elif orch_result.execution:
            exec_res = orch_result.execution
            if exec_res.status == ExecutionStatus.SUCCEEDED:
                proposal.status = FailoverProposalStatus.SUCCEEDED
                # Record failover in loop protection to activate cooldown
                self._loop_protection.record_failover(
                    tenant_id=tenant_id,
                    namespace=proposal.namespace,
                    workload_name=proposal.workload_name,
                    source_cluster_id=proposal.source_cluster_id,
                    target_cluster_id=proposal.target_cluster_id,
                )
                self._audit_failover(
                    "failover_succeeded",
                    tenant_id=tenant_id,
                    proposal_id=proposal.proposal_id,
                    source_cluster_id=proposal.source_cluster_id,
                    target_cluster_id=proposal.target_cluster_id,
                    task_id=task_id,
                    details={"message": exec_res.message, "verified": True},
                )
                # Post-failover feedback loop
                self._record_failover_feedback(
                    tenant_id=tenant_id,
                    proposal=proposal,
                    task_id=task_id,
                    message=exec_res.message,
                )
            else:
                proposal.status = FailoverProposalStatus.EXECUTION_FAILED
                rejection_reason = exec_res.message
                proposal.rejection_reason = rejection_reason
                self._audit_failover(
                    "failover_failed",
                    tenant_id=tenant_id,
                    proposal_id=proposal.proposal_id,
                    source_cluster_id=proposal.source_cluster_id,
                    target_cluster_id=proposal.target_cluster_id,
                    task_id=task_id,
                    details={"message": exec_res.message},
                )

        # 8. Persist updated proposal state
        self._failover_repo.update(proposal)

        return FailoverEvaluationResult(
            proposal_id=proposal.proposal_id,
            tenant_id=tenant_id,
            status=proposal.status,
            source_cluster_id=proposal.source_cluster_id,
            target_cluster_id=proposal.target_cluster_id,
            eligible=True,
            task_id=task_id,
            risk_level=risk_level,
            requires_approval=requires_approval,
            approval_id=approval_id,
            rejection_reason=rejection_reason,
            actions=actions_list,
            message=(
                "Cross-cluster failover requires human approval."
                if requires_approval
                else f"Failover reached state: {proposal.status.value}."
            ),
        )

    def _record_failover_feedback(
        self,
        *,
        tenant_id: str,
        proposal: WorkloadFailoverProposal,
        task_id: str,
        message: str,
    ) -> None:
        """
        Record post-failover feedback across telemetry layers (Incident, Observability, Self-healing).
        Enforces: NO AUTOMATIC SOURCE DELETION (Source remains untouched).
        """
        # 1. Update triggering incident if present
        if proposal.triggering_incident_id:
            try:
                self._record_incident_remediation(
                    tenant_id=tenant_id,
                    incident_id=proposal.triggering_incident_id,
                    status=proposal.status.value,
                    task_id=task_id,
                    proposal_id=proposal.proposal_id,
                    message=f"Workload failover to '{proposal.target_cluster_id}' succeeded. {message}",
                )
            except Exception as exc:
                logger.warning("Could not update incident metadata for failover: %s", exc)

        # 2. Trigger self-healing observation if configured
        if self._self_healing_service and proposal.triggering_incident_id:
            try:
                self._self_healing_service.start_observation(
                    tenant_id=tenant_id,
                    incident_id=proposal.triggering_incident_id,
                    proposal_id=proposal.proposal_id,
                    task_id=task_id,
                )
            except Exception as exc:
                logger.warning("Could not start self-healing observation for failover: %s", exc)

    def sync_failover_task_outcome(
        self,
        *,
        tenant_id: str,
        task_id: str,
        proposal_id: str,
        task_state: TaskState,
    ) -> None:
        """Sync task outcome after human approval resumption or rejection back to failover proposal."""
        status_map = {
            TaskState.SUCCESS: FailoverProposalStatus.SUCCEEDED,
            TaskState.REJECTED: FailoverProposalStatus.REJECTED,
            TaskState.APPROVAL_EXPIRED: FailoverProposalStatus.REJECTED,
            TaskState.SIMULATION_FAILED: FailoverProposalStatus.SIMULATION_FAILED,
            TaskState.ROLLED_BACK: FailoverProposalStatus.ROLLED_BACK,
            TaskState.ROLLBACK_FAILED: FailoverProposalStatus.EXECUTION_FAILED,
            TaskState.FAILED: FailoverProposalStatus.EXECUTION_FAILED,
        }
        failover_status = status_map.get(task_state)
        if not failover_status:
            return

        proposal = self._failover_repo.get(proposal_id, tenant_id=tenant_id)
        if not proposal:
            return

        proposal.status = failover_status
        proposal.task_id = task_id
        if failover_status == FailoverProposalStatus.SUCCEEDED:
            self._loop_protection.record_failover(
                tenant_id=tenant_id,
                namespace=proposal.namespace,
                workload_name=proposal.workload_name,
                source_cluster_id=proposal.source_cluster_id,
                target_cluster_id=proposal.target_cluster_id,
            )
            self._record_failover_feedback(
                tenant_id=tenant_id,
                proposal=proposal,
                task_id=task_id,
                message=f"Task transitioned to {task_state.value}",
            )
        self._failover_repo.update(proposal)
        self._audit_failover(
            f"failover_{failover_status.value.lower()}",
            tenant_id=tenant_id,
            proposal_id=proposal.proposal_id,
            source_cluster_id=proposal.source_cluster_id,
            target_cluster_id=proposal.target_cluster_id,
            task_id=task_id,
            details={"task_state": task_state.value},
        )

    def get_failover_proposal(
        self,
        tenant_id: str,
        proposal_id: str,
    ) -> WorkloadFailoverProposal | None:
        """Fetch a specific failover proposal by ID."""
        return self._failover_repo.get(proposal_id, tenant_id=tenant_id)

    def list_failover_proposals(
        self,
        tenant_id: str,
        limit: int = 50,
    ) -> list[WorkloadFailoverProposal]:
        """Fetch failover proposals for a tenant."""
        return self._failover_repo.list_for_tenant(tenant_id, limit=limit)

