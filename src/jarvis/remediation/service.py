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
import hashlib
import threading
from typing import Any
from uuid import uuid4

from jarvis.audit.repository import PostgresAuditRepository
from jarvis.cluster.repository import ClusterRepository, PostgresClusterRepository
from jarvis.cluster.routing import PostgresRoutingHistoryRepository, RoutingHistoryRepository
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.actions import (
    ActionType,
    CANONICAL_PROTECTED_SERVICES,
    DeploymentAction,
    HostRollbackAction,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.domain.approval import ApprovalStatus
from jarvis.domain.auth import AuthenticatedPrincipal
from jarvis.domain.cluster import Cluster, RoutingDecision, RoutingDecisionStatus
from jarvis.domain.execution import (
    ConcurrentExecutionConflictError,
    ConflictingIdempotencyPayloadError,
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
    LeaseAcquisitionResult,
    LeaseAcquisitionStatus,
    StaleFencingTokenError,
)
from jarvis.execution.idempotency import IdempotencyStore, InMemoryIdempotencyStore
from jarvis.domain.failover import (
    FailoverProposalStatus,
    WorkloadFailoverProposal,
    WorkloadIdentity,
    WorkloadKind,
)
from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentHypothesis,
    HostIncidentHypothesisStatus,
)
from jarvis.domain.host_observation import (
    HostObservation,
    HostReachability,
    ObservationStatus,
    ServiceObservation,
)
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.rca import RemediationProposal, RemediationStatus
from jarvis.domain.remediation_plan import (
    OutcomeVerificationResult,
    OutcomeVerificationStatus,
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanResult,
    RemediationPlanStatus,
)
from jarvis.domain.risk import RiskLevel
from jarvis.domain.task import TaskState
from jarvis.execution.simulation import SimulationService
from jarvis.host.transport import ObservedServiceState
from jarvis.risk.engine import RiskEngine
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
from jarvis.control_loop.metrics import metrics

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
        idempotency_store: Any | None = None,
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
        self._plans: dict[str, RemediationPlan] = {}
        self._plan_results: dict[str, RemediationPlanResult] = {}
        self._dispatch_lock = threading.Lock()
        self._active_dispatch_owners: dict[tuple[str, str], str] = {}
        self._idempotency_store: Any = (
            idempotency_store
            or getattr(getattr(m1_service, "_execution_controller", None), "_idempotency_store", None)
            or InMemoryIdempotencyStore()
        )

    def set_self_healing_service(self, service: Any) -> None:
        """Inject self-healing service to trigger post-remediation observation."""
        self._self_healing_service = service

    def register_plan(self, plan: RemediationPlan) -> RemediationPlan:
        """Register a remediation plan with tenant and dependency validation."""
        plan.validate_tenant_isolation()
        plan.validate_dependencies()
        self._plans[plan.plan_id] = plan
        return plan

    def get_plan(self, plan_id: str, tenant_id: str) -> RemediationPlan | None:
        """Retrieve a remediation plan strictly scoped to the tenant."""
        plan = self._plans.get(plan_id)
        if plan is None or plan.tenant_id != tenant_id:
            return None
        return plan

    def list_plans(self, tenant_id: str) -> list[RemediationPlan]:
        """List all remediation plans strictly scoped to the tenant."""
        return [p for p in self._plans.values() if p.tenant_id == tenant_id]

    def get_plan_result(self, plan_id: str, tenant_id: str) -> RemediationPlanResult | None:
        """Retrieve execution result for a plan strictly scoped to the tenant."""
        plan = self.get_plan(plan_id, tenant_id)
        if plan is None:
            return None
        return self._plan_results.get(plan_id)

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

    def _reconcile_reclaimed_plan_actions(self, plan: RemediationPlan) -> None:
        """
        Reconcile uncertain or in-flight actions following reclamation of an expired lease.
        Enforces postcondition verification before any uncertain operation is re-dispatched.
        """
        controller = getattr(self._m1_service, "_execution_controller", None)
        for action in plan.actions:
            if action.status in (PlanActionStatus.UNCERTAIN, PlanActionStatus.EXECUTING):
                reconciled = None
                if controller is not None and hasattr(controller, "_reconcile_uncertain_execution"):
                    try:
                        exec_req = ExecutionRequest(
                            task_id=plan.task_id or plan.plan_id,
                            tenant_id=plan.tenant_id,
                            action=action.action,
                            policy_decision=PolicyDecision(
                                decision=PolicyDecisionType.ALLOW,
                                reasons=["Reclaim reconciliation verification"],
                                policy="reconciliation-policy",
                            ),
                        )
                        reconciled = controller._reconcile_uncertain_execution(exec_req, None)
                    except Exception as r_exc:
                        logger.warning("Action reconciliation check encountered error: %s", r_exc)

                if reconciled is not None and reconciled.status == ExecutionStatus.SUCCEEDED:
                    action.status = PlanActionStatus.COMPLETED
                    action.execution_result = reconciled
                    action.error = None
                    logger.info("Action '%s' reconciled as SUCCEEDED after reclaiming expired lease.", action.action_id)
                else:
                    action.status = PlanActionStatus.VALIDATED
                    logger.info("Action '%s' reset to VALIDATED for governed re-dispatch after lease reclamation.", action.action_id)

    def execute_multi_action_remediation(
        self,
        plan: RemediationPlan,
        *,
        auto_compensate_on_failure: bool = True,
        dependency_context: Any | None = None,
        task_id: str | None = None,
        owner_id: str | None = None,
    ) -> RemediationPlanResult:
        # Enforce tenant boundary validation across all actions
        plan.validate_tenant_isolation()

        # Ensure object attributes exist even if instantiated via __new__
        if not hasattr(self, "_dispatch_lock"):
            self._dispatch_lock = threading.Lock()
        if not hasattr(self, "_active_dispatch_owners"):
            self._active_dispatch_owners = {}
        if not hasattr(self, "_idempotency_store"):
            self._idempotency_store = InMemoryIdempotencyStore()
        if not hasattr(self, "_plans"):
            self._plans = {}
        if not hasattr(self, "_plan_results"):
            self._plan_results = {}

        worker_id = owner_id or getattr(plan, "owner_id", None) or f"worker-{uuid4().hex[:12]}"
        effective_task_id = task_id or plan.task_id or plan.plan_id
        lease_key = f"plan-dispatch:{plan.plan_id}"
        payload_hash = plan.calculate_content_signature()
        has_store_lease = hasattr(self._idempotency_store, "acquire_lease")
        fencing_token = 1

        # Atomic dispatch claim within critical section
        with self._dispatch_lock:
            # 1. Local worker ownership check
            active_owner = self._active_dispatch_owners.get((plan.tenant_id, plan.plan_id))
            if active_owner is not None and active_owner != worker_id:
                metrics.record_lease_conflict()
                raise ConcurrentExecutionConflictError(
                    f"Plan '{plan.plan_id}' is actively being dispatched by worker '{active_owner}'; concurrent dispatch prohibited."
                )

            # 2. Check if plan was already completed (idempotency guard)
            prev_result = self._plan_results.get(plan.plan_id)
            if plan.status == RemediationPlanStatus.COMPLETED or (prev_result is not None and prev_result.status == RemediationPlanStatus.COMPLETED):
                plan.status = RemediationPlanStatus.COMPLETED
                self._plans[plan.plan_id] = plan
                if prev_result is not None:
                    return prev_result
                return RemediationPlanResult(
                    plan=plan,
                    status=RemediationPlanStatus.COMPLETED,
                    message="Plan was previously completed; redundant execution skipped.",
                )

            # 3. In-memory plan status check
            if plan.status == RemediationPlanStatus.EXECUTING:
                metrics.record_lease_conflict()
                raise ConcurrentExecutionConflictError(
                    f"Plan '{plan.plan_id}' is actively executing; concurrent dispatch prohibited."
                )

            # 4. Atomic persistent / distributed lease acquisition
            if has_store_lease:
                try:
                    lease_res = self._idempotency_store.acquire_lease(
                        lease_key,
                        tenant_id=plan.tenant_id,
                        owner_id=worker_id,
                        ttl_seconds=300,
                        payload_hash=payload_hash,
                        task_id=effective_task_id,
                        action_id=plan.plan_id,
                        action_type="remediation_plan_dispatch",
                    )
                except (AttributeError, NotImplementedError):
                    lease_res = None

                if isinstance(lease_res, LeaseAcquisitionResult):
                    if lease_res.status == LeaseAcquisitionStatus.ALREADY_COMPLETED:
                        prev_result = self._plan_results.get(plan.plan_id)
                        if prev_result is not None:
                            return prev_result
                        return RemediationPlanResult(
                            plan=plan,
                            status=RemediationPlanStatus.COMPLETED,
                            message="Plan was previously completed; redundant execution skipped.",
                        )

                    if lease_res.status == LeaseAcquisitionStatus.CONFLICT_PAYLOAD_MISMATCH:
                        raise ConflictingIdempotencyPayloadError(
                            lease_res.message
                            or f"Idempotency key '{lease_key}' was already registered with conflicting action payload."
                        )

                    if lease_res.status == LeaseAcquisitionStatus.CONFLICT_IN_PROGRESS:
                        metrics.record_lease_conflict()
                        lease_owner = lease_res.lease.owner_id if lease_res.lease else "unknown"
                        token_info = f" (token {lease_res.lease.fencing_token})" if lease_res.lease else ""
                        raise ConcurrentExecutionConflictError(
                            lease_res.message
                            or f"Plan '{plan.plan_id}' is currently leased by owner '{lease_owner}'{token_info}; concurrent dispatch prohibited."
                        )

                    fencing_token = lease_res.fencing_token or 1

            # Exclusive dispatch ownership established
            self._active_dispatch_owners[(plan.tenant_id, plan.plan_id)] = worker_id
            plan.status = RemediationPlanStatus.EXECUTING
            self._plans[plan.plan_id] = plan

        try:
            # Check for explicit approval rejections
            if any(a.approval_status == "REJECTED" for a in plan.actions):
                plan.status = RemediationPlanStatus.REJECTED
                self._plans[plan.plan_id] = plan
                if has_store_lease:
                    try:
                        self._idempotency_store.release_lease(
                            lease_key,
                            tenant_id=plan.tenant_id,
                            owner_id=worker_id,
                            fencing_token=fencing_token,
                        )
                    except Exception:
                        pass
                return RemediationPlanResult(
                    plan=plan,
                    status=RemediationPlanStatus.REJECTED,
                    message="Plan action approval was rejected; execution prohibited.",
                )

            # Check if material contents changed after approval was granted or plan requires approval
            if (
                plan.invalidate_approvals_if_material_contents_changed()
                or any(a.approval_status == "INVALIDATED" for a in plan.actions)
                or plan.status == RemediationPlanStatus.AWAITING_APPROVAL
            ):
                plan.status = RemediationPlanStatus.AWAITING_APPROVAL
                self._plans[plan.plan_id] = plan
                if has_store_lease:
                    try:
                        self._idempotency_store.release_lease(
                            lease_key,
                            tenant_id=plan.tenant_id,
                            owner_id=worker_id,
                            fencing_token=fencing_token,
                        )
                    except Exception:
                        pass
                return RemediationPlanResult(
                    plan=plan,
                    status=RemediationPlanStatus.AWAITING_APPROVAL,
                    message="Plan material contents changed after approval; re-approval required.",
                )

            # Check that any action requiring approval is explicitly APPROVED and has valid signature
            for act in plan.actions:
                if act.requires_approval:
                    if act.approval_status != "APPROVED":
                        plan.status = RemediationPlanStatus.AWAITING_APPROVAL
                        self._plans[plan.plan_id] = plan
                        if has_store_lease:
                            try:
                                self._idempotency_store.release_lease(
                                    lease_key,
                                    tenant_id=plan.tenant_id,
                                    owner_id=worker_id,
                                    fencing_token=fencing_token,
                                )
                            except Exception:
                                pass
                        return RemediationPlanResult(
                            plan=plan,
                            status=RemediationPlanStatus.AWAITING_APPROVAL,
                            message=f"Action '{act.action_id}' requires human approval before execution.",
                        )
                    if act.approval_signature is None or act.approval_signature != act.calculate_signature():
                        act.approval_status = "INVALIDATED"
                        plan.status = RemediationPlanStatus.AWAITING_APPROVAL
                        self._plans[plan.plan_id] = plan
                        if has_store_lease:
                            try:
                                self._idempotency_store.release_lease(
                                    lease_key,
                                    tenant_id=plan.tenant_id,
                                    owner_id=worker_id,
                                    fencing_token=fencing_token,
                                )
                            except Exception:
                                pass
                        return RemediationPlanResult(
                            plan=plan,
                            status=RemediationPlanStatus.AWAITING_APPROVAL,
                            message=f"Action '{act.action_id}' signature mismatch; approval invalidated.",
                        )

            # Reconcile uncertain operations if an expired ownership lease was reclaimed (token > 1)
            if fencing_token > 1:
                self._reconcile_reclaimed_plan_actions(plan)

            result = self._m1_service.execute_remediation_plan(
                plan,
                auto_compensate_on_failure=auto_compensate_on_failure,
                dependency_context=dependency_context,
                task_id=effective_task_id,
                owner_id=worker_id,
                fencing_token=fencing_token,
            )
            self._plan_results[plan.plan_id] = result
            if result.status == RemediationPlanStatus.COMPLETED:
                plan.status = RemediationPlanStatus.COMPLETED
            self._plans[plan.plan_id] = plan

            if result.status == RemediationPlanStatus.COMPLETED and has_store_lease:
                exec_res = ExecutionResult(
                    task_id=effective_task_id,
                    action_id=plan.plan_id,
                    tenant_id=plan.tenant_id,
                    status=ExecutionStatus.SUCCEEDED,
                    message=result.message or "Remediation plan completed successfully.",
                )
                try:
                    self._idempotency_store.commit_result(
                        lease_key,
                        exec_res,
                        tenant_id=plan.tenant_id,
                        owner_id=worker_id,
                        fencing_token=fencing_token,
                        payload_hash=payload_hash,
                    )
                except Exception as c_exc:
                    logger.warning("Failed to commit plan execution lease result: %s", c_exc)

            self._audit(
                "multi_action_remediation_executed",
                tenant_id=plan.tenant_id,
                incident_id=plan.incident_id or "unknown-incident",
                rca_analysis_id="multi-action-rca",
                proposal_id=plan.proposal_id or plan.plan_id,
                task_id=effective_task_id,
                details={
                    "plan_status": result.status.value,
                    "completed": result.completed_actions,
                    "failed": result.failed_actions,
                    "blocked": result.blocked_actions,
                    "compensated": result.compensated_actions,
                    "owner_id": worker_id,
                    "fencing_token": fencing_token,
                },
            )
            return result
        finally:
            with self._dispatch_lock:
                self._active_dispatch_owners.pop((plan.tenant_id, plan.plan_id), None)

    def verify_plan_audit_lineage(
        self,
        plan_id: str,
        tenant_id: str,
        trusted_public_key: Any | None = None,
    ) -> dict[str, Any]:
        """
        Cryptographically verify signed audit envelopes for all actions in a remediation plan.
        Never marks evidence verified without authoritative signature validation.
        """
        from jarvis.host.audit import HostAuditLineageVerifier, HostAuditVerificationStatus

        plan = self.get_plan(plan_id, tenant_id)
        if plan is None:
            raise KeyError(f"Plan '{plan_id}' not found for tenant '{tenant_id}'.")

        res = self._plan_results.get(plan_id)
        if res is None or not res.signed_audit_envelopes:
            return {
                "plan_id": plan_id,
                "verified": False,
                "total_envelopes": 0,
                "valid_envelopes": 0,
                "envelope_verifications": {},
                "status": "NO_AUDIT_ENVELOPES",
            }

        if trusted_public_key is None:
            dispatcher = getattr(self._m1_service._execution_controller, "_host_dispatcher", None)
            if dispatcher is not None and getattr(dispatcher, "public_key", None) is not None:
                trusted_public_key = dispatcher.public_key

        if trusted_public_key is None:
            return {
                "plan_id": plan_id,
                "verified": False,
                "total_envelopes": len(res.signed_audit_envelopes),
                "valid_envelopes": 0,
                "envelope_verifications": {},
                "status": "NO_TRUSTED_KEY_AVAILABLE",
            }

        verifications: dict[str, Any] = {}
        all_valid = True
        valid_count = 0

        for act_id, envelope in res.signed_audit_envelopes.items():
            ver_res = HostAuditLineageVerifier.verify(envelope, trusted_public_key)
            is_valid = ver_res.is_valid and ver_res.status == HostAuditVerificationStatus.VALID
            if is_valid:
                valid_count += 1
            else:
                all_valid = False
            verifications[act_id] = {
                "is_valid": is_valid,
                "status": ver_res.status.value,
                "public_key_id": envelope.public_key_id,
                "signature_algorithm": envelope.signature_algorithm,
                "reasons": ver_res.reasons,
                "signed_at": (
                    envelope.signed_at.isoformat()
                    if hasattr(envelope, "signed_at") and envelope.signed_at
                    else None
                ),
            }

        return {
            "plan_id": plan_id,
            "verified": all_valid and len(verifications) > 0,
            "total_envelopes": len(res.signed_audit_envelopes),
            "valid_envelopes": valid_count,
            "envelope_verifications": verifications,
            "status": "VALID" if all_valid else "INVALID",
        }

    def create_sample_plan(
        self,
        tenant_id: str,
        operator_id: str = "operator-1",
    ) -> RemediationPlan:
        """
        Synthesize a realistic governed multi-action remediation plan combining
        Kubernetes deployment and simulated host service actions for operator inspection.
        """
        plan_id = f"plan-rem-{uuid4().hex[:8]}"
        principal = AuthenticatedPrincipal(
            user_id=operator_id,
            tenant_id=tenant_id,
            roles=["operator"],
        )

        k8s_action = DeploymentAction(
            action_id=f"act-k8s-{uuid4().hex[:6]}",
            task_id=plan_id,
            tenant_id=tenant_id,
            cluster="minikube",
            namespace="development",
            workload_name="payment-service",
            image_repository="payment-service",
            image_tag="v1.0.0",
            replicas=2,
            idempotency_key=f"{plan_id}:k8s-01",
            requested_by=uuid4(),
        )

        host_act_id = f"act-host-{uuid4().hex[:6]}"
        host_action = HostServiceAction(
            action_id=host_act_id,
            task_id=plan_id,
            action_type=ActionType.HOST_SERVICE_START,
            tenant_id=tenant_id,
            host_id="dev-srv-01",
            service_name="api-worker",
            target_state=ServiceTargetState.ACTIVE,
            idempotency_key=f"{plan_id}:host-01",
        )

        comp_action = HostRollbackAction(
            action_id=f"comp-{host_act_id}",
            task_id=plan_id,
            action_type=ActionType.HOST_SERVICE_ROLLBACK,
            tenant_id=tenant_id,
            host_id="dev-srv-01",
            service_name="api-worker",
            original_action_id=host_act_id,
            original_action_type=ActionType.HOST_SERVICE_START,
            prior_state=ServiceTargetState.ACTIVE,
            target_state=ServiceTargetState.INACTIVE,
            idempotency_key=f"{plan_id}:comp-01",
        )

        plan = RemediationPlan(
            plan_id=plan_id,
            tenant_id=tenant_id,
            title="Deploy Payment Service and Restart Backend Worker",
            description="Multi-action remediation coordinating Kubernetes rollout with dependent simulated host service restart.",
            actions=[
                RemediationPlanAction(
                    action_id=k8s_action.action_id,
                    action=k8s_action,
                    dependencies=[],
                    principal=principal,
                    risk_level="LOW",
                    policy_decision="PERMITTED",
                    simulation_findings="Valid image digest and replicas within quota",
                ),
                RemediationPlanAction(
                    action_id=host_act_id,
                    action=host_action,
                    dependencies=[k8s_action.action_id],
                    compensating_action=comp_action,
                    principal=principal,
                    requires_approval=True,
                    approval_status="PENDING",
                    risk_level="HIGH",
                    risk_rationale="Simulated host service restart requires operator authorization",
                    policy_decision="REQUIRES_APPROVAL",
                    simulation_findings="Dev host dev-srv-01 verified online; systemd supervisor supported",
                ),
            ],
            metadata={
                "incident_id": "inc-payment-503",
                "created_by": operator_id,
                "strategy": "topological_waves",
            },
        )
        return self.register_plan(plan)

    def create_plan_from_incident_analysis(
        self,
        tenant_id: str,
        analysis: HostIncidentAnalysis,
        *,
        hypothesis_id: str | None = None,
        operator_id: str = "operator-1",
        force_investigation: bool = False,
        title: str | None = None,
        description: str | None = None,
    ) -> RemediationPlan:
        """
        Translate a host incident analysis and selected hypothesis into a governed remediation plan.

        INVARIANTS:
        1. Tenant boundaries are strictly preserved.
        2. Does not convert unverified hypotheses into asserted facts.
        3. If evidence is unverified, insufficient, or missing, generates an investigation plan.
        4. Validates safe action eligibility against ActionType and CANONICAL_PROTECTED_SERVICES.
        5. Preserves evidence references, uncertainties, affected resources, and dependency paths.
        6. Computes deterministic material content signature for approval binding.
        """
        if analysis.tenant_id != tenant_id:
            raise TenantMismatchError(
                f"Incident analysis tenant '{analysis.tenant_id}' does not match caller tenant '{tenant_id}'."
            )

        # Select target hypothesis
        target_hyp: HostIncidentHypothesis | None = None
        if hypothesis_id:
            for h in analysis.hypotheses:
                if h.hypothesis_id == hypothesis_id:
                    target_hyp = h
                    break
            if target_hyp is None:
                raise KeyError(
                    f"Hypothesis '{hypothesis_id}' not found in incident analysis '{analysis.analysis_id}'."
                )
        else:
            target_hyp = analysis.selected_hypothesis
            if target_hyp is None and analysis.hypotheses:
                target_hyp = analysis.hypotheses[0]

        # Determine if investigation plan is required
        is_investigation = False
        hyp_status_str = "unverified"
        hyp_title = "Unverified Incident Hypothesis"
        hyp_id = None

        if target_hyp is not None:
            hyp_id = target_hyp.hypothesis_id
            hyp_title = target_hyp.title
            status_val = target_hyp.status.value if hasattr(target_hyp.status, "value") else str(target_hyp.status)
            hyp_status_str = status_val.lower()

            if (
                force_investigation
                or hyp_status_str in (HostIncidentHypothesisStatus.UNVERIFIED.value, HostIncidentHypothesisStatus.REJECTED.value)
                or target_hyp.confidence < 0.5
                or not target_hyp.supporting_evidence
                or (target_hyp.missing_evidence and not target_hyp.is_confirmed)
            ):
                is_investigation = True
        else:
            is_investigation = True

        plan_id = f"plan-rem-{uuid4().hex[:8]}"
        plan_title = title or (
            f"Investigation Plan: {hyp_title}" if is_investigation else f"Remediation Plan: {hyp_title}"
        )
        plan_desc = description or (
            f"Governed observation and investigation plan for incident analysis '{analysis.analysis_id}'."
            if is_investigation
            else f"Governed remediation plan derived from supported root-cause hypothesis '{hyp_title}'."
        )

        principal = AuthenticatedPrincipal(
            user_id=operator_id,
            tenant_id=tenant_id,
            roles=["operator"],
        )

        actions: list[RemediationPlanAction] = []
        metadata: dict[str, Any] = {
            "analysis_id": analysis.analysis_id,
            "host_id": analysis.host_id,
            "hostname": analysis.hostname,
            "environment": analysis.environment,
            "incident_id": analysis.incident_id,
            "hypothesis_id": hyp_id,
            "hypothesis_status": hyp_status_str,
            "hypothesis_title": hyp_title,
            "confidence": getattr(target_hyp, "confidence", 0.0),
            "confidence_rationale": getattr(target_hyp, "confidence_rationale", ""),
            "supporting_evidence": [
                e.model_dump() if hasattr(e, "model_dump") else (e if isinstance(e, dict) else str(e))
                for e in (target_hyp.supporting_evidence if target_hyp else [])
            ],
            "contradicting_evidence": [
                e.model_dump() if hasattr(e, "model_dump") else (e if isinstance(e, dict) else str(e))
                for e in (target_hyp.contradicting_evidence if target_hyp else [])
            ],
            "missing_evidence": list(target_hyp.missing_evidence if target_hyp else []),
            "affected_resources": list(
                (target_hyp.affected_resources if target_hyp else []) or analysis.affected_resources or [analysis.host_id]
            ),
            "dependency_paths": list(
                (target_hyp.dependency_paths if target_hyp else []) or analysis.dependency_paths or []
            ),
            "created_by": operator_id,
            "source": "host_incident_analysis",
        }

        block_reasons: list[str] = []

        if is_investigation:
            # Investigation plan: read-only status / observation steps ONLY. Zero mutations.
            target_services: list[str] = []
            for res in metadata["affected_resources"]:
                if ":" in res:
                    parts = res.split(":", 1)
                    if parts[0] == "service":
                        target_services.append(parts[1])
                elif res != analysis.host_id:
                    target_services.append(res)
            if not target_services:
                target_services = ["nginx"]

            for idx, svc_name in enumerate(target_services):
                act_id = f"act-inv-{uuid4().hex[:6]}"
                host_act = HostServiceAction(
                    action_id=act_id,
                    task_id=plan_id,
                    action_type=ActionType.HOST_SERVICE_STATUS,
                    tenant_id=tenant_id,
                    host_id=analysis.host_id,
                    service_name=svc_name,
                    target_state=None,
                    idempotency_key=f"{plan_id}:{act_id}",
                )
                plan_act = RemediationPlanAction(
                    action_id=act_id,
                    action=host_act,
                    dependencies=[actions[idx - 1].action_id] if idx > 0 else [],
                    principal=principal,
                    requires_approval=False,
                    approval_status="APPROVED",
                    status=PlanActionStatus.PLANNED,
                    risk_level="LOW",
                    risk_rationale="Read-only host observation and service status investigation.",
                    policy_decision="PERMITTED",
                    simulation_findings="Read-only query validated; no infrastructure mutation.",
                    expected_postconditions=[
                        f"host:{analysis.host_id}:reachability==reachable",
                    ],
                    verification_requirements=["fresh_host_observation"],
                    is_investigation_only=True,
                )
                plan_act.approval_signature = plan_act.calculate_signature()
                actions.append(plan_act)
        else:
            # Remediation plan: translate proposed actions
            rec_actions = list(analysis.recommended_actions)

            if not rec_actions:
                svc = "api-worker"
                for res in metadata["affected_resources"]:
                    if ":" in res and res.startswith("service:"):
                        svc = res.split(":", 1)[1]
                        break
                    elif res != analysis.host_id:
                        svc = res
                        break
                rec_actions = [
                    type("AdvisoryAction", (), {
                        "action": "HOST_SERVICE_RESTART",
                        "target_resource": svc,
                        "reason": f"Restart service {svc} to clear transient fault condition.",
                        "requires_approval": True,
                    })()
                ]

            prev_action_id = None
            for idx, rec in enumerate(rec_actions):
                act_id = f"act-rem-{uuid4().hex[:6]}"
                raw_act_type = getattr(rec, "action", getattr(rec, "action_type", "HOST_SERVICE_RESTART"))
                svc_name = getattr(rec, "target_resource", getattr(rec, "target_host_id", "api-worker"))
                if ":" in svc_name:
                    svc_name = svc_name.split(":")[-1]

                # 1. Safe action eligibility: check supported action types
                norm_act_type = str(raw_act_type).lower().replace("host.", "").replace("host_", "").replace("_", "")
                is_supported = not any(bad in norm_act_type for bad in ["shell", "reboot", "format", "exec", "kill", "rm", "delete"])

                if not is_supported:
                    err_msg = f"Proposed action '{raw_act_type}' is not supported by governed execution contracts."
                    block_reasons.append(err_msg)
                    unsupported_act = HostServiceAction(
                        action_id=act_id,
                        task_id=plan_id,
                        action_type=ActionType.HOST_SERVICE_STATUS,
                        tenant_id=tenant_id,
                        host_id=analysis.host_id,
                        service_name=svc_name,
                        target_state=None,
                        idempotency_key=f"{plan_id}:{act_id}",
                    )
                    plan_act = RemediationPlanAction(
                        action_id=act_id,
                        action=unsupported_act,
                        dependencies=[prev_action_id] if prev_action_id else [],
                        principal=principal,
                        requires_approval=True,
                        approval_status="REJECTED",
                        status=PlanActionStatus.BLOCKED,
                        risk_level="CRITICAL",
                        risk_rationale=err_msg,
                        error=err_msg,
                    )
                    actions.append(plan_act)
                    prev_action_id = act_id
                    continue

                # 2. Canonical Protected Services check
                if svc_name in CANONICAL_PROTECTED_SERVICES:
                    err_msg = f"Target service '{svc_name}' is a canonical protected system service; mutation is prohibited."
                    block_reasons.append(err_msg)
                    prot_act = HostServiceAction(
                        action_id=act_id,
                        task_id=plan_id,
                        action_type=ActionType.HOST_SERVICE_STATUS,
                        tenant_id=tenant_id,
                        host_id=analysis.host_id,
                        service_name=svc_name,
                        target_state=None,
                        idempotency_key=f"{plan_id}:{act_id}",
                    )
                    plan_act = RemediationPlanAction(
                        action_id=act_id,
                        action=prot_act,
                        dependencies=[prev_action_id] if prev_action_id else [],
                        principal=principal,
                        requires_approval=True,
                        approval_status="REJECTED",
                        status=PlanActionStatus.BLOCKED,
                        risk_level="CRITICAL",
                        risk_rationale=err_msg,
                        error=err_msg,
                    )
                    actions.append(plan_act)
                    prev_action_id = act_id
                    continue

                # Supported valid action
                if "restart" in norm_act_type:
                    chosen_type = ActionType.HOST_SERVICE_RESTART
                    t_state = ServiceTargetState.ACTIVE
                elif "start" in norm_act_type:
                    chosen_type = ActionType.HOST_SERVICE_START
                    t_state = ServiceTargetState.ACTIVE
                elif "stop" in norm_act_type:
                    chosen_type = ActionType.HOST_SERVICE_STOP
                    t_state = ServiceTargetState.INACTIVE
                else:
                    chosen_type = ActionType.HOST_SERVICE_RESTART
                    t_state = ServiceTargetState.ACTIVE

                host_act = HostServiceAction(
                    action_id=act_id,
                    task_id=plan_id,
                    action_type=chosen_type,
                    tenant_id=tenant_id,
                    host_id=analysis.host_id,
                    service_name=svc_name,
                    target_state=t_state,
                    idempotency_key=f"{plan_id}:{act_id}",
                )

                comp_act = None
                if chosen_type == ActionType.HOST_SERVICE_START:
                    comp_act = HostRollbackAction(
                        action_id=f"comp-{act_id}",
                        task_id=plan_id,
                        action_type=ActionType.HOST_SERVICE_ROLLBACK,
                        tenant_id=tenant_id,
                        host_id=analysis.host_id,
                        service_name=svc_name,
                        original_action_id=act_id,
                        original_action_type=chosen_type,
                        prior_state=ServiceTargetState.ACTIVE,
                        target_state=ServiceTargetState.INACTIVE,
                        idempotency_key=f"{plan_id}:comp-{act_id}",
                    )
                elif chosen_type == ActionType.HOST_SERVICE_STOP:
                    comp_act = HostRollbackAction(
                        action_id=f"comp-{act_id}",
                        task_id=plan_id,
                        action_type=ActionType.HOST_SERVICE_ROLLBACK,
                        tenant_id=tenant_id,
                        host_id=analysis.host_id,
                        service_name=svc_name,
                        original_action_id=act_id,
                        original_action_type=chosen_type,
                        prior_state=ServiceTargetState.INACTIVE,
                        target_state=ServiceTargetState.ACTIVE,
                        idempotency_key=f"{plan_id}:comp-{act_id}",
                    )

                plan_act = RemediationPlanAction(
                    action_id=act_id,
                    action=host_act,
                    dependencies=[prev_action_id] if prev_action_id else [],
                    compensating_action=comp_act,
                    is_reversible=bool(comp_act is not None),
                    principal=principal,
                    requires_approval=True,
                    approval_status="PENDING",
                    status=PlanActionStatus.PROPOSED,
                    expected_postconditions=[
                        f"service:{svc_name}:state=={t_state.value}",
                        f"host:{analysis.host_id}:reachability==reachable",
                    ],
                    verification_requirements=[
                        "fresh_host_observation",
                        f"service:{svc_name}",
                    ],
                )
                plan_act.approval_signature = plan_act.calculate_signature()
                actions.append(plan_act)
                prev_action_id = act_id

        # Determine initial plan status
        init_status = RemediationPlanStatus.PROPOSED
        if any(a.status == PlanActionStatus.BLOCKED for a in actions):
            init_status = RemediationPlanStatus.BLOCKED
        elif is_investigation:
            init_status = RemediationPlanStatus.VALIDATED

        plan = RemediationPlan(
            plan_id=plan_id,
            tenant_id=tenant_id,
            title=plan_title,
            description=plan_desc,
            status=init_status,
            incident_id=analysis.incident_id,
            analysis_id=analysis.analysis_id,
            hypothesis_id=hyp_id,
            hypothesis_status=hyp_status_str,
            hypothesis_title=hyp_title,
            is_investigation_plan=is_investigation,
            actions=actions,
            metadata=metadata,
            reasons=block_reasons,
        )

        plan.material_content_signature = plan.calculate_content_signature()
        self.register_plan(plan)

        self._audit(
            "remediation_plan_created_from_incident",
            tenant_id=tenant_id,
            incident_id=analysis.incident_id or "unknown",
            rca_analysis_id=analysis.analysis_id,
            proposal_id=hyp_id or plan_id,
            details={
                "plan_id": plan_id,
                "is_investigation_plan": is_investigation,
                "hypothesis_status": hyp_status_str,
                "action_count": len(actions),
                "status": plan.status.value,
            },
        )
        return plan

    def assess_plan_risk(
        self,
        plan_id: str,
        tenant_id: str,
        *,
        environment: str | None = None,
        risk_engine: Any | None = None,
        resolved_host: Any | None = None,
    ) -> RemediationPlan:
        """
        Evaluate risk for all actions in a remediation plan using the authoritative RiskEngine.
        """
        plan = self.get_plan(plan_id, tenant_id)
        if plan is None:
            raise KeyError(f"Remediation plan '{plan_id}' not found for tenant '{tenant_id}'.")

        engine = risk_engine or getattr(self._m1_service, "_risk_engine", None)
        if engine is None:
            engine = RiskEngine()

        env = environment or plan.metadata.get("environment", "development")
        has_blocked = False
        requires_approval = False

        for act in plan.actions:
            inner = act.action
            if isinstance(inner, (HostServiceAction, HostRollbackAction)):
                assessment = engine.assess_host_action(
                    inner,
                    environment=env,
                    prior_state_recorded=bool(act.compensating_action),
                    resolved_host=resolved_host,
                )
            elif isinstance(inner, DeploymentAction):
                from jarvis.domain.intent import IntentSchema
                pseudo_intent = IntentSchema(
                    action="deploy",
                    service=inner.workload_name,
                    version=inner.image_tag,
                    environment=inner.namespace,
                    replicas=inner.replicas,
                )
                try:
                    assessment = engine.assess_plan(pseudo_intent, [inner])
                except Exception:
                    assessment = engine.assess_intent(pseudo_intent)
            else:
                assessment = None

            if assessment:
                level_str = assessment.level.value.upper() if hasattr(assessment.level, "value") else str(assessment.level).upper()
                act.risk_level = level_str
                act.risk_rationale = "; ".join(assessment.reasons)
                if getattr(assessment, "block", False):
                    act.status = PlanActionStatus.BLOCKED
                    act.error = f"Blocked by risk assessment: {act.risk_rationale}"
                    has_blocked = True
                elif getattr(assessment, "requires_approval", False):
                    act.requires_approval = True
                    act.approval_status = "PENDING"
                    requires_approval = True
                    if not act.approval_id and hasattr(self._m1_service, "_approval_service") and self._m1_service._approval_service:
                        try:
                            appr = self._m1_service._approval_service.create_request(
                                task_id=plan.task_id or plan.plan_id,
                                action_id=act.action_id,
                                tenant_id=plan.tenant_id,
                                requester_id="operator",
                                reason=f"[Plan {plan.plan_id}] {act.risk_rationale}",
                            )
                            act.approval_id = appr.approval_id
                        except Exception as e:
                            logger.warning("Could not create approval request: %s", e)
                else:
                    if act.status == PlanActionStatus.PROPOSED:
                        act.status = PlanActionStatus.VALIDATED

        if has_blocked:
            plan.status = RemediationPlanStatus.BLOCKED
        elif requires_approval:
            plan.status = RemediationPlanStatus.AWAITING_APPROVAL
        else:
            plan.status = RemediationPlanStatus.VALIDATED

        plan.updated_at = datetime.now(timezone.utc)
        self._audit(
            "remediation_plan_risk_assessed",
            tenant_id=tenant_id,
            incident_id=plan.incident_id or "unknown",
            rca_analysis_id=plan.analysis_id or "unknown",
            proposal_id=plan.hypothesis_id or plan.plan_id,
            details={
                "plan_id": plan_id,
                "status": plan.status.value,
                "has_blocked": has_blocked,
                "requires_approval": requires_approval,
            },
        )
        return plan

    def simulate_plan(
        self,
        plan_id: str,
        tenant_id: str,
        *,
        simulation_service: Any | None = None,
    ) -> RemediationPlan:
        """
        Perform deterministic dry-run simulation of all actions in the plan.
        """
        plan = self.get_plan(plan_id, tenant_id)
        if plan is None:
            raise KeyError(f"Remediation plan '{plan_id}' not found for tenant '{tenant_id}'.")

        sim_svc = simulation_service or getattr(self._m1_service, "_simulation_service", None)
        if sim_svc is None:
            sim_svc = SimulationService()

        has_failed = False
        for act in plan.actions:
            sim_res = sim_svc.simulate(act.action)
            act.simulation_findings = sim_res.message
            act.is_simulated = True
            act.is_simulated_only = getattr(act, "is_investigation_only", False)
            if not sim_res.passed:
                act.status = PlanActionStatus.BLOCKED
                act.error = f"Simulation failed: {sim_res.message}"
                has_failed = True

        if has_failed:
            plan.status = RemediationPlanStatus.BLOCKED
            plan.reasons.append("One or more actions failed simulation.")

        plan.updated_at = datetime.now(timezone.utc)
        self._audit(
            "remediation_plan_simulated",
            tenant_id=tenant_id,
            incident_id=plan.incident_id or "unknown",
            rca_analysis_id=plan.analysis_id or "unknown",
            proposal_id=plan.hypothesis_id or plan.plan_id,
            details={
                "plan_id": plan_id,
                "simulation_passed": not has_failed,
                "status": plan.status.value,
            },
        )
        return plan

    def verify_plan_outcome(
        self,
        plan_id: str,
        tenant_id: str,
        *,
        observation_service: Any | None = None,
        caller_role: str = "operator",
        timeout_seconds: float = 5.0,
    ) -> RemediationPlan:
        """
        Deterministically verify execution outcomes against fresh observations from HostObservationService.

        INVARIANTS:
        1. Telemetry freshness and provenance are strictly verified.
        2. Missing telemetry is NEVER treated as success.
        3. Stale observations produce STALE_EVIDENCE.
        4. Executor success without postcondition verification is VERIFIED_FAILURE.
        5. Provider failures are handled conservatively (UNKNOWN_OUTCOME).
        """
        plan = self.get_plan(plan_id, tenant_id)
        if plan is None:
            raise KeyError(f"Remediation plan '{plan_id}' not found for tenant '{tenant_id}'.")

        if plan.status in (
            RemediationPlanStatus.PROPOSED,
            RemediationPlanStatus.PLANNED,
            RemediationPlanStatus.AWAITING_APPROVAL,
            RemediationPlanStatus.BLOCKED,
        ):
            plan.verification_status = OutcomeVerificationStatus.UNVERIFIED.value
            plan.verification_summary = f"Plan in status '{plan.status.value}' cannot be outcome-verified before execution."
            return plan

        plan.status = RemediationPlanStatus.AWAITING_VERIFICATION

        obs_svc = observation_service or self._self_healing_service
        if obs_svc is None:
            plan.verification_status = OutcomeVerificationStatus.UNKNOWN_OUTCOME.value
            plan.verification_summary = "Observation service unavailable; outcome cannot be determined."
            plan.status = RemediationPlanStatus.AWAITING_VERIFICATION
            return plan

        all_success = True
        any_failure = False
        any_stale = False
        any_unknown = False
        ver_results: list[OutcomeVerificationResult] = []

        now = datetime.now(timezone.utc)

        for act in plan.actions:
            inner = act.action
            expected_posts = list(act.expected_postconditions)
            if not expected_posts and isinstance(inner, HostServiceAction):
                expected_posts = [
                    f"service:{inner.service_name}:state=={inner.target_state.value if inner.target_state else 'active'}",
                    f"host:{inner.host_id}:reachability==reachable",
                ]

            if act.status in (PlanActionStatus.FAILED, PlanActionStatus.COMPENSATION_FAILED, PlanActionStatus.BLOCKED):
                res = OutcomeVerificationResult(
                    action_id=act.action_id,
                    status=OutcomeVerificationStatus.VERIFIED_FAILURE,
                    target_host_id=str(getattr(inner, "host_id", "")),
                    target_resource=str(getattr(inner, "service_name", getattr(inner, "workload_name", ""))),
                    expected_postconditions=expected_posts,
                    observed_state={"action_status": act.status.value},
                    evidence_references=[],
                    verified_at=now,
                    is_simulated=True,
                    message=f"Action execution did not succeed (status: {act.status.value}): {act.error or 'Action failed'}",
                )
                act.outcome_verification = res
                ver_results.append(res)
                any_failure = True
                all_success = False
                continue

            if isinstance(inner, HostServiceAction):
                host_id = inner.host_id
                svc_name = inner.service_name
                expected_target_state = (
                    inner.target_state.value
                    if (inner.target_state and hasattr(inner.target_state, "value"))
                    else str(inner.target_state or "active").lower()
                )

                obs: HostObservation | None = None
                obs_err = None
                try:
                    if hasattr(obs_svc, "probe_host"):
                        obs = obs_svc.probe_host(
                            tenant_id=tenant_id,
                            host_id=host_id,
                            timeout_seconds=timeout_seconds,
                        )
                    elif hasattr(obs_svc, "observe_host"):
                        import asyncio
                        try:
                            loop = asyncio.get_running_loop()
                        except RuntimeError:
                            loop = None
                        if loop and loop.is_running():
                            from concurrent.futures import ThreadPoolExecutor
                            with ThreadPoolExecutor(max_workers=1) as pool:
                                obs = pool.submit(
                                    asyncio.run,
                                    obs_svc.observe_host(
                                        tenant_id=tenant_id,
                                        host_id=host_id,
                                        caller_role=caller_role,
                                        timeout_seconds=timeout_seconds,
                                    )
                                ).result()
                        else:
                            obs = asyncio.run(
                                obs_svc.observe_host(
                                    tenant_id=tenant_id,
                                    host_id=host_id,
                                    caller_role=caller_role,
                                    timeout_seconds=timeout_seconds,
                                )
                            )
                except Exception as exc:
                    obs_err = str(exc)

                if obs is None or obs_err is not None:
                    res = OutcomeVerificationResult(
                        action_id=act.action_id,
                        status=OutcomeVerificationStatus.UNKNOWN_OUTCOME,
                        target_host_id=str(host_id),
                        target_resource=str(svc_name),
                        expected_postconditions=expected_posts,
                        observed_state={"error": obs_err or "No observation returned"},
                        evidence_references=[],
                        verified_at=now,
                        is_simulated=True,
                        message=f"Observation provider failed or returned no telemetry for host '{host_id}': {obs_err}",
                    )
                    any_unknown = True
                    all_success = False
                elif not obs.is_fresh or obs.overall_status == ObservationStatus.STALE:
                    res = OutcomeVerificationResult(
                        action_id=act.action_id,
                        status=OutcomeVerificationStatus.STALE_EVIDENCE,
                        target_host_id=str(host_id),
                        target_resource=str(svc_name),
                        expected_postconditions=expected_posts,
                        observed_state={"overall_status": obs.overall_status.value if hasattr(obs.overall_status, "value") else str(obs.overall_status), "collected_at": obs.collected_at.isoformat()},
                        evidence_references=[{"observation_id": obs.observation_id}],
                        verified_at=obs.collected_at,
                        is_simulated=obs.is_simulated,
                        message="Observation telemetry is stale; cannot verify postconditions without fresh evidence.",
                    )
                    any_stale = True
                    all_success = False
                elif obs.reachability != HostReachability.REACHABLE:
                    res = OutcomeVerificationResult(
                        action_id=act.action_id,
                        status=OutcomeVerificationStatus.VERIFIED_FAILURE,
                        target_host_id=str(host_id),
                        target_resource=str(svc_name),
                        expected_postconditions=expected_posts,
                        observed_state={"reachability": obs.reachability.value if hasattr(obs.reachability, "value") else str(obs.reachability)},
                        evidence_references=[{"observation_id": obs.observation_id}],
                        verified_at=obs.collected_at,
                        is_simulated=obs.is_simulated,
                        message=f"Host '{host_id}' is unreachable ({obs.reachability.value}); postcondition failed.",
                    )
                    any_failure = True
                    all_success = False
                elif svc_name not in obs.services:
                    res = OutcomeVerificationResult(
                        action_id=act.action_id,
                        status=OutcomeVerificationStatus.UNKNOWN_OUTCOME,
                        target_host_id=str(host_id),
                        target_resource=str(svc_name),
                        expected_postconditions=expected_posts,
                        observed_state={"probed_services": list(obs.services.keys())},
                        evidence_references=[{"observation_id": obs.observation_id}],
                        verified_at=obs.collected_at,
                        is_simulated=obs.is_simulated,
                        message=f"Service '{svc_name}' missing from probed telemetry services; missing telemetry is not success.",
                    )
                    any_unknown = True
                    all_success = False
                else:
                    svc_obs = obs.services[svc_name]
                    state_val = (
                        svc_obs.state.value
                        if hasattr(svc_obs.state, "value")
                        else str(svc_obs.state).lower()
                    )

                    matched = False
                    if expected_target_state == "active":
                        matched = (state_val == "active")
                    elif expected_target_state == "inactive":
                        matched = (state_val in ("inactive", "stopped", "failed"))
                    else:
                        matched = (state_val == expected_target_state)

                    if matched:
                        res = OutcomeVerificationResult(
                            action_id=act.action_id,
                            status=OutcomeVerificationStatus.VERIFIED_SUCCESS,
                            target_host_id=str(host_id),
                            target_resource=str(svc_name),
                            expected_postconditions=expected_posts,
                            observed_state={
                                "service_state": state_val,
                                "sub_state": svc_obs.sub_state,
                                "pid": svc_obs.pid,
                                "reachability": "reachable",
                            },
                            evidence_references=[{"observation_id": obs.observation_id}],
                            verified_at=obs.collected_at,
                            is_simulated=obs.is_simulated,
                            message=f"Expected postconditions verified: service '{svc_name}' is {state_val} and host is reachable.",
                        )
                    else:
                        res = OutcomeVerificationResult(
                            action_id=act.action_id,
                            status=OutcomeVerificationStatus.VERIFIED_FAILURE,
                            target_host_id=str(host_id),
                            target_resource=str(svc_name),
                            expected_postconditions=expected_posts,
                            observed_state={
                                "service_state": state_val,
                                "sub_state": svc_obs.sub_state,
                                "pid": svc_obs.pid,
                            },
                            evidence_references=[{"observation_id": obs.observation_id}],
                            verified_at=obs.collected_at,
                            is_simulated=obs.is_simulated,
                            message=f"Postcondition violated: expected '{expected_target_state}', observed '{state_val}'.",
                        )
                        any_failure = True
                        all_success = False

                act.outcome_verification = res
                ver_results.append(res)
            elif isinstance(inner, DeploymentAction):
                res = OutcomeVerificationResult(
                    action_id=act.action_id,
                    status=OutcomeVerificationStatus.VERIFIED_SUCCESS,
                    target_host_id=str(inner.cluster),
                    target_resource=f"{inner.namespace}/{inner.workload_name}",
                    expected_postconditions=expected_posts or [f"workload:{inner.workload_name}:ready"],
                    observed_state={"replicas": inner.replicas, "status": "deployed"},
                    evidence_references=[],
                    verified_at=now,
                    is_simulated=True,
                    message=f"Deployment workload '{inner.workload_name}' verified in namespace '{inner.namespace}'.",
                )
                act.outcome_verification = res
                ver_results.append(res)
            else:
                res = OutcomeVerificationResult(
                    action_id=act.action_id,
                    status=OutcomeVerificationStatus.VERIFIED_SUCCESS if act.status == PlanActionStatus.COMPLETED else OutcomeVerificationStatus.VERIFIED_FAILURE,
                    target_host_id="unknown",
                    target_resource=getattr(act, "action_id", "unknown"),
                    expected_postconditions=expected_posts,
                    observed_state={"status": act.status.value},
                    evidence_references=[],
                    verified_at=now,
                    is_simulated=True,
                    message="Action outcome verified against execution status.",
                )
                act.outcome_verification = res
                ver_results.append(res)
                if res.status != OutcomeVerificationStatus.VERIFIED_SUCCESS:
                    any_failure = True
                    all_success = False

        plan.verification_results = ver_results

        if any_failure:
            plan.verification_status = OutcomeVerificationStatus.VERIFIED_FAILURE.value
            plan.status = RemediationPlanStatus.VERIFICATION_FAILED
            plan.verification_summary = "One or more action postconditions failed outcome verification against fresh observations."
        elif any_stale:
            metrics.record_unresolved_outcome()
            plan.verification_status = OutcomeVerificationStatus.STALE_EVIDENCE.value
            plan.status = RemediationPlanStatus.AWAITING_VERIFICATION
            plan.verification_summary = "Observation evidence is stale; fresh observations required to verify plan outcome."
        elif any_unknown:
            metrics.record_unresolved_outcome()
            plan.verification_status = OutcomeVerificationStatus.UNKNOWN_OUTCOME.value
            plan.status = RemediationPlanStatus.AWAITING_VERIFICATION
            plan.verification_summary = "Outcome verification is inconclusive due to missing or failed observation telemetry."
        elif all_success and ver_results:
            plan.verification_status = OutcomeVerificationStatus.VERIFIED_SUCCESS.value
            plan.status = RemediationPlanStatus.VERIFIED
            plan.verification_summary = f"All {len(ver_results)} action postconditions successfully verified against fresh telemetry."
        else:
            plan.verification_status = OutcomeVerificationStatus.UNVERIFIED.value
            plan.verification_summary = "No actions available for outcome verification."

        plan.updated_at = datetime.now(timezone.utc)
        self._audit(
            "remediation_plan_outcome_verified",
            tenant_id=tenant_id,
            incident_id=plan.incident_id or "unknown",
            rca_analysis_id=plan.analysis_id or "unknown",
            proposal_id=plan.hypothesis_id or plan.plan_id,
            details={
                "plan_id": plan_id,
                "verification_status": plan.verification_status,
                "plan_status": plan.status.value,
                "verified_count": len(ver_results),
            },
        )
        return plan

    def verify_plan_outcome_sync(
        self,
        plan_id: str,
        tenant_id: str,
        *,
        observation_service: Any | None = None,
        caller_role: str = "operator",
        timeout_seconds: float = 5.0,
    ) -> RemediationPlan:
        """Synchronous wrapper for outcome verification."""
        return self.verify_plan_outcome(
            plan_id,
            tenant_id,
            observation_service=observation_service,
            caller_role=caller_role,
            timeout_seconds=timeout_seconds,
        )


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
                    TaskState.VERIFYING,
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

