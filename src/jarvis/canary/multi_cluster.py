"""
M8 Phase 5 — Governed Multi-Cluster Canary Coordinator.

Provides coordinated progressive delivery across multiple target clusters,
maintaining:
1. Strict tenant isolation (all participating clusters must belong to the tenant).
2. Sole authority preservation:
   - CanaryEvaluator remains sole authority on stage decisions.
   - RecoveryEvaluator remains sole authority on baseline health recovery.
   - ExecutionController remains sole actuator.
3. Progression strategies:
   - SEQUENTIAL (Canary Wave): Stage-by-stage progression in Cluster 1 to 100%
     before Cluster 2 is actuated. If Cluster 1 aborts, Cluster 2 is NEVER touched,
     strictly containing blast radius.
   - COORDINATED (Lockstep): All participating clusters progress stage-by-stage
     together. A failure or SLI breach in ANY cluster halts progression and triggers
     coordinated abort and recovery across all active clusters.
4. Independent cluster health & SLI conformance (no stochastic global-SLO blending).
5. Safe traffic restoration during abort/recovery (traffic reset to 0% canary, 100% stable).
6. Deterministic interrupted-workflow reconciliation without duplicate execution.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
import threading
from typing import Any
from uuid import uuid4

from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.domain.actions import DeploymentAction
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.canary import (
    CanaryRollout,
    ClusterCanaryStatus,
    MultiClusterCanaryAggregate,
    MultiClusterCanaryPlan,
    MultiClusterProgressionStrategy,
    MultiClusterRolloutState,
    RolloutPreconditionError,
    RolloutStage,
    RolloutState,
    SLIMetricStatus,
    StageDecision,
    ensure_utc,
)
from jarvis.domain.cluster import (
    ClusterDisabledError,
    ClusterNotFoundError,
    ClusterUnauthorizedError,
)
from jarvis.domain.dependency_safety import DependencySafetyContext
from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.intent import IntentSchema
from jarvis.domain.policy import PolicyDecisionType
from jarvis.domain.risk import RiskAssessment, RiskLevel

logger = logging.getLogger("jarvis.canary.multi_cluster")


class MultiClusterCanaryCoordinator:
    """
    Governed orchestrator for multi-cluster progressive canary rollouts.

    Coordinates individual single-cluster CanaryRollout instances via
    CanaryRolloutCoordinator while enforcing tenant boundaries, blast-radius
    containment, and coordinated safety invariants.
    """

    def __init__(
        self,
        coordinator: CanaryRolloutCoordinator | None = None,
        cluster_repository: Any | None = None,
        rollout_repo: PostgresCanaryRolloutRepository | None = None,
        *,
        canary_coordinator: CanaryRolloutCoordinator | None = None,
        canary_repo: PostgresCanaryRolloutRepository | None = None,
        telemetry_resolver: Any | None = None,
        risk_engine: Any | None = None,
        policy_engine: Any | None = None,
        approval_service: Any | None = None,
        simulation_service: Any | None = None,
        task_state_machine: Any | None = None,
    ) -> None:
        self._coordinator = coordinator or canary_coordinator
        if self._coordinator is None:
            raise ValueError("coordinator (or canary_coordinator) must be provided.")
        self._cluster_repo = cluster_repository
        self._rollout_repo = (
            rollout_repo
            or canary_repo
            or getattr(self._coordinator, "_rollout_repo", None)
        )
        self._telemetry_resolver = telemetry_resolver
        if self._telemetry_resolver is not None:
            tc = getattr(self._coordinator, "telemetry_collector", None) or getattr(self._coordinator, "_telemetry_collector", None)
            if tc is not None:
                tc.telemetry_resolver = self._telemetry_resolver
        self._risk_engine = risk_engine
        self._policy_engine = policy_engine
        self._approval_service = approval_service
        self._simulation_service = simulation_service
        self._task_state_machine = task_state_machine
        self._plans: dict[str, MultiClusterCanaryPlan] = {}
        self._aggregates: dict[str, MultiClusterCanaryAggregate] = {}
        self._lock = threading.RLock()

    def create_multi_cluster_rollout(
        self,
        plan: MultiClusterCanaryPlan,
    ) -> MultiClusterCanaryAggregate:
        """
        Validate plan and initialize multi-cluster canary rollout under deterministic governance.

        Validates all participating clusters against tenant ownership and health.
        Evaluates risk assessment, policy engine rules, and dry-run simulation.
        If approval is required, creates an ApprovalRequest and leaves rollout in
        AWAITING_APPROVAL without actuating infrastructure.
        Only un-gated or approved rollouts trigger infrastructure actuation.
        """
        if not plan.clusters:
            raise ValueError("Multi-cluster plan must specify at least one target cluster.")

        # Deduplicate while preserving order
        unique_clusters: list[str] = []
        for c in plan.clusters:
            if c not in unique_clusters:
                unique_clusters.append(c)

        # Validate cluster registrations and tenant isolation if repository is provided
        if self._cluster_repo is not None:
            for cluster_name in unique_clusters:
                # Check by name or id within tenant
                cluster = None
                if hasattr(self._cluster_repo, "get_by_name"):
                    cluster = self._cluster_repo.get_by_name(cluster_name, tenant_id=plan.tenant_id)
                if cluster is None and hasattr(self._cluster_repo, "get"):
                    cluster = self._cluster_repo.get(cluster_name, tenant_id=plan.tenant_id)

                if cluster is None:
                    raise ClusterNotFoundError(
                        f"Cluster '{cluster_name}' not found for tenant '{plan.tenant_id}'."
                    )
                if not getattr(cluster, "enabled", True):
                    raise ClusterDisabledError(
                        f"Cluster '{cluster_name}' is disabled."
                    )
                if getattr(cluster, "environment", None) and cluster.environment != plan.environment:
                    raise ClusterUnauthorizedError(
                        f"Cluster '{cluster_name}' environment '{cluster.environment}' "
                        f"does not match plan environment '{plan.environment}'."
                    )

        now = datetime.now(timezone.utc)
        statuses: dict[str, ClusterCanaryStatus] = {
            c: ClusterCanaryStatus(
                cluster=c,
                state=RolloutState.CREATED,
                current_stage=RolloutStage.STAGE_1_CANARY_10,
                updated_at=now,
            )
            for c in unique_clusters
        }

        # Ensure plan fingerprint is populated
        if not plan.plan_fingerprint:
            plan.plan_fingerprint = plan.compute_fingerprint()

        # Governance: Risk, Policy, Simulation, and Approval Assessment
        risk_level = None
        governance_reasons: list[str] = []
        requires_approval = False
        approval_id = None
        approval_status = None
        simulation_passed = None

        if self._risk_engine is not None:
            intent = IntentSchema(
                request_id=plan.plan_id,
                tenant_id=plan.tenant_id,
                user_id=plan.operator_id or "operator",
                action="deploy",
                service=plan.workload_name,
                environment=plan.environment,
                version=plan.target_image,
            )
            actions = [
                DeploymentAction(
                    action_id=f"act-{plan.plan_id}-{c}",
                    tenant_id=plan.tenant_id,
                    task_id=f"task-{plan.plan_id}",
                    idempotency_key=f"idemp-{plan.plan_id}-{c}",
                    workload_name=plan.workload_name,
                    image_repository=plan.workload_name,
                    image_tag=plan.target_image,
                    namespace=plan.namespace,
                    cluster=c,
                    replicas=1,
                    requested_by=uuid4(),
                )
                for c in unique_clusters
            ]

            blast_class = (
                BlastRadiusClassification.MULTI_CLUSTER
                if len(unique_clusters) > 1
                else BlastRadiusClassification.CLUSTER
            )
            dep_context = DependencySafetyContext(
                tenant_id=plan.tenant_id,
                target_resource=plan.workload_name,
                target_workload=plan.workload_name,
                environment=plan.environment,
                blast_radius_classification=blast_class,
            )

            intent_risk = self._risk_engine.assess_intent(intent)
            plan_risk = self._risk_engine.assess_plan(
                intent,
                actions,
                dependency_context=dep_context,
            )

            risk_level = plan_risk.overall_risk_level.value
            for step in plan_risk.per_step_risk:
                for r in step.reasons:
                    if r not in governance_reasons:
                        governance_reasons.append(r)

            if plan.metadata.get("force_approval") or plan.metadata.get("require_approval"):
                requires_approval = True
                governance_reasons.append("Plan metadata explicitly mandates human approval gate.")
            elif intent_risk.requires_approval or plan_risk.requires_approval:
                requires_approval = True

            # Policy evaluation
            if self._policy_engine is not None:
                policy_risk = RiskAssessment(
                    level=plan_risk.overall_risk_level,
                    reasons=governance_reasons or ["Governed multi-cluster canary plan."],
                    requires_approval=requires_approval,
                    block=False,
                    autonomous_execution_allowed=(
                        plan_risk.overall_risk_level in {RiskLevel.LOW, RiskLevel.MEDIUM}
                        and not requires_approval
                    ),
                )
                policy_decision = self._policy_engine.evaluate(policy_risk)
                if policy_decision.decision == PolicyDecisionType.DENY:
                    aggregate = MultiClusterCanaryAggregate(
                        plan_id=plan.plan_id,
                        tenant_id=plan.tenant_id,
                        workload_name=plan.workload_name,
                        strategy=plan.strategy,
                        state=MultiClusterRolloutState.FAILED,
                        target_clusters=unique_clusters,
                        active_cluster_index=0,
                        cluster_statuses=statuses,
                        failure_reason=f"Policy denied rollout: {'; '.join(policy_decision.reasons)}",
                        plan_fingerprint=plan.plan_fingerprint,
                        risk_level=risk_level,
                        governance_reasons=governance_reasons,
                        created_at=now,
                        updated_at=now,
                    )
                    self._plans[plan.plan_id] = plan
                    self._aggregates[plan.plan_id] = aggregate
                    return aggregate

                if policy_decision.decision == PolicyDecisionType.REQUIRE_APPROVAL:
                    requires_approval = True
                    for r in policy_decision.reasons:
                        if r not in governance_reasons:
                            governance_reasons.append(r)

            # Simulation evaluation
            if self._simulation_service is not None:
                for c_name in unique_clusters:
                    cluster_obj = None
                    if self._cluster_repo is not None:
                        if hasattr(self._cluster_repo, "get_by_name"):
                            cluster_obj = self._cluster_repo.get_by_name(c_name, tenant_id=plan.tenant_id)
                        if cluster_obj is None and hasattr(self._cluster_repo, "get"):
                            cluster_obj = self._cluster_repo.get(c_name, tenant_id=plan.tenant_id)

                    action_c = DeploymentAction(
                        action_id=f"sim-{plan.plan_id}-{c_name}",
                        tenant_id=plan.tenant_id,
                        task_id=f"task-{plan.plan_id}",
                        idempotency_key=f"sim-idemp-{plan.plan_id}-{c_name}",
                        workload_name=plan.workload_name,
                        image_repository=plan.workload_name,
                        image_tag=plan.target_image,
                        namespace=plan.namespace,
                        cluster=c_name,
                        replicas=1,
                        requested_by=uuid4(),
                    )
                    sim_result = self._simulation_service.simulate(
                        action_c,
                        cluster=cluster_obj,
                        dependency_context=dep_context,
                    )
                    if not sim_result.passed:
                        aggregate = MultiClusterCanaryAggregate(
                            plan_id=plan.plan_id,
                            tenant_id=plan.tenant_id,
                            workload_name=plan.workload_name,
                            strategy=plan.strategy,
                            state=MultiClusterRolloutState.FAILED,
                            target_clusters=unique_clusters,
                            active_cluster_index=0,
                            cluster_statuses=statuses,
                            failure_reason=f"Simulation failed on cluster '{c_name}': {sim_result.message}",
                            plan_fingerprint=plan.plan_fingerprint,
                            risk_level=risk_level,
                            governance_reasons=governance_reasons,
                            simulation_passed=False,
                            created_at=now,
                            updated_at=now,
                        )
                        self._plans[plan.plan_id] = plan
                        self._aggregates[plan.plan_id] = aggregate
                        return aggregate
                simulation_passed = True

        if requires_approval:
            approval_reason = "; ".join(governance_reasons) or "Multi-cluster canary deployment requires operator approval."
            if self._approval_service is not None:
                approval = self._approval_service.create_request(
                    task_id=plan.plan_id,
                    action_id=f"mcplan-{plan.plan_id}",
                    tenant_id=plan.tenant_id,
                    requester_id=plan.operator_id or "operator",
                    reason=approval_reason,
                )
                approval_id = approval.approval_id
                approval_status = approval.status.value

            for s in statuses.values():
                s.state = RolloutState.AWAITING_APPROVAL
                s.progression_status = "waiting"

            aggregate = MultiClusterCanaryAggregate(
                plan_id=plan.plan_id,
                tenant_id=plan.tenant_id,
                workload_name=plan.workload_name,
                strategy=plan.strategy,
                state=MultiClusterRolloutState.AWAITING_APPROVAL,
                target_clusters=unique_clusters,
                active_cluster_index=0,
                cluster_statuses=statuses,
                plan_fingerprint=plan.plan_fingerprint,
                approval_id=approval_id,
                approval_status=approval_status,
                requires_approval=True,
                risk_level=risk_level,
                governance_reasons=governance_reasons,
                simulation_passed=simulation_passed,
                created_at=now,
                updated_at=now,
            )
            self._plans[plan.plan_id] = plan
            self._aggregates[plan.plan_id] = aggregate

            if self._task_state_machine is not None:
                try:
                    from jarvis.domain.task import ExecutionContext, TaskState
                    from jarvis.domain.policy import PolicyDecision
                    ctx = ExecutionContext(
                        actions=[
                            DeploymentAction(
                                action_id=f"act-{plan.plan_id}-{c}",
                                tenant_id=plan.tenant_id,
                                task_id=f"task-{plan.plan_id}",
                                idempotency_key=f"idemp-{plan.plan_id}-{c}",
                                workload_name=plan.workload_name,
                                image_repository=plan.workload_name,
                                image_tag=plan.target_image,
                                namespace=plan.namespace,
                                cluster=c,
                                replicas=1,
                                requested_by=uuid4(),
                            )
                            for c in unique_clusters
                        ],
                        policy_decision=PolicyDecision(
                            decision=PolicyDecisionType.REQUIRE_APPROVAL,
                            reasons=governance_reasons,
                            policy="multi-cluster-governance",
                        ),
                        requires_observation=True,
                    )
                    self._task_state_machine.transition(
                        plan.plan_id,
                        TaskState.AWAITING_APPROVAL,
                        tenant_id=plan.tenant_id,
                        execution_context=ctx,
                    )
                except Exception as e:
                    logger.debug("TaskStateMachine sync skipped: %s", e)

            # Execution blocked until approval is granted
            return aggregate

        # Not gated by approval: initialize aggregate in PROGRESSING state
        aggregate = MultiClusterCanaryAggregate(
            plan_id=plan.plan_id,
            tenant_id=plan.tenant_id,
            workload_name=plan.workload_name,
            strategy=plan.strategy,
            state=MultiClusterRolloutState.PROGRESSING,
            target_clusters=unique_clusters,
            active_cluster_index=0,
            cluster_statuses=statuses,
            plan_fingerprint=plan.plan_fingerprint,
            approval_id=None,
            approval_status=None,
            requires_approval=False,
            risk_level=risk_level,
            governance_reasons=governance_reasons,
            simulation_passed=simulation_passed,
            created_at=now,
            updated_at=now,
        )

        self._plans[plan.plan_id] = plan
        self._aggregates[plan.plan_id] = aggregate

        # Actuation based on strategy
        if plan.strategy == MultiClusterProgressionStrategy.SEQUENTIAL:
            # Sequential: Actuate first cluster only (Canary Wave)
            first_cluster = unique_clusters[0]
            ro = self._coordinator.create_rollout(
                tenant_id=plan.tenant_id,
                workload_name=plan.workload_name,
                target_image=plan.target_image,
                stable_image=plan.stable_image,
                namespace=plan.namespace,
                cluster=first_cluster,
                environment=plan.environment,
                observation_config=plan.observation_config,
                operator_id=plan.operator_id,
                metadata={
                    "multi_cluster_plan_id": plan.plan_id,
                    "plan_fingerprint": aggregate.plan_fingerprint,
                    "approval_id": aggregate.approval_id,
                    "approval_status": aggregate.approval_status,
                    "cluster": first_cluster,
                    "cluster_index": 0,
                    "strategy": plan.strategy.value,
                    "target_clusters": unique_clusters,
                    **plan.metadata,
                },
            )
            statuses[first_cluster].rollout_id = ro.rollout_id
            statuses[first_cluster].state = ro.current_state
            statuses[first_cluster].current_stage = ro.current_stage
            statuses[first_cluster].verified_weight = ro.verified_weight
            statuses[first_cluster].updated_at = now
        else:
            # Coordinated: Actuate all clusters simultaneously in lockstep
            for idx, c_name in enumerate(unique_clusters):
                ro = self._coordinator.create_rollout(
                    tenant_id=plan.tenant_id,
                    workload_name=plan.workload_name,
                    target_image=plan.target_image,
                    stable_image=plan.stable_image,
                    namespace=plan.namespace,
                    cluster=c_name,
                    environment=plan.environment,
                    observation_config=plan.observation_config,
                    operator_id=plan.operator_id,
                    metadata={
                        "multi_cluster_plan_id": plan.plan_id,
                        "plan_fingerprint": aggregate.plan_fingerprint,
                        "approval_id": aggregate.approval_id,
                        "approval_status": aggregate.approval_status,
                        "cluster": c_name,
                        "cluster_index": idx,
                        "strategy": plan.strategy.value,
                        "target_clusters": unique_clusters,
                        **plan.metadata,
                    },
                )
                statuses[c_name].rollout_id = ro.rollout_id
                statuses[c_name].state = ro.current_state
                statuses[c_name].current_stage = ro.current_stage
                statuses[c_name].verified_weight = ro.verified_weight
                statuses[c_name].updated_at = now

        return aggregate

    def get_multi_cluster_rollout(
        self,
        plan_id: str,
        tenant_id: str,
    ) -> MultiClusterCanaryAggregate | None:
        """
        Retrieve multi-cluster aggregate ensuring strict tenant isolation.
        Refreshes per-cluster status from underlying rollouts.
        """
        aggregate = self._aggregates.get(plan_id)
        if aggregate is None:
            # Attempt to reconstruct via reconciliation
            try:
                aggregate = self.reconcile_multi_cluster_rollout(plan_id, tenant_id)
            except Exception:
                return None

        if aggregate.tenant_id != tenant_id:
            logger.warning(
                "Tenant isolation violation: tenant '%s' attempted to access plan '%s' owned by '%s'",
                tenant_id,
                plan_id,
                aggregate.tenant_id,
            )
            return None

        self._sync_aggregate_statuses(aggregate)
        return aggregate

    def approve_multi_cluster_rollout(
        self,
        plan_id: str,
        approver_id: str,
        tenant_id: str,
        comment: str = "",
    ) -> MultiClusterCanaryAggregate:
        """
        Apply human approval to a multi-cluster canary plan awaiting approval,
        verifying tenant isolation, plan identity/fingerprint integrity, and approval state,
        then actuate the initial rollout wave.
        """
        with self._lock:
            aggregate = self.get_multi_cluster_rollout(plan_id, tenant_id)
            if aggregate is None:
                raise ValueError(f"Multi-cluster plan '{plan_id}' not found for tenant '{tenant_id}'.")

            if aggregate.tenant_id != tenant_id:
                raise ValueError("Tenant isolation violation: cannot approve rollout belonging to another tenant.")

            if aggregate.state != MultiClusterRolloutState.AWAITING_APPROVAL:
                raise ValueError(
                    f"Multi-cluster plan '{plan_id}' is in state '{aggregate.state.value}', not AWAITING_APPROVAL."
                )

            plan = self._plans.get(plan_id)
            if plan is None:
                self.reconcile_multi_cluster_rollout(plan_id, tenant_id)
                plan = self._plans.get(plan_id)

            if plan is not None and aggregate.plan_fingerprint:
                current_fp = plan.compute_fingerprint()
                if current_fp != aggregate.plan_fingerprint:
                    raise ValueError(
                        f"Material plan change detected for plan '{plan_id}': "
                        f"current plan fingerprint does not match approved specification. "
                        "Renewed risk assessment and approval required."
                    )

            # Record decision in ApprovalService if configured
            if self._approval_service is not None and aggregate.approval_id:
                try:
                    appr = self._approval_service.get(aggregate.approval_id, tenant_id=tenant_id)
                except KeyError:
                    raise ValueError(f"Approval request '{aggregate.approval_id}' not found for tenant '{tenant_id}'.")

                if appr.expires_at <= datetime.now(timezone.utc):
                    aggregate.state = MultiClusterRolloutState.FAILED
                    aggregate.failure_reason = f"Approval request '{aggregate.approval_id}' has expired."
                    raise ValueError(f"Approval request '{aggregate.approval_id}' has expired.")

                if appr.status == ApprovalStatus.PENDING:
                    appr = self._approval_service.approve(
                        approval_id=aggregate.approval_id,
                        approver_id=approver_id,
                        comment=comment,
                        tenant_id=tenant_id,
                    )
                elif appr.status != ApprovalStatus.APPROVED:
                    raise ValueError(
                        f"Approval request '{aggregate.approval_id}' is in state {appr.status.value}, cannot approve."
                    )

                aggregate.approval_status = appr.status.value

            now = datetime.now(timezone.utc)
            aggregate.state = MultiClusterRolloutState.PROGRESSING
            aggregate.updated_at = now

            # Actuate initial rollout wave based on strategy
            unique_clusters = aggregate.target_clusters
            statuses = aggregate.cluster_statuses
            if plan is None:
                raise ValueError(f"Multi-cluster plan definition for '{plan_id}' cannot be resolved for actuation.")

            if aggregate.strategy == MultiClusterProgressionStrategy.SEQUENTIAL:
                first_cluster = unique_clusters[0]
                ro = self._coordinator.create_rollout(
                    tenant_id=plan.tenant_id,
                    workload_name=plan.workload_name,
                    target_image=plan.target_image,
                    stable_image=plan.stable_image,
                    namespace=plan.namespace,
                    cluster=first_cluster,
                    environment=plan.environment,
                    observation_config=plan.observation_config,
                    operator_id=approver_id or plan.operator_id,
                    metadata={
                        "multi_cluster_plan_id": plan.plan_id,
                        "plan_fingerprint": aggregate.plan_fingerprint,
                        "approval_id": aggregate.approval_id,
                        "approval_status": aggregate.approval_status,
                        "cluster": first_cluster,
                        "cluster_index": 0,
                        "strategy": plan.strategy.value,
                        "target_clusters": unique_clusters,
                        **plan.metadata,
                    },
                )
                statuses[first_cluster].rollout_id = ro.rollout_id
                statuses[first_cluster].state = ro.current_state
                statuses[first_cluster].current_stage = ro.current_stage
                statuses[first_cluster].verified_weight = ro.verified_weight
                statuses[first_cluster].updated_at = now
            else:
                for idx, c_name in enumerate(unique_clusters):
                    ro = self._coordinator.create_rollout(
                        tenant_id=plan.tenant_id,
                        workload_name=plan.workload_name,
                        target_image=plan.target_image,
                        stable_image=plan.stable_image,
                        namespace=plan.namespace,
                        cluster=c_name,
                        environment=plan.environment,
                        observation_config=plan.observation_config,
                        operator_id=approver_id or plan.operator_id,
                        metadata={
                            "multi_cluster_plan_id": plan.plan_id,
                            "plan_fingerprint": aggregate.plan_fingerprint,
                            "approval_id": aggregate.approval_id,
                            "approval_status": aggregate.approval_status,
                            "cluster": c_name,
                            "cluster_index": idx,
                            "strategy": plan.strategy.value,
                            "target_clusters": unique_clusters,
                            **plan.metadata,
                        },
                    )
                    statuses[c_name].rollout_id = ro.rollout_id
                    statuses[c_name].state = ro.current_state
                    statuses[c_name].current_stage = ro.current_stage
                    statuses[c_name].verified_weight = ro.verified_weight
                    statuses[c_name].updated_at = now

            return aggregate

    def reject_multi_cluster_rollout(
        self,
        plan_id: str,
        approver_id: str,
        tenant_id: str,
        comment: str = "",
        reason: str = "",
    ) -> MultiClusterCanaryAggregate:
        """
        Reject a pending multi-cluster canary rollout, halting execution and setting state to FAILED.
        """
        with self._lock:
            effective_comment = comment or reason or "Operation rejected"
            aggregate = self.get_multi_cluster_rollout(plan_id, tenant_id)
            if aggregate is None:
                raise ValueError(f"Multi-cluster plan '{plan_id}' not found for tenant '{tenant_id}'.")

            if aggregate.tenant_id != tenant_id:
                raise ValueError("Tenant isolation violation: cannot reject rollout belonging to another tenant.")

            if self._approval_service is not None and aggregate.approval_id:
                try:
                    appr = self._approval_service.reject(
                        approval_id=aggregate.approval_id,
                        approver_id=approver_id,
                        comment=effective_comment,
                        tenant_id=tenant_id,
                    )
                    aggregate.approval_status = appr.status.value
                except Exception as e:
                    logger.warning("Failed to record rejection in approval service: %s", e)

            now = datetime.now(timezone.utc)
            aggregate.state = MultiClusterRolloutState.FAILED
            aggregate.failure_reason = f"Human approval rejected by '{approver_id}': {effective_comment}"
            aggregate.updated_at = now

            for s in aggregate.cluster_statuses.values():
                s.state = RolloutState.ABORTED
                s.error = "Plan rejected by approver"
                s.updated_at = now

            return aggregate

    def progress_multi_cluster_rollout(
        self,
        plan_id: str,
        tenant_id: str,
        *,
        operator_id: str | None = None,
    ) -> MultiClusterCanaryAggregate:
        """
        Progress the multi-cluster rollout according to its progression strategy.

        - In SEQUENTIAL: Checks active cluster. If COMPLETED, advances to the next cluster.
          If active cluster encounters failure/abort, halts immediately and sets
          PARTIAL_FAILURE_ABORTED without touching remaining clusters.
        - In COORDINATED: Checks all clusters. If all are ELIGIBLE_PROGRESSION, advances
          all in lockstep. If ANY cluster encounters failure/abort, halts and triggers
          governed abort and recovery across all remaining active clusters.
        """
        aggregate = self.get_multi_cluster_rollout(plan_id, tenant_id)
        if aggregate is None:
            raise ValueError(f"Multi-cluster plan '{plan_id}' not found for tenant '{tenant_id}'.")

        plan = self._plans.get(plan_id)
        if plan is None:
            self.reconcile_multi_cluster_rollout(plan_id, tenant_id)
            plan = self._plans.get(plan_id)

        # Terminal state guard
        if aggregate.state in [
            MultiClusterRolloutState.COMPLETED,
            MultiClusterRolloutState.ABORTED,
            MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED,
            MultiClusterRolloutState.FAILED,
        ]:
            return aggregate

        # Approval gate guard
        if aggregate.state == MultiClusterRolloutState.AWAITING_APPROVAL:
            logger.info("Multi-cluster rollout '%s' is awaiting human approval; cannot progress.", plan_id)
            return aggregate

        # Material change detection guard
        if plan is not None and aggregate.plan_fingerprint:
            current_fp = plan.compute_fingerprint()
            if current_fp != aggregate.plan_fingerprint:
                raise ValueError(
                    f"Material plan change detected for plan '{plan_id}': "
                    f"current plan fingerprint does not match approved specification. "
                    "Renewed risk assessment and approval required."
                )

        self._sync_aggregate_statuses(aggregate)
        now = datetime.now(timezone.utc)

        if aggregate.strategy == MultiClusterProgressionStrategy.SEQUENTIAL:
            active_idx = aggregate.active_cluster_index
            active_cluster = aggregate.target_clusters[active_idx]
            active_status = aggregate.cluster_statuses[active_cluster]

            # 1. Check for failure in active cluster (Blast Radius Containment)
            if active_status.state in [
                RolloutState.ABORT_INITIATED,
                RolloutState.RECOVERING,
                RolloutState.ABORTED,
                RolloutState.FAILED_INTERVENTION_REQUIRED,
                RolloutState.FAILED_PREFLIGHT,
            ]:
                aggregate.state = MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED
                aggregate.failure_reason = (
                    f"Cluster '{active_cluster}' failed with state {active_status.state.value}. "
                    "Sequential progression halted; subsequent clusters preserved untouched."
                )
                aggregate.updated_at = now
                logger.warning("Sequential canary failure contained: %s", aggregate.failure_reason)
                return aggregate

            # 2. Check if active cluster has completed successfully
            if active_status.state == RolloutState.COMPLETED:
                # Can we advance to next cluster?
                if active_idx + 1 < len(aggregate.target_clusters):
                    aggregate.active_cluster_index = active_idx + 1
                    next_cluster = aggregate.target_clusters[aggregate.active_cluster_index]
                    logger.info(
                        "Cluster '%s' completed. Launching next sequential canary in cluster '%s'",
                        active_cluster,
                        next_cluster,
                    )
                    # Actuate next cluster
                    if plan is not None:
                        ro = self._coordinator.create_rollout(
                            tenant_id=plan.tenant_id,
                            workload_name=plan.workload_name,
                            target_image=plan.target_image,
                            stable_image=plan.stable_image,
                            namespace=plan.namespace,
                            cluster=next_cluster,
                            environment=plan.environment,
                            observation_config=plan.observation_config,
                            operator_id=operator_id or plan.operator_id,
                            metadata={
                                "multi_cluster_plan_id": plan.plan_id,
                                "plan_fingerprint": aggregate.plan_fingerprint,
                                "approval_id": aggregate.approval_id,
                                "approval_status": aggregate.approval_status,
                                "cluster": next_cluster,
                                "cluster_index": aggregate.active_cluster_index,
                                "strategy": plan.strategy.value,
                                "target_clusters": aggregate.target_clusters,
                                **plan.metadata,
                            },
                        )
                        next_status = aggregate.cluster_statuses[next_cluster]
                        next_status.rollout_id = ro.rollout_id
                        next_status.state = ro.current_state
                        next_status.current_stage = ro.current_stage
                        next_status.verified_weight = ro.verified_weight
                        next_status.updated_at = now
                else:
                    # All clusters completed
                    aggregate.state = MultiClusterRolloutState.COMPLETED
                    aggregate.updated_at = now
                    logger.info("Multi-cluster canary rollout '%s' completed across all clusters.", plan_id)
                return aggregate

            # 2b. Check if active cluster is awaiting launch (e.g. after restart recovery)
            if active_status.rollout_id is None and active_status.state == RolloutState.CREATED:
                if plan is not None:
                    logger.info(
                        "Launching pending sequential canary in cluster '%s'",
                        active_cluster,
                    )
                    ro = self._coordinator.create_rollout(
                        tenant_id=plan.tenant_id,
                        workload_name=plan.workload_name,
                        target_image=plan.target_image,
                        stable_image=plan.stable_image,
                        namespace=plan.namespace,
                        cluster=active_cluster,
                        environment=plan.environment,
                        observation_config=plan.observation_config,
                        operator_id=operator_id or plan.operator_id,
                        metadata={
                            "multi_cluster_plan_id": plan.plan_id,
                            "plan_fingerprint": aggregate.plan_fingerprint,
                            "approval_id": aggregate.approval_id,
                            "approval_status": aggregate.approval_status,
                            "cluster": active_cluster,
                            "cluster_index": active_idx,
                            "strategy": plan.strategy.value,
                            "target_clusters": aggregate.target_clusters,
                            **plan.metadata,
                        },
                    )
                    active_status.rollout_id = ro.rollout_id
                    active_status.state = ro.current_state
                    active_status.current_stage = ro.current_stage
                    active_status.verified_weight = ro.verified_weight
                    active_status.updated_at = now
                    aggregate.updated_at = now
                return aggregate

            # 3. Check if active cluster is eligible for stage advancement
            if active_status.state == RolloutState.ELIGIBLE_PROGRESSION and active_status.rollout_id:
                ro = self._rollout_repo.get_rollout(active_status.rollout_id, tenant_id)
                if ro and ro.current_state == RolloutState.ELIGIBLE_PROGRESSION:
                    advanced_ro = self._coordinator.advance_stage(ro, operator_id=operator_id)
                    active_status.state = advanced_ro.current_state
                    active_status.current_stage = advanced_ro.current_stage
                    active_status.verified_weight = advanced_ro.verified_weight
                    active_status.updated_at = now
                    aggregate.updated_at = now

        else:
            # COORDINATED (Lockstep) progression
            statuses = list(aggregate.cluster_statuses.values())

            # 1. Any cluster failure triggers coordinated abort across all active clusters
            failed_cluster = next(
                (s for s in statuses if s.state in [
                    RolloutState.ABORT_INITIATED,
                    RolloutState.RECOVERING,
                    RolloutState.ABORTED,
                    RolloutState.FAILED_INTERVENTION_REQUIRED,
                    RolloutState.FAILED_PREFLIGHT,
                ]),
                None,
            )
            if failed_cluster is not None:
                aggregate.state = MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED
                aggregate.failure_reason = (
                    f"Cluster '{failed_cluster.cluster}' failed in state {failed_cluster.state.value}. "
                    "Triggering coordinated abort and recovery across all clusters."
                )
                aggregate.updated_at = now

                # Abort any remaining non-terminal cluster rollouts
                for s in statuses:
                    if s.rollout_id and s.state not in [
                        RolloutState.COMPLETED,
                        RolloutState.ABORTED,
                        RolloutState.ABORT_INITIATED,
                        RolloutState.RECOVERING,
                        RolloutState.FAILED_INTERVENTION_REQUIRED,
                        RolloutState.FAILED_PREFLIGHT,
                    ]:
                        ro = self._rollout_repo.get_rollout(s.rollout_id, tenant_id)
                        if ro:
                            try:
                                self._coordinator.abort_rollout(
                                    ro,
                                    reason=f"Coordinated abort: Cluster '{failed_cluster.cluster}' failed.",
                                    operator_id=operator_id,
                                )
                                s.state = RolloutState.ABORT_INITIATED
                            except Exception as e:
                                logger.error("Failed to abort rollout '%s': %s", s.rollout_id, e)
                return aggregate

            # 2. All clusters completed
            if all(s.state == RolloutState.COMPLETED for s in statuses):
                aggregate.state = MultiClusterRolloutState.COMPLETED
                aggregate.updated_at = now
                return aggregate

            # 3. All clusters eligible for progression: advance in lockstep
            all_eligible = all(s.state == RolloutState.ELIGIBLE_PROGRESSION for s in statuses)
            if all_eligible:
                for s in statuses:
                    if s.rollout_id:
                        ro = self._rollout_repo.get_rollout(s.rollout_id, tenant_id)
                        if ro and ro.current_state == RolloutState.ELIGIBLE_PROGRESSION:
                            advanced_ro = self._coordinator.advance_stage(ro, operator_id=operator_id)
                            s.state = advanced_ro.current_state
                            s.current_stage = advanced_ro.current_stage
                            s.verified_weight = advanced_ro.verified_weight
                            s.updated_at = now
                aggregate.updated_at = now

        return aggregate

    def abort_multi_cluster_rollout(
        self,
        plan_id: str,
        tenant_id: str,
        *,
        reason: str = "Operator requested multi-cluster abort",
        operator_id: str | None = None,
    ) -> MultiClusterCanaryAggregate:
        """
        Safely abort all active cluster canaries and restore traffic to stable.

        Invokes governed 5-step recovery via CanaryRolloutCoordinator on each
        active cluster, resetting traffic weights to 0% canary and 100% stable.
        """
        aggregate = self.get_multi_cluster_rollout(plan_id, tenant_id)
        if aggregate is None:
            raise ValueError(f"Multi-cluster plan '{plan_id}' not found for tenant '{tenant_id}'.")

        now = datetime.now(timezone.utc)
        aggregate.state = MultiClusterRolloutState.ABORTED
        aggregate.failure_reason = reason
        aggregate.updated_at = now

        for cluster_name, status in aggregate.cluster_statuses.items():
            if status.rollout_id and status.state not in [
                RolloutState.COMPLETED,
                RolloutState.ABORTED,
                RolloutState.ABORT_INITIATED,
                RolloutState.RECOVERING,
                RolloutState.FAILED_INTERVENTION_REQUIRED,
                RolloutState.FAILED_PREFLIGHT,
            ]:
                ro = self._rollout_repo.get_rollout(status.rollout_id, tenant_id)
                if ro:
                    try:
                        self._coordinator.abort_rollout(
                            ro,
                            reason=reason,
                            operator_id=operator_id,
                        )
                        status.state = RolloutState.ABORT_INITIATED
                        status.updated_at = now
                    except Exception as e:
                        logger.error("Error aborting rollout '%s' on cluster '%s': %s", status.rollout_id, cluster_name, e)

        return aggregate

    def reconcile_multi_cluster_rollout(
        self,
        plan_id: str,
        tenant_id: str,
    ) -> MultiClusterCanaryAggregate:
        """
        Reconcile an interrupted multi-cluster rollout from persistent child rollouts.

        Reconstructs the aggregate state deterministically without duplicate execution.
        """
        # Discover all rollouts belonging to this multi-cluster plan
        rollouts = self.get_child_rollouts(plan_id, tenant_id)

        plan = self._plans.get(plan_id)
        if not rollouts:
            # Check ApprovalService for pending plan awaiting approval
            if self._approval_service is not None and hasattr(self._approval_service, "list_pending"):
                try:
                    pending_apprs = self._approval_service.list_pending(tenant_id=tenant_id)
                    matched_appr = next((a for a in pending_apprs if a.task_id == plan_id or a.action_id == f"mcplan-{plan_id}"), None)
                    if matched_appr is not None:
                        approval_id = matched_appr.approval_id
                        approval_status = matched_appr.status.value
                        requires_approval = True
                except Exception as e:
                    logger.debug("Failed querying approval service: %s", e)

            if plan is None and not requires_approval:
                raise ValueError(
                    f"Multi-cluster plan '{plan_id}' not found in registry or persistent rollouts for tenant '{tenant_id}'."
                )

        now = datetime.now(timezone.utc)
        plan_fingerprint = None
        if not rollouts and requires_approval and plan is None:
            # Reconstruct dummy plan from matched approval if plan definition was purged
            plan = MultiClusterCanaryPlan(
                plan_id=plan_id,
                tenant_id=tenant_id,
                workload_name="pending-governed-workload",
                target_image="unknown",
                stable_image="unknown",
                clusters=["minikube"],
                namespace="default",
                environment="production",
                strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
            )
            self._plans[plan_id] = plan

        if rollouts:
            r0 = rollouts[0]
            plan_fingerprint = r0.metadata.get("plan_fingerprint")
            approval_id = r0.metadata.get("approval_id")
            approval_status = r0.metadata.get("approval_status")
            requires_approval = bool(approval_id)

        if plan is None and rollouts:
            r0 = rollouts[0]
            target_clusters = r0.metadata.get("target_clusters") or [r.cluster for r in rollouts]
            strategy_str = r0.metadata.get("strategy")
            strategy = (
                MultiClusterProgressionStrategy(strategy_str)
                if strategy_str
                else MultiClusterProgressionStrategy.SEQUENTIAL
            )
            plan = MultiClusterCanaryPlan(
                plan_id=plan_id,
                tenant_id=tenant_id,
                workload_name=r0.workload_name,
                target_image=r0.target_image,
                stable_image=r0.stable_image or "",
                clusters=target_clusters,
                namespace=r0.namespace,
                environment=r0.environment,
                strategy=strategy,
                observation_config=r0.observation_config,
                metadata=r0.metadata,
                plan_fingerprint=plan_fingerprint,
            )
            self._plans[plan_id] = plan
        else:
            target_clusters = plan.clusters if plan else [r.cluster for r in rollouts]
            strategy = plan.strategy if plan else MultiClusterProgressionStrategy.SEQUENTIAL

        workload = plan.workload_name if plan else (rollouts[0].workload_name if rollouts else "")

        statuses: dict[str, ClusterCanaryStatus] = {}
        for c in target_clusters:
            # Match rollout
            matched_ro = next((r for r in rollouts if r.cluster == c), None)
            if matched_ro is not None:
                statuses[c] = ClusterCanaryStatus(
                    cluster=c,
                    rollout_id=matched_ro.rollout_id,
                    state=matched_ro.current_state,
                    current_stage=matched_ro.current_stage,
                    verified_weight=matched_ro.verified_weight,
                    latest_decision=matched_ro.latest_decision,
                    updated_at=matched_ro.updated_at,
                )
            else:
                statuses[c] = ClusterCanaryStatus(
                    cluster=c,
                    state=RolloutState.CREATED,
                    current_stage=RolloutStage.STAGE_1_CANARY_10,
                    updated_at=now,
                )

        # Determine aggregate state
        any_failed = any(
            s.state in [
                RolloutState.ABORT_INITIATED,
                RolloutState.RECOVERING,
                RolloutState.ABORTED,
                RolloutState.FAILED_INTERVENTION_REQUIRED,
                RolloutState.FAILED_PREFLIGHT,
            ]
            for s in statuses.values()
        )
        all_completed = len(statuses) > 0 and all(
            s.state == RolloutState.COMPLETED for s in statuses.values()
        )

        if any_failed:
            agg_state = MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED
        elif all_completed:
            agg_state = MultiClusterRolloutState.COMPLETED
        elif not rollouts:
            agg_state = MultiClusterRolloutState.AWAITING_APPROVAL
            requires_approval = True
            for s in statuses.values():
                s.state = RolloutState.AWAITING_APPROVAL
                s.progression_status = "waiting"
        else:
            agg_state = MultiClusterRolloutState.PROGRESSING

        # Find active cluster index for sequential
        active_idx = 0
        if strategy == MultiClusterProgressionStrategy.SEQUENTIAL:
            for idx, c in enumerate(target_clusters):
                st = statuses[c]
                if st.state != RolloutState.COMPLETED:
                    active_idx = idx
                    break

        aggregate = MultiClusterCanaryAggregate(
            plan_id=plan_id,
            tenant_id=tenant_id,
            workload_name=workload,
            strategy=strategy,
            state=agg_state,
            target_clusters=target_clusters,
            active_cluster_index=active_idx,
            cluster_statuses=statuses,
            plan_fingerprint=plan_fingerprint or (plan.plan_fingerprint if plan else None),
            approval_id=approval_id,
            approval_status=approval_status,
            requires_approval=requires_approval,
            created_at=now,
            updated_at=now,
        )

        self._aggregates[plan_id] = aggregate
        return aggregate

    def discover_active_plans(self, tenant_id: str | None = None) -> list[tuple[str, str]]:
        """
        Discover active (non-terminal) multi-cluster canary plan IDs and tenant IDs.

        Discovers active plans from:
        1. In-memory tracked aggregates in PROGRESSING, PENDING, or AWAITING_APPROVAL states.
        2. Persistent non-terminal child rollouts in PostgresCanaryRolloutRepository
           having 'multi_cluster_plan_id' in metadata.
        3. Persistent recent rollouts to catch completed waves transitioning to the next wave.
        4. Pending approvals in ApprovalService for multi-cluster plans.

        Returns a deduplicated list of (plan_id, tenant_id) tuples.
        """
        active_plans: dict[str, str] = {}  # plan_id -> tenant_id

        # 1. In-memory active aggregates
        for plan_id, agg in self._aggregates.items():
            if agg.state in (
                MultiClusterRolloutState.PROGRESSING,
                MultiClusterRolloutState.PENDING,
                MultiClusterRolloutState.AWAITING_APPROVAL,
            ):
                if tenant_id is None or agg.tenant_id == tenant_id:
                    active_plans[plan_id] = agg.tenant_id

        # 2. Database non-terminal rollouts
        if hasattr(self._rollout_repo, "list_non_terminal_rollouts"):
            try:
                non_term = self._rollout_repo.list_non_terminal_rollouts(
                    tenant_id=tenant_id,
                    limit=100,
                )
                for r in non_term:
                    pid = r.metadata.get("multi_cluster_plan_id")
                    if pid and (tenant_id is None or r.tenant_id == tenant_id):
                        active_plans[pid] = r.tenant_id
            except Exception as e:
                logger.warning("Error querying non-terminal rollouts during multi-cluster discovery: %s", e)

        # 3. If tenant_id provided, also check recent rollouts to catch completed waves transitioning to next cluster
        if tenant_id is not None and hasattr(self._rollout_repo, "list_rollouts"):
            try:
                recent = self._rollout_repo.list_rollouts(
                    tenant_id=tenant_id,
                    limit=50,
                )
                for r in recent:
                    pid = r.metadata.get("multi_cluster_plan_id")
                    if pid and pid not in active_plans:
                        existing_agg = self._aggregates.get(pid)
                        if existing_agg is None:
                            try:
                                agg = self.reconcile_multi_cluster_rollout(pid, r.tenant_id)
                                if agg.state in (MultiClusterRolloutState.PROGRESSING, MultiClusterRolloutState.PENDING, MultiClusterRolloutState.AWAITING_APPROVAL):
                                    active_plans[pid] = r.tenant_id
                            except Exception:
                                pass
                        elif existing_agg.state in (MultiClusterRolloutState.PROGRESSING, MultiClusterRolloutState.PENDING, MultiClusterRolloutState.AWAITING_APPROVAL):
                            active_plans[pid] = r.tenant_id
            except Exception as e:
                logger.warning("Error querying rollouts during multi-cluster discovery: %s", e)

        # 4. Discover pending approvals in ApprovalService for multi-cluster plans
        if self._approval_service is not None and hasattr(self._approval_service, "list_pending"):
            try:
                pending_apprs = self._approval_service.list_pending(tenant_id=tenant_id or "") if tenant_id else []
                for a in pending_apprs:
                    if a.task_id.startswith("mcplan-") or a.action_id.startswith("mcplan-"):
                        if a.task_id not in active_plans:
                            active_plans[a.task_id] = a.tenant_id
            except Exception as e:
                logger.debug("Failed checking ApprovalService for pending plans: %s", e)

        # Filter out any plans known to be in terminal states
        results: list[tuple[str, str]] = []
        for pid, t_id in active_plans.items():
            agg = self._aggregates.get(pid)
            if agg is not None and agg.state in (
                MultiClusterRolloutState.COMPLETED,
                MultiClusterRolloutState.ABORTED,
                MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED,
                MultiClusterRolloutState.FAILED,
            ):
                continue
            results.append((pid, t_id))

        return results

    def get_child_rollouts(
        self,
        plan_id: str,
        tenant_id: str,
    ) -> list[CanaryRollout]:
        """Query all child rollouts associated with a multi-cluster plan."""
        # Query tenant rollouts
        all_rollouts = self._rollout_repo.list_rollouts(tenant_id=tenant_id, limit=50)
        return [
            r for r in all_rollouts
            if r.metadata.get("multi_cluster_plan_id") == plan_id
        ]

    def _sync_aggregate_statuses(self, aggregate: MultiClusterCanaryAggregate) -> None:
        """Update cluster statuses in aggregate by reading latest state from repository."""
        for cluster_name, status in aggregate.cluster_statuses.items():
            if status.rollout_id:
                ro = self._rollout_repo.get_rollout(status.rollout_id, aggregate.tenant_id)
                if ro:
                    status.state = ro.current_state
                    status.current_stage = ro.current_stage
                    status.verified_weight = ro.verified_weight
                    status.latest_decision = ro.latest_decision
                    status.updated_at = ro.updated_at

                    # Determine progression_status
                    if ro.current_state == RolloutState.COMPLETED:
                        status.progression_status = "completed"
                    elif ro.current_state in (RolloutState.ABORT_INITIATED, RolloutState.RECOVERING):
                        status.progression_status = "recovering"
                    elif ro.current_state in (RolloutState.ABORTED, RolloutState.FAILED_INTERVENTION_REQUIRED):
                        status.progression_status = "aborted"
                    elif ro.current_state == RolloutState.PROMOTING:
                        status.progression_status = "promoting"
                    elif ro.current_state == RolloutState.ELIGIBLE_PROGRESSION:
                        status.progression_status = "eligible"
                    elif ro.current_state == RolloutState.STAGE_OBSERVING:
                        status.progression_status = "waiting"
                    elif ro.current_state == RolloutState.STAGE_EVALUATING:
                        status.progression_status = "evaluating"
                    else:
                        status.progression_status = ro.current_state.value.lower()

                    # Extract SLI evaluations and telemetry status
                    status.is_stale = ro.is_stale
                    status.query_failure = False
                    status.sli_evaluations = {}

                    if ro.latest_evaluation and ro.latest_evaluation.differential:
                        diff = ro.latest_evaluation.differential
                        status.is_stale = diff.is_stale or ro.is_stale
                        if diff.sli_evaluations:
                            status.sli_evaluations = {
                                k: (v.status.value if hasattr(v.status, "value") else str(getattr(v, "status", v)))
                                for k, v in diff.sli_evaluations.items()
                            }
                            if any(
                                (getattr(v, "status", v) == SLIMetricStatus.QUERY_FAILURE or
                                 getattr(getattr(v, "status", None), "value", None) == "query_failure" or
                                 str(getattr(v, "status", v)) == "query_failure")
                                for v in diff.sli_evaluations.values()
                            ):
                                status.query_failure = True

                    # Derive telemetry_status
                    if status.query_failure:
                        status.telemetry_status = "query_failure"
                    elif status.is_stale:
                        status.telemetry_status = "stale"
                    elif ro.is_unknown or any(v == "missing" for v in status.sli_evaluations.values()):
                        status.telemetry_status = "missing"
                    elif any(v == "invalid" for v in status.sli_evaluations.values()):
                        status.telemetry_status = "invalid"
                    elif any(v == "violation" for v in status.sli_evaluations.values()):
                        status.telemetry_status = "violation"
                    elif any(v == "insufficient_samples" for v in status.sli_evaluations.values()):
                        status.telemetry_status = "insufficient_samples"
                    elif status.sli_evaluations and all(v == "healthy" for v in status.sli_evaluations.values()):
                        status.telemetry_status = "healthy"
                    elif ro.current_state == RolloutState.STAGE_OBSERVING:
                        status.telemetry_status = "collecting"
                    else:
                        status.telemetry_status = "unknown"
