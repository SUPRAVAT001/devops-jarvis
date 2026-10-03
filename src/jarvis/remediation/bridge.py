"""
Remediation Bridge for DevOps Jarvis Milestone 2 (M2) Phase 4.

Provides a deterministic translation and validation boundary between
untrusted RCA diagnostic reasoning (RemediationProposal) and the authoritative
M1 control plane (IntentSchema).

CRITICAL ARCHITECTURAL SAFETY INVARIANTS:
1. RCA IS NOT EXECUTION. RCA proposes WHAT should be changed, never deciding WHETHER
   it is authorized or safe to execute.
2. Bridge ONLY maps into typed IntentSchema for M1.
3. Bridge NEVER creates ActionSchema directly.
4. Bridge NEVER calls KubernetesExecutor or ExecutionController.
5. Bridge NEVER executes shell or kubectl.
6. Unsupported actions are strictly rejected and marked UNSUPPORTED.
7. Cross-tenant targets are strictly rejected.
"""

import re
from uuid import uuid4

from jarvis.domain.cluster import Cluster, ClusterHealthStatus, RoutingDecision, RoutingDecisionStatus
from jarvis.domain.failover import (
    STATELESS_WORKLOAD_KINDS,
    WorkloadFailoverProposal,
    WorkloadIdentity,
    WorkloadKind,
)
from jarvis.domain.incident import Incident
from jarvis.domain.intent import IntentSchema
from jarvis.domain.rca import RemediationProposal
from jarvis.remediation.exceptions import (
    FailoverClusterIneligibleError,
    FailoverTargetLockError,
    RemediationValidationError,
    StatelessBoundaryViolationError,
    TenantMismatchError,
    UnsupportedRemediationError,
)


class RemediationBridge:
    """
    Deterministic translation and validation boundary:
        RemediationProposal → IntentSchema
    """

    # Authoritative allowlist of supported RCA action types mappable to M1 capabilities
    SUPPORTED_ACTIONS = {"restart", "rollback", "scale", "deploy"}

    # Patterns indicating prohibited shell / kubectl / injection attempts
    FORBIDDEN_PATTERNS = [
        re.compile(r"\brm\s+-", re.IGNORECASE),
        re.compile(r"\bkubectl\b", re.IGNORECASE),
        re.compile(r"\bbash\b", re.IGNORECASE),
        re.compile(r"\bsh\s+-c", re.IGNORECASE),
        re.compile(r"\bexec\b", re.IGNORECASE),
        re.compile(r"\beval\b", re.IGNORECASE),
        re.compile(r"\bsudo\b", re.IGNORECASE),
        re.compile(r"\bcurl\b", re.IGNORECASE),
        re.compile(r"\bwget\b", re.IGNORECASE),
        re.compile(r"[;&|`$><]", re.IGNORECASE),
        re.compile(r"\bdelete\s+from\b", re.IGNORECASE),
        re.compile(r"\bdrop\s+table\b", re.IGNORECASE),
    ]

    @classmethod
    def validate_tenant(cls, incident: Incident, proposal: RemediationProposal) -> None:
        """
        Validate strict tenant boundary between incident and remediation proposal.
        Rejects cross-tenant target attempts.
        """
        if not incident.tenant_id or not incident.tenant_id.strip():
            raise TenantMismatchError("Incident has missing or empty tenant_id.")

        if proposal.tenant_id and proposal.tenant_id.strip() != incident.tenant_id.strip():
            raise TenantMismatchError(
                f"Cross-tenant remediation rejected: proposal tenant '{proposal.tenant_id}' "
                f"does not match incident tenant '{incident.tenant_id}'."
            )

    @classmethod
    def validate_scope(cls, proposal: RemediationProposal) -> None:
        """
        Validate that proposal targets a concrete, well-scoped service and environment.
        """
        if not proposal.target_service or not proposal.target_service.strip():
            raise RemediationValidationError("Remediation proposal missing required target_service.")

        if proposal.target_service.strip().lower() == "unknown-service" and not proposal.target_workload:
            raise RemediationValidationError("Remediation proposal cannot target unknown-service without a workload.")

        if not proposal.target_environment or not proposal.target_environment.strip():
            raise RemediationValidationError("Remediation proposal missing required target_environment.")

        if not proposal.affected_scope or len(proposal.affected_scope) == 0:
            raise RemediationValidationError("Remediation proposal missing required affected_scope.")

    @classmethod
    def validate_action_semantics(cls, proposal: RemediationProposal) -> None:
        """
        Validate action allowlist and verify proposal does not contain prohibited shell/injection syntax.
        """
        action = proposal.action_type.strip().lower()
        if action not in cls.SUPPORTED_ACTIONS:
            raise UnsupportedRemediationError(
                f"Unsupported remediation action: '{proposal.action_type}'. "
                f"Supported actions are: {sorted(list(cls.SUPPORTED_ACTIONS))}."
            )

        # Security check: scan description, rationale, target fields for prohibited injection syntax
        for field_name, value in [
            ("target_service", proposal.target_service),
            ("target_environment", proposal.target_environment),
            ("target_workload", proposal.target_workload or ""),
            ("description", proposal.description),
            ("rationale", proposal.rationale),
        ]:
            for pattern in cls.FORBIDDEN_PATTERNS:
                if pattern.search(value):
                    raise RemediationValidationError(
                        f"Prohibited pattern detected in {field_name}: potential command injection rejected."
                    )

    @classmethod
    def translate(
        cls,
        incident: Incident,
        proposal: RemediationProposal,
        user_id: str = "jarvis-remediation-controller",
    ) -> IntentSchema:
        """
        Deterministically translate an eligible RemediationProposal into a typed IntentSchema.

        Do NOT trust RCA confidence as authorization.
        Do NOT trust RCA severity as risk.
        Do NOT trust raw LLM action strings.
        Maps only into verified M1 intent values.
        """
        # 1. Validate tenant boundaries
        cls.validate_tenant(incident, proposal)

        # 2. Validate structural scope
        cls.validate_scope(proposal)

        # 3. Validate action semantics & allowlist
        cls.validate_action_semantics(proposal)

        action = proposal.action_type.strip().lower()
        target_service = proposal.target_service.strip()
        target_env = proposal.target_environment.strip()

        # Determine version and replicas based on deterministic action semantics
        version: str = "stable"
        replicas: int = 1

        if proposal.proposed_intent is not None:
            if proposal.proposed_intent.version:
                version = proposal.proposed_intent.version.strip()
            if proposal.proposed_intent.replicas is not None:
                replicas = max(1, int(proposal.proposed_intent.replicas))

        if action == "restart":
            # Restart maps to a deployment of the current/stable version
            if not version or version == "latest":
                version = "stable"
        elif action == "rollback":
            # Rollback maps to deployment of previous or rollback tag
            if not version or version == "stable":
                version = "rollback"
        elif action == "scale":
            # Scale maps to deployment with specified replicas
            if proposal.proposed_intent and proposal.proposed_intent.replicas:
                replicas = max(1, int(proposal.proposed_intent.replicas))
            else:
                replicas = 2
            if not version:
                version = "stable"
        elif action == "deploy":
            if not version:
                version = "latest"

        # Unique deterministic request id for M1 task tracking
        req_id = f"rem-{proposal.remediation_id[:8]}-{uuid4().hex[:6]}"

        return IntentSchema(
            request_id=req_id,
            tenant_id=incident.tenant_id,
            user_id=user_id,
            action="deploy",
            service=target_service,
            environment=target_env,
            version=version,
            replicas=replicas,
        )

    @classmethod
    def validate_failover(
        cls,
        proposal: WorkloadFailoverProposal,
        routing_decision: RoutingDecision,
        source_cluster: Cluster,
        target_cluster: Cluster,
    ) -> None:
        """
        Validate that a WorkloadFailoverProposal strictly adheres to governance,
        tenant isolation, stateless workload boundaries, and source/target locking.
        """
        # 1. Tenant boundary validation
        tenant_id = proposal.tenant_id.strip()
        if not tenant_id:
            raise TenantMismatchError("Failover proposal missing required tenant_id.")

        if routing_decision.tenant_id.strip() != tenant_id:
            raise TenantMismatchError(
                f"Cross-tenant failover rejected: routing decision tenant '{routing_decision.tenant_id}' "
                f"does not match proposal tenant '{tenant_id}'."
            )

        if source_cluster.tenant_id.strip() != tenant_id:
            raise TenantMismatchError(
                f"Cross-tenant failover rejected: source cluster '{source_cluster.cluster_id}' "
                f"belongs to tenant '{source_cluster.tenant_id}', not '{tenant_id}'."
            )

        if target_cluster.tenant_id.strip() != tenant_id:
            raise TenantMismatchError(
                f"Cross-tenant failover rejected: target cluster '{target_cluster.cluster_id}' "
                f"belongs to tenant '{target_cluster.tenant_id}', not '{tenant_id}'."
            )

        # 2. Source/Target distinctness
        if source_cluster.cluster_id == target_cluster.cluster_id:
            raise RemediationValidationError(
                f"Failover rejected: source cluster '{source_cluster.cluster_id}' and target cluster are identical."
            )

        # 3. Source cluster identity lock
        if proposal.source_cluster_id != source_cluster.cluster_id:
            raise FailoverTargetLockError(
                f"Source cluster mismatch: proposal locked to '{proposal.source_cluster_id}', "
                f"provided source is '{source_cluster.cluster_id}'."
            )
        if proposal.source_environment != source_cluster.environment:
            raise FailoverTargetLockError(
                f"Source environment mismatch: proposal locked to '{proposal.source_environment}', "
                f"source cluster is '{source_cluster.environment}'."
            )

        # 4. Target cluster identity lock
        if proposal.target_cluster_id != target_cluster.cluster_id:
            raise FailoverTargetLockError(
                f"Target cluster mismatch: proposal locked to '{proposal.target_cluster_id}', "
                f"provided target is '{target_cluster.cluster_id}'."
            )
        if proposal.target_environment != target_cluster.environment:
            raise FailoverTargetLockError(
                f"Target environment mismatch: proposal locked to '{proposal.target_environment}', "
                f"target cluster is '{target_cluster.environment}'."
            )
        if proposal.target_provider != target_cluster.provider:
            raise FailoverTargetLockError(
                f"Target provider mismatch: proposal locked to '{proposal.target_provider}', "
                f"target cluster provider is '{target_cluster.provider}'."
            )

        # 5. Routing Decision alignment
        if routing_decision.decision_id != proposal.routing_decision_id:
            raise RemediationValidationError(
                f"Routing decision mismatch: proposal references '{proposal.routing_decision_id}', "
                f"evaluated decision is '{routing_decision.decision_id}'."
            )
        if routing_decision.status != RoutingDecisionStatus.SELECTED:
            raise FailoverClusterIneligibleError(
                f"Routing decision status is '{routing_decision.status.value}', expected SELECTED."
            )
        if routing_decision.selected_cluster_id != target_cluster.cluster_id:
            raise FailoverTargetLockError(
                f"Routing decision selected cluster '{routing_decision.selected_cluster_id}', "
                f"which does not match locked target '{target_cluster.cluster_id}'."
            )

        # 6. Target cluster eligibility & health
        if not target_cluster.enabled:
            raise FailoverClusterIneligibleError(
                f"Target cluster '{target_cluster.name}' ({target_cluster.cluster_id}) is disabled."
            )

        # Check candidate score / exclusion in routing decision
        for cand in routing_decision.candidates:
            if cand.cluster_id == target_cluster.cluster_id:
                if not cand.eligible:
                    raise FailoverClusterIneligibleError(
                        f"Target cluster '{target_cluster.name}' is marked ineligible: {cand.exclusion_reason}."
                    )
                if cand.health_status in {ClusterHealthStatus.UNAVAILABLE, ClusterHealthStatus.UNHEALTHY}:
                    raise FailoverClusterIneligibleError(
                        f"Target cluster '{target_cluster.name}' health is {cand.health_status.value}."
                    )
                if cand.incident_penalty >= 0.5:
                    raise FailoverClusterIneligibleError(
                        f"Target cluster '{target_cluster.name}' has active critical incidents."
                    )

        # Check target health snapshot if provided
        if proposal.target_health_snapshot:
            hs = proposal.target_health_snapshot.get("health_status")
            if hs in {"UNAVAILABLE", "UNHEALTHY"}:
                raise FailoverClusterIneligibleError(
                    f"Target cluster health snapshot indicates {hs} state."
                )
            if proposal.target_health_snapshot.get("active_critical_incident_count", 0) > 0:
                raise FailoverClusterIneligibleError(
                    "Target cluster has active critical incidents."
                )

        # Namespace policy check on target
        if not target_cluster.is_namespace_permitted(proposal.namespace):
            raise FailoverClusterIneligibleError(
                f"Namespace '{proposal.namespace}' is not permitted on target cluster '{target_cluster.name}'."
            )

        # 7. Stateless workload boundary validation
        identity = proposal.workload_identity
        if identity.kind.strip().lower() not in {"deployment", "replicaset"}:
            raise StatelessBoundaryViolationError(
                f"Workload kind '{identity.kind}' is unsupported for failover. "
                "Only stateless workloads (Deployment, ReplicaSet) are supported in Phase 3B."
            )
        if identity.has_persistent_storage:
            raise StatelessBoundaryViolationError(
                f"Workload '{identity.name}' uses persistent storage (PVC/PV), which cannot be failed over."
            )

        # 8. Command injection / shell scan
        for field_name, value in [
            ("namespace", proposal.namespace),
            ("workload_name", proposal.workload_name),
            ("identity_name", identity.name),
            ("identity_namespace", identity.namespace),
        ]:
            for pattern in cls.FORBIDDEN_PATTERNS:
                if pattern.search(value):
                    raise RemediationValidationError(
                        f"Prohibited pattern detected in {field_name}: potential command injection rejected."
                    )

    @classmethod
    def translate_failover(
        cls,
        proposal: WorkloadFailoverProposal,
        target_cluster: Cluster,
        user_id: str = "jarvis-failover-controller",
    ) -> IntentSchema:
        """
        Deterministically translate a validated WorkloadFailoverProposal into a typed IntentSchema.
        Invariant: FailoverProposal → IntentSchema → Deterministic Planner → ActionSchema.
        Zero LLM involvement!
        """
        req_id = f"failover-{proposal.proposal_id[:8]}-{uuid4().hex[:6]}"

        version = proposal.workload_identity.image_tag or "latest"
        replicas = max(1, proposal.workload_identity.replicas)

        return IntentSchema(
            request_id=req_id,
            tenant_id=proposal.tenant_id,
            user_id=user_id,
            action="deploy",
            service=proposal.workload_name,
            environment=target_cluster.environment,
            version=version,
            replicas=replicas,
            cluster_id=target_cluster.cluster_id,
            cluster_name=target_cluster.name,
        )

