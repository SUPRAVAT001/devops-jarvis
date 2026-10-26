"""
Deterministic dry-run validation for infrastructure actions.

Simulation must not mutate or contact Kubernetes.
Simulation executes against the SAME resolved target cluster that will be used for execution.
"""

from __future__ import annotations

from jarvis.cluster.repository import ClusterRepository
from jarvis.domain.actions import (
    ActionType,
    CANONICAL_PROTECTED_SERVICES,
    DeploymentAction,
    HostRollbackAction,
    HostServiceAction,
    ServiceTargetState,
    _HOST_ID_RE,
    _SERVICE_NAME_RE,
)
from jarvis.domain.cluster import Cluster, ClusterHealthStatus
from jarvis.domain.dependency_safety import DependencySafetyContext
from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.pre_change import (
    PreChangeAssessment,
    PreChangeSimulationContext,
    ProvenanceTier,
)
from jarvis.domain.simulation import SimulationResult


class SimulationService:
    """
    Deterministic dry-run validation for infrastructure actions.

    Simulation must not mutate or contact Kubernetes.
    """

    ALLOWED_CLUSTER = "minikube"
    ALLOWED_CLUSTERS = {"minikube"}
    ALLOWED_NAMESPACES = {"development", "staging", "jarvis-test"}
    MAX_REPLICAS = 5

    def __init__(self, cluster_repository: ClusterRepository | None = None) -> None:
        self._cluster_repository = cluster_repository

    def simulate(
        self,
        action: DeploymentAction | HostServiceAction | HostRollbackAction,
        *,
        cluster: Cluster | None = None,
        dependency_context: DependencySafetyContext | None = None,
        pre_change_context: PreChangeSimulationContext | PreChangeAssessment | None = None,
    ) -> SimulationResult:
        if isinstance(action, (HostServiceAction, HostRollbackAction)):
            return self.simulate_host_action(action)
        affected_upstream: list[str] = []
        affected_downstream: list[str] = []
        blast_class: str | None = None
        health_conditions: list[str] = []
        verifications: list[str] = []
        warnings: list[str] = []

        if dependency_context is not None:
            affected_upstream = [
                d.name
                for d in (
                    dependency_context.direct_upstream_dependencies
                    + dependency_context.transitive_upstream_dependencies
                )
            ]
            affected_downstream = [
                d.name
                for d in (
                    dependency_context.direct_downstream_dependents
                    + dependency_context.transitive_downstream_dependents
                )
            ]
            blast_class = dependency_context.blast_radius_classification.value
            health_conditions = list(dependency_context.dependency_constraints)
            verifications = list(dependency_context.verification_requirements)
            warnings = list(dependency_context.advisory_warnings)

        pca: PreChangeAssessment | None = None
        sim_ctx: PreChangeSimulationContext | None = None

        if isinstance(pre_change_context, PreChangeAssessment):
            pca = pre_change_context
            sim_ctx = pre_change_context.simulation_context
        elif isinstance(pre_change_context, PreChangeSimulationContext):
            sim_ctx = pre_change_context

        if sim_ctx is not None:
            if blast_class is None:
                blast_class = sim_ctx.predicted_blast_radius
            for w in sim_ctx.precondition_warnings:
                if w not in warnings:
                    warnings.append(w)
            for v in sim_ctx.required_post_verifications:
                if v not in verifications:
                    verifications.append(v)

        if pca is not None:
            if not affected_upstream:
                affected_upstream = list(pca.predicted_impact.upstream_dependencies)
            if not affected_downstream:
                affected_downstream = list(pca.predicted_impact.downstream_dependents)
            if blast_class is None:
                blast_class = pca.predicted_impact.blast_radius_classification.value

            # Provenance warnings & post-execution verification checks
            prov = pca.artifact_provenance
            if prov.provenance_tier == ProvenanceTier.DIGEST_DIVERGENCE or prov.is_divergent:
                msg = "[PROVENANCE] Tag collision detected: target image digest diverged from upstream build."
                if msg not in warnings:
                    warnings.append(msg)
            elif prov.provenance_tier == ProvenanceTier.MUTABLE_TAG_MATCH:
                msg = "[PROVENANCE] Mutable tag deployment without cryptographic digest verification."
                if msg not in warnings:
                    warnings.append(msg)

            if prov.image_digest:
                v_msg = f"Verify deployed container image digest matches expected '{prov.image_digest}'."
                if v_msg not in verifications:
                    verifications.append(v_msg)

            # Upstream / downstream dependency verifications
            for dep in pca.predicted_impact.upstream_dependencies:
                v_msg = f"Verify health status of upstream dependency '{dep}' remains healthy."
                if v_msg not in verifications:
                    verifications.append(v_msg)

            for dep in pca.predicted_impact.downstream_dependents:
                v_msg = f"Verify downstream dependent '{dep}' does not experience elevated errors."
                if v_msg not in verifications:
                    verifications.append(v_msg)

            # Health conditions
            if pca.predicted_impact.unhealthy_dependencies_count > 0:
                hc_msg = f"{pca.predicted_impact.unhealthy_dependencies_count} upstream dependencies currently unhealthy."
                if hc_msg not in health_conditions:
                    health_conditions.append(hc_msg)

            if pca.predicted_impact.degraded_dependents_count > 0:
                hc_msg = f"{pca.predicted_impact.degraded_dependents_count} downstream dependents currently degraded."
                if hc_msg not in health_conditions:
                    health_conditions.append(hc_msg)

            # Topology / telemetry warnings
            if pca.is_unknown or pca.predicted_impact.blast_radius_classification == BlastRadiusClassification.UNKNOWN:
                msg = "[TOPOLOGY] Workload topology or dependencies are unverified; blast radius is UNKNOWN."
                if msg not in warnings:
                    warnings.append(msg)
            if pca.is_stale:
                msg = "[TELEMETRY] Telemetry data is stale; verify current state before execution."
                if msg not in warnings:
                    warnings.append(msg)

            # Advisory risk factor summaries
            for factor in pca.risk_forecast.risk_factors:
                msg = f"[{factor.category.upper()}] {factor.summary}"
                if msg not in warnings:
                    warnings.append(msg)

        try:
            target_cluster = self._validate_cluster(action, cluster=cluster)
            self._validate_namespace(action, cluster=target_cluster)
            self._validate_replicas(action)

            target_display = target_cluster.name if target_cluster else action.cluster
            return SimulationResult(
                action_id=action.action_id,
                passed=True,
                message=(
                    f"Simulation passed for deployment "
                    f"'{action.workload_name}' on cluster '{target_display}'. "
                    f"No infrastructure was modified."
                ),
                affected_dependencies=affected_upstream,
                affected_downstream=affected_downstream,
                blast_radius_classification=blast_class,
                current_health_conditions=health_conditions,
                required_verifications=verifications,
                precondition_warnings=warnings,
            )

        except (PermissionError, ValueError) as exc:
            return SimulationResult(
                action_id=action.action_id,
                passed=False,
                message=f"Simulation failed: {exc}",
                affected_dependencies=affected_upstream,
                affected_downstream=affected_downstream,
                blast_radius_classification=blast_class,
                current_health_conditions=health_conditions,
                required_verifications=verifications,
                precondition_warnings=warnings,
            )

    def _validate_cluster(
        self,
        action: DeploymentAction,
        cluster: Cluster | None = None,
    ) -> Cluster | None:
        target_cluster = cluster
        if target_cluster is None and self._cluster_repository is not None:
            target_cluster = self._cluster_repository.get(
                action.cluster,
                tenant_id=action.tenant_id,
            ) or self._cluster_repository.get_by_name(
                action.cluster,
                tenant_id=action.tenant_id,
            )

        if target_cluster is not None:
            if target_cluster.tenant_id != action.tenant_id:
                raise PermissionError(
                    f"Cross-tenant cluster access denied: cluster '{target_cluster.name}' "
                    f"does not belong to tenant '{action.tenant_id}'."
                )
            if not target_cluster.enabled:
                raise PermissionError(
                    f"Cluster '{target_cluster.name}' is disabled."
                )
            if target_cluster.health_status == ClusterHealthStatus.UNHEALTHY:
                raise PermissionError(
                    f"Cluster '{target_cluster.name}' is unhealthy."
                )
            return target_cluster

        # Fallback to single-cluster legacy validation if no cluster_repository is provided
        if action.cluster not in self.ALLOWED_CLUSTERS and action.cluster != self.ALLOWED_CLUSTER:
            raise PermissionError(
                f"Cluster '{action.cluster}' is not allowed by "
                "the simulation policy."
            )
        return None

    def _validate_namespace(
        self,
        action: DeploymentAction,
        cluster: Cluster | None = None,
    ) -> None:
        if cluster is not None:
            if not cluster.is_namespace_permitted(action.namespace):
                raise PermissionError(
                    f"Namespace '{action.namespace}' is not allowed on cluster '{cluster.name}' "
                    "by the simulation policy."
                )
            return

        if action.namespace not in self.ALLOWED_NAMESPACES:
            raise PermissionError(
                f"Namespace '{action.namespace}' is not allowed by "
                "the simulation policy."
            )

    @classmethod
    def _validate_replicas(cls, action: DeploymentAction) -> None:
        if action.replicas > cls.MAX_REPLICAS:
            raise PermissionError(
                f"Replica count '{action.replicas}' exceeds the "
                f"maximum allowed value of {cls.MAX_REPLICAS}."
            )

    def simulate_host_action(
        self,
        action: HostServiceAction | HostRollbackAction,
    ) -> SimulationResult:
        """
        Deterministic structural dry-run validation for host service actions (M10.1B).

        Performs strictly zero network or host I/O (no SSH, no D-Bus, no subprocess).
        """
        # 1. Canonical Protected Services check
        if action.service_name in CANONICAL_PROTECTED_SERVICES:
            if action.action_type == ActionType.HOST_SERVICE_STATUS:
                return SimulationResult(
                    action_id=action.action_id,
                    passed=True,
                    message=(
                        f"Simulation passed: Read-only status query for protected service "
                        f"'{action.service_name}' on host '{action.host_id}'. "
                        "No infrastructure will be modified."
                    ),
                    required_verifications=[
                        f"Verify '{action.service_name}' status query executes in read-only mode."
                    ],
                )
            else:
                return SimulationResult(
                    action_id=action.action_id,
                    passed=False,
                    message=(
                        f"Simulation failed: Service '{action.service_name}' is a protected "
                        "system service; mutation is blocked."
                    ),
                )

        # 2. Identifier format and bounds validation
        if not action.host_id or not _HOST_ID_RE.fullmatch(action.host_id):
            return SimulationResult(
                action_id=action.action_id,
                passed=False,
                message=f"Simulation failed: Invalid host_id '{action.host_id}'.",
            )

        if not action.service_name or not _SERVICE_NAME_RE.fullmatch(action.service_name):
            return SimulationResult(
                action_id=action.action_id,
                passed=False,
                message=f"Simulation failed: Invalid service_name '{action.service_name}'.",
            )

        if not (1 <= action.timeout_seconds <= 300):
            return SimulationResult(
                action_id=action.action_id,
                passed=False,
                message=(
                    f"Simulation failed: timeout_seconds {action.timeout_seconds} "
                    "outside allowed bounds (1–300)."
                ),
            )

        if not action.tenant_id:
            return SimulationResult(
                action_id=action.action_id,
                passed=False,
                message="Simulation failed: tenant_id must not be empty.",
            )

        # 3. Target state requirements & contradiction checks
        if action.action_type == ActionType.HOST_SERVICE_START:
            if action.target_state is None:
                return SimulationResult(
                    action_id=action.action_id,
                    passed=False,
                    message="Simulation failed: target_state is required for START action.",
                )
            if action.target_state != ServiceTargetState.ACTIVE:
                return SimulationResult(
                    action_id=action.action_id,
                    passed=False,
                    message=(
                        f"Simulation failed: Contradictory target_state '{action.target_state}' "
                        "for START action; expected 'active'."
                    ),
                )
        elif action.action_type == ActionType.HOST_SERVICE_STOP:
            if action.target_state is None:
                return SimulationResult(
                    action_id=action.action_id,
                    passed=False,
                    message="Simulation failed: target_state is required for STOP action.",
                )
            if action.target_state != ServiceTargetState.INACTIVE:
                return SimulationResult(
                    action_id=action.action_id,
                    passed=False,
                    message=(
                        f"Simulation failed: Contradictory target_state '{action.target_state}' "
                        "for STOP action; expected 'inactive'."
                    ),
                )
        elif action.action_type == ActionType.HOST_SERVICE_RESTART:
            if action.target_state is None:
                return SimulationResult(
                    action_id=action.action_id,
                    passed=False,
                    message="Simulation failed: target_state is required for RESTART action.",
                )
            if action.target_state != ServiceTargetState.ACTIVE:
                return SimulationResult(
                    action_id=action.action_id,
                    passed=False,
                    message=(
                        f"Simulation failed: Contradictory target_state '{action.target_state}' "
                        "for RESTART action; expected 'active'."
                    ),
                )
        elif isinstance(action, HostRollbackAction):
            if action.prior_state == action.target_state:
                return SimulationResult(
                    action_id=action.action_id,
                    passed=False,
                    message="Simulation failed: prior_state and target_state must differ.",
                )

        # 4. Successful structural simulation
        if action.action_type == ActionType.HOST_SERVICE_STATUS:
            return SimulationResult(
                action_id=action.action_id,
                passed=True,
                message=(
                    f"Simulation passed: Read-only query of service '{action.service_name}' "
                    f"on host '{action.host_id}'. No infrastructure will be modified."
                ),
            )

        return SimulationResult(
            action_id=action.action_id,
            passed=True,
            message=(
                f"Simulation passed for host service action '{action.action_type.value}' "
                f"on service '{action.service_name}' (host '{action.host_id}'). "
                "No infrastructure was modified."
            ),
            required_verifications=[
                f"Verify post-execution service state matches target '{action.target_state}'."
            ],
        )
