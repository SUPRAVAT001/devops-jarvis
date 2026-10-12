"""
M5 Phase 3 — Dependency Safety Analyzer.

Constructs deterministic DependencySafetyContext for remediation proposals and deployment actions.

CORE INVARIANTS:
1. DETERMINISTIC ONLY: Facts and structured topology, no LLM speculation or arbitrary scoring.
2. ADVISORY SAFETY CONTEXT: Provides facts and constraints to existing M1 RiskEngine, Simulation,
   and Verification. NEVER grants authorization or bypasses existing safety gates.
3. UNKNOWN != HEALTHY: Missing telemetry or incomplete topology is explicitly UNKNOWN.
4. UNKNOWN != NO IMPACT: Incomplete topology yields UNKNOWN blast radius, not ISOLATED.
5. FRESHNESS ENFORCED: Stale topology (>15 min) or stale health data is marked STALE.
6. TENANT ISOLATION: Strictly scoped by tenant_id across all graph and health queries.
7. NO SECRETS: Guarantees no credentials or sensitive tokens enter the context.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from jarvis.domain.dependency_safety import (
    CriticalDependencyPath,
    CriticalityClassification,
    DependencyHealthStatus,
    DependencyNodeRef,
    DependencySafetyContext,
)
from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    ConfidenceLevel,
    ContextNode,
    NodeType,
)
from jarvis.graph.cross_environment import CrossEnvironmentIntelligenceService
from jarvis.graph.impact import BlastRadiusAnalyzer
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.topology import TopologyTraversal, classify_node_criticality
from jarvis.health.repository import HealthIntelligenceRepository

logger = logging.getLogger("jarvis.graph.safety")


class DependencySafetyAnalyzer:
    """
    Deterministic builder of DependencySafetyContext.
    Connects Context Graph topology and Health Intelligence to provide
    auditable facts and constraints for the M1 safety pipeline.
    """

    DEFAULT_FRESHNESS_THRESHOLD_SECONDS = 900  # 15 minutes

    def __init__(
        self,
        graph_repo: PostgresContextGraphRepository | None = None,
        health_repo: HealthIntelligenceRepository | None = None,
        traversal: TopologyTraversal | None = None,
        blast_analyzer: BlastRadiusAnalyzer | None = None,
        freshness_threshold_seconds: int = DEFAULT_FRESHNESS_THRESHOLD_SECONDS,
    ) -> None:
        self.graph_repo = graph_repo or PostgresContextGraphRepository()
        self.health_repo = health_repo or HealthIntelligenceRepository()
        self.traversal = traversal or TopologyTraversal(self.graph_repo)
        self.blast_analyzer = blast_analyzer or BlastRadiusAnalyzer(self.graph_repo, self.traversal)
        self.freshness_threshold_seconds = freshness_threshold_seconds
        self.cross_env_service = CrossEnvironmentIntelligenceService(
            self.graph_repo, self.health_repo, self.traversal, self.blast_analyzer
        )

    def build_safety_context(
        self,
        tenant_id: str,
        target_workload: str,
        namespace: str | None = None,
        cluster_id: str | None = None,
        task_id: str | None = None,
        action_id: str | None = None,
        environment: str | None = None,
        current_time: datetime | None = None,
        max_depth: int = 5,
        max_nodes: int = 50,
    ) -> DependencySafetyContext:
        """
        Assemble deterministic DependencySafetyContext for a target workload.
        """
        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

        # 1. Lookup target node
        target_node = None
        if cluster_id and namespace:
            ext_id = f"{cluster_id}/{namespace}/{target_workload}"
            target_node = self.graph_repo.get_node_by_external_id(tenant_id, NodeType.WORKLOAD, ext_id)

        if not target_node:
            # Query all workload nodes for this tenant matching target_workload
            nodes = self.graph_repo.list_nodes(tenant_id, node_type=NodeType.WORKLOAD)
            for n in nodes:
                if n.name == target_workload:
                    if namespace and n.namespace and n.namespace != namespace:
                        continue
                    target_node = n
                    break

        # If target node is missing from topology
        if not target_node:
            logger.info("Target workload '%s' not found in graph topology for tenant '%s'", target_workload, tenant_id)
            return DependencySafetyContext(
                tenant_id=tenant_id,
                task_id=task_id,
                action_id=action_id,
                target_resource=target_workload,
                target_workload=target_workload,
                environment=environment,
                cluster=cluster_id,
                namespace=namespace,
                transitive_dependency_count=0,
                dependency_depth=0,
                blast_radius_classification=BlastRadiusClassification.UNKNOWN,
                blast_radius_score=0.5,
                blast_radius_reasons=[
                    f"Target workload '{target_workload}' has no discovered graph topology. Blast radius is UNKNOWN."
                ],
                upstream_health_status=DependencyHealthStatus.UNKNOWN,
                downstream_health_status=DependencyHealthStatus.UNKNOWN,
                target_health_status=DependencyHealthStatus.UNKNOWN,
                critical_dependency_health=DependencyHealthStatus.UNKNOWN,
                dependency_constraints=[
                    "Target resource topology is unknown. Cannot guarantee dependency isolation."
                ],
                verification_requirements=[
                    f"Perform manual live verification for workload '{target_workload}' due to missing graph topology.",
                    "Verify absence of dependent service errors in logs post-execution.",
                ],
                simulation_requirements=[
                    "Dry-run simulation must check cluster readiness before proceeding with unmapped workload."
                ],
                advisory_warnings=[
                    "Missing graph topology: UNKNOWN does not imply absence of risk or dependencies."
                ],
                graph_snapshot_time=now,
                is_stale=False,
                is_unknown=True,
                stale_reasons=["Target resource not found in context graph topology"],
            )

        # 2. Check target freshness
        is_stale = False
        stale_reasons: list[str] = []
        target_observed_at = target_node.observed_at
        if target_observed_at.tzinfo is None:
            target_observed_at = target_observed_at.replace(tzinfo=timezone.utc)

        target_age_seconds = (now - target_observed_at).total_seconds()
        if target_age_seconds > self.freshness_threshold_seconds:
            is_stale = True
            stale_reasons.append(
                f"Target node topology is {int(target_age_seconds)}s old (freshness threshold is {self.freshness_threshold_seconds}s)"
            )

        # 3. Retrieve target health
        target_health, target_score = self._resolve_node_health(tenant_id, target_node, now, stale_reasons)

        # 4. Traverse Upstream and Downstream Dependencies
        upstream_tuples = self.traversal.get_upstream_dependencies(
            tenant_id=tenant_id,
            node_id=target_node.node_id,
            max_depth=max_depth,
            max_nodes=max_nodes,
        )
        downstream_tuples = self.traversal.get_downstream_dependents(
            tenant_id=tenant_id,
            node_id=target_node.node_id,
            max_depth=max_depth,
            max_nodes=max_nodes,
        )

        direct_upstream: list[DependencyNodeRef] = []
        transitive_upstream: list[DependencyNodeRef] = []
        max_depth_seen = 0

        for node, depth, rel in upstream_tuples:
            max_depth_seen = max(max_depth_seen, depth)
            h_status, h_score = self._resolve_node_health(tenant_id, node, now, stale_reasons)
            crit, crit_reason = classify_node_criticality(node)
            ref = DependencyNodeRef(
                node_id=node.node_id,
                name=node.name,
                node_type=node.node_type,
                namespace=node.namespace,
                cluster_id=node.cluster_id,
                relationship_type=rel,
                depth=depth,
                is_direct=(depth == 1),
                criticality=crit,
                health_status=h_status,
                health_score=h_score,
                last_observed_at=node.observed_at,
            )
            if depth == 1:
                direct_upstream.append(ref)
            else:
                transitive_upstream.append(ref)

        direct_downstream: list[DependencyNodeRef] = []
        transitive_downstream: list[DependencyNodeRef] = []

        for node, depth, rel in downstream_tuples:
            max_depth_seen = max(max_depth_seen, depth)
            h_status, h_score = self._resolve_node_health(tenant_id, node, now, stale_reasons)
            crit, crit_reason = classify_node_criticality(node)
            ref = DependencyNodeRef(
                node_id=node.node_id,
                name=node.name,
                node_type=node.node_type,
                namespace=node.namespace,
                cluster_id=node.cluster_id,
                relationship_type=rel,
                depth=depth,
                is_direct=(depth == 1),
                criticality=crit,
                health_status=h_status,
                health_score=h_score,
                last_observed_at=node.observed_at,
            )
            if depth == 1:
                direct_downstream.append(ref)
            else:
                transitive_downstream.append(ref)

        transitive_count = len(transitive_upstream) + len(transitive_downstream)

        # 5. Discover Critical Dependency Paths
        critical_paths: list[CriticalDependencyPath] = []
        discovered_paths = self.traversal.find_dependency_paths(
            tenant_id=tenant_id,
            start_node_id=target_node.node_id,
            direction="upstream",
            max_depth=max_depth,
            max_nodes=max_nodes,
        )

        for path in discovered_paths:
            # Check if any node in path is critical
            critical_node = None
            critical_reason = ""
            path_refs: list[DependencyNodeRef] = []

            for idx, (p_node, rel) in enumerate(path):
                c_crit, c_reason = classify_node_criticality(p_node)
                p_health, p_score = self._resolve_node_health(tenant_id, p_node, now, stale_reasons)
                p_ref = DependencyNodeRef(
                    node_id=p_node.node_id,
                    name=p_node.name,
                    node_type=p_node.node_type,
                    namespace=p_node.namespace,
                    cluster_id=p_node.cluster_id,
                    relationship_type=rel,
                    depth=idx,
                    is_direct=(idx == 1),
                    criticality=c_crit,
                    health_status=p_health,
                    health_score=p_score,
                    last_observed_at=p_node.observed_at,
                )
                path_refs.append(p_ref)

                if c_crit == CriticalityClassification.CRITICAL and p_node.node_id != target_node.node_id:
                    critical_node = p_node
                    critical_reason = c_reason

            if critical_node:
                # Worst health status along path
                path_health = self._aggregate_health([r.health_status for r in path_refs])
                critical_paths.append(
                    CriticalDependencyPath(
                        target_node_id=target_node.node_id,
                        critical_node_id=critical_node.node_id,
                        nodes=path_refs,
                        path_length=len(path_refs) - 1,
                        criticality_reason=critical_reason,
                        current_health=path_health,
                    )
                )

        # 6. Aggregate Health Computations
        all_upstream = direct_upstream + transitive_upstream
        all_downstream = direct_downstream + transitive_downstream

        upstream_health = self._aggregate_health([r.health_status for r in all_upstream])
        downstream_health = self._aggregate_health([r.health_status for r in all_downstream])

        # Critical dependencies health
        critical_deps = [r for r in (all_upstream + all_downstream) if r.criticality == CriticalityClassification.CRITICAL]
        critical_health = (
            self._aggregate_health([r.health_status for r in critical_deps])
            if critical_deps
            else DependencyHealthStatus.HEALTHY
        )

        # 7. Blast Radius Analysis
        impact = self.blast_analyzer.analyze_impact(tenant_id, target_node.node_id, max_depth=max_depth)
        blast_class = impact.blast_radius_classification
        blast_score = self._compute_blast_radius_score(impact)
        blast_reasons = [
            f"Advisory classification '{blast_class.value}': {len(impact.directly_affected_node_ids)} direct and "
            f"{len(impact.transitively_affected_node_ids)} transitive affected nodes across "
            f"{len(impact.affected_namespaces)} namespace(s) and {len(impact.affected_clusters)} cluster(s)."
        ]

        # 8. Recent changes and operational events
        recent_changes_raw = self.graph_repo.list_changes(
            tenant_id=tenant_id,
            workload_name=target_workload,
            limit=10,
        )
        recent_changes = [
            {
                "change_id": c.change_id,
                "change_kind": c.change_kind.value,
                "description": c.description,
                "changed_at": c.changed_at.isoformat(),
            }
            for c in recent_changes_raw
        ]

        recent_rollbacks = [
            c for c in recent_changes if c["change_kind"] == ChangeKind.ROLLBACK_EXECUTED.value
        ]
        recent_failovers = [
            c for c in recent_changes if c["change_kind"] == ChangeKind.FAILOVER_EXECUTED.value
        ]

        # 9. Constraints and Verification Requirements
        constraints: list[str] = []
        verifications: list[str] = [
            f"Verify target workload '{target_workload}' status is Ready with zero crashloop pods.",
            "Verify steady-state replica availability across target deployment.",
        ]
        sim_requirements: list[str] = [
            f"Simulate dry-run execution against target cluster '{cluster_id or target_node.cluster_id or 'minikube'}'.",
        ]
        warnings: list[str] = []

        if upstream_health == DependencyHealthStatus.UNHEALTHY:
            unhealthy_ups = [r.name for r in all_upstream if r.health_status == DependencyHealthStatus.UNHEALTHY]
            constraints.append(f"Critical upstream dependencies unhealthy: {', '.join(unhealthy_ups)}")
            sim_requirements.append("Simulation must verify upstream dependencies are operational.")
            warnings.append(
                f"Upstream dependency {', '.join(unhealthy_ups)} is UNHEALTHY; action may not restore end-to-end service."
            )

        if downstream_health in (DependencyHealthStatus.DEGRADED, DependencyHealthStatus.UNHEALTHY):
            degraded_downs = [
                r.name
                for r in all_downstream
                if r.health_status in (DependencyHealthStatus.DEGRADED, DependencyHealthStatus.UNHEALTHY)
            ]
            constraints.append(f"Downstream dependent currently degraded: {', '.join(degraded_downs)}")
            verifications.append(f"Verify downstream service(s) '{', '.join(degraded_downs)}' do not further degrade.")
            warnings.append(f"Downstream service {', '.join(degraded_downs)} is currently degraded.")

        if blast_class in (BlastRadiusClassification.CLUSTER, BlastRadiusClassification.MULTI_CLUSTER):
            constraints.append(f"Action blast radius extends across {len(impact.affected_namespaces)} namespaces.")
            verifications.append("Verify no cross-namespace service degradation after action completion.")

        if is_stale or stale_reasons:
            warnings.append("Stale telemetry or topology observed; live confirmation recommended.")

        affected_services = [
            r.name for r in all_downstream if r.node_type == NodeType.SERVICE
        ]
        affected_workloads = [
            r.name for r in all_downstream if r.node_type == NodeType.WORKLOAD
        ]

        directly_affected = [
            r.name for r in direct_downstream
        ]
        indirectly_affected = [
            r.name for r in transitive_downstream
        ]

        # 10. Cross-Environment Intelligence (M5 Phase 4)
        cross_correlations: list[dict[str, Any]] = []
        drift_detected = False
        drift_summary: list[str] = []
        lineage_summary: str | None = None

        try:
            lineages = self.cross_env_service.detect_lineage(tenant_id, target_workload)
            if lineages:
                proms = [l for l in lineages if l.is_promotion]
                if proms:
                    lineage_summary = f"{len(proms)} verified promotion(s) across environments"
                else:
                    lineage_summary = f"{len(lineages)} cross-environment change relation(s)"

            drift = self.cross_env_service.detect_environment_drift(
                tenant_id,
                target_workload,
                source_env="staging",
                target_env=namespace or target_node.environment or "production",
            )
            if drift.image_drift or drift.replica_drift or drift.config_drift:
                drift_detected = True
                drift_summary = list(drift.drift_details)
        except Exception as exc:
            logger.debug("Cross-environment enrichment skipped: %s", exc)

        return DependencySafetyContext(
            tenant_id=tenant_id,
            task_id=task_id,
            action_id=action_id,
            target_resource=target_node.name,
            target_workload=target_workload,
            environment=environment or target_node.environment,
            cluster=cluster_id or target_node.cluster_id,
            namespace=namespace or target_node.namespace,
            direct_upstream_dependencies=direct_upstream,
            direct_downstream_dependents=direct_downstream,
            transitive_upstream_dependencies=transitive_upstream,
            transitive_downstream_dependents=transitive_downstream,
            transitive_dependency_count=transitive_count,
            dependency_depth=max_depth_seen,
            critical_dependency_paths=critical_paths,
            directly_affected_resources=directly_affected,
            indirectly_affected_resources=indirectly_affected,
            affected_services=affected_services,
            affected_workloads=affected_workloads,
            affected_namespaces=impact.affected_namespaces,
            affected_clusters=impact.affected_clusters,
            blast_radius_classification=blast_class,
            blast_radius_score=blast_score,
            blast_radius_reasons=blast_reasons,
            upstream_health_status=upstream_health,
            downstream_health_status=downstream_health,
            target_health_status=target_health,
            critical_dependency_health=critical_health,
            health_observations=[],
            recent_changes=recent_changes,
            change_temporal_correlations=[],
            recent_rollbacks=recent_rollbacks,
            recent_failovers=recent_failovers,
            dependency_constraints=constraints,
            verification_requirements=verifications,
            simulation_requirements=sim_requirements,
            advisory_warnings=warnings,
            cross_environment_correlations=cross_correlations,
            environment_drift_detected=drift_detected,
            environment_drift_summary=drift_summary,
            lineage_summary=lineage_summary,
            graph_snapshot_time=now,
            evidence_ids=[],
            is_stale=is_stale or len(stale_reasons) > 0,
            is_unknown=False,
            stale_reasons=stale_reasons,
        )

    def _resolve_node_health(
        self,
        tenant_id: str,
        node: ContextNode,
        now: datetime,
        stale_reasons: list[str],
    ) -> tuple[DependencyHealthStatus, float | None]:
        """
        Query latest health score for node.
        If missing -> UNKNOWN.
        If older than threshold -> STALE.
        Else -> score mapping.
        """
        # Node must be a workload to have a WorkloadHealthScore
        if node.node_type != NodeType.WORKLOAD:
            return DependencyHealthStatus.UNKNOWN, None

        scores = self.health_repo.get_workload_scores(
            tenant_id=tenant_id,
            workload_name=node.name,
            namespace=node.namespace,
            limit=1,
        )

        if not scores:
            return DependencyHealthStatus.UNKNOWN, None

        score_rec = scores[0]
        score_val = float(score_rec["score"])
        sc_obs = score_rec["observed_at"]
        if isinstance(sc_obs, str):
            sc_obs = datetime.fromisoformat(sc_obs)
        if sc_obs.tzinfo is None:
            sc_obs = sc_obs.replace(tzinfo=timezone.utc)

        age = (now - sc_obs).total_seconds()
        if age > self.freshness_threshold_seconds:
            stale_reasons.append(
                f"Health score for '{node.name}' is {int(age)}s old (threshold is {self.freshness_threshold_seconds}s)"
            )
            return DependencyHealthStatus.STALE, score_val

        if score_val >= 0.8:
            return DependencyHealthStatus.HEALTHY, score_val
        elif score_val >= 0.4:
            return DependencyHealthStatus.DEGRADED, score_val
        else:
            return DependencyHealthStatus.UNHEALTHY, score_val

    @staticmethod
    def _aggregate_health(statuses: list[DependencyHealthStatus]) -> DependencyHealthStatus:
        """
        Deterministic aggregation of multiple dependency health statuses.
        Hierarchy: UNHEALTHY > DEGRADED > STALE > UNKNOWN > HEALTHY.
        """
        if not statuses:
            return DependencyHealthStatus.HEALTHY

        if DependencyHealthStatus.UNHEALTHY in statuses:
            return DependencyHealthStatus.UNHEALTHY
        if DependencyHealthStatus.DEGRADED in statuses:
            return DependencyHealthStatus.DEGRADED
        if DependencyHealthStatus.STALE in statuses:
            return DependencyHealthStatus.STALE
        if DependencyHealthStatus.UNKNOWN in statuses:
            return DependencyHealthStatus.UNKNOWN

        return DependencyHealthStatus.HEALTHY

    @staticmethod
    def _compute_blast_radius_score(impact: Any) -> float:
        """
        Compute normalized 0.0 - 1.0 blast radius score.
        """
        if impact.blast_radius_classification == BlastRadiusClassification.MULTI_CLUSTER:
            return 1.0
        if impact.blast_radius_classification == BlastRadiusClassification.CLUSTER:
            return 0.75
        if impact.blast_radius_classification == BlastRadiusClassification.UNKNOWN:
            return 0.5

        total = impact.total_potentially_affected
        if total > 5:
            return 0.6
        if total > 2:
            return 0.4
        if total > 0:
            return 0.25
        return 0.1
