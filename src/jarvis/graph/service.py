"""
M5 Phase 1 — Engineering Context Service.

Composes authoritative data from M2 (Incidents, RCA), M3 (Multi-Cloud, Routing),
M4.2 (Incident Memory), and M4.3 (Health Intelligence) into a structured,
tenant-scoped EngineeringContext.

CRITICAL INVARIANTS:
1. ADVISORY ONLY — EngineeringContext does NOT authorize, approve, or execute actions.
2. Facts vs Inferences are strictly distinguished.
3. No credentials, kubeconfig, private keys, or tokens may enter the context.
4. Tenant isolation is verified on every lookup.
5. Incomplete / missing topology is explicitly documented, never fabricated.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    ChangeRecord,
    ConfidenceLevel,
    ContextEdge,
    ContextNode,
    EdgeType,
    EngineeringContext,
    ImpactAnalysis,
    NodeType,
    TemporalCorrelation,
)
from jarvis.domain.health import HealthFinding, DriftFinding
from jarvis.graph.change import ChangeIntelligenceEngine
from jarvis.graph.impact import BlastRadiusAnalyzer
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.topology import DeterministicTopologyBuilder, TopologyTraversal
from jarvis.health.repository import HealthIntelligenceRepository
from jarvis.memory.repository import PostgresIncidentMemoryRepository

logger = logging.getLogger("jarvis.graph.service")


class EngineeringContextService:
    """
    High-level coordinator for engineering context graph, change tracking, and multi-source context assembly.
    """

    def __init__(
        self,
        graph_repo: PostgresContextGraphRepository | None = None,
        health_repo: HealthIntelligenceRepository | None = None,
        incident_repo: PostgresIncidentRepository | None = None,
        memory_repo: PostgresIncidentMemoryRepository | None = None,
    ) -> None:
        self.graph_repo = graph_repo or PostgresContextGraphRepository()
        self.health_repo = health_repo or HealthIntelligenceRepository()
        self.incident_repo = incident_repo or PostgresIncidentRepository()
        self.memory_repo = memory_repo or PostgresIncidentMemoryRepository()

        self.topology_builder = DeterministicTopologyBuilder(self.graph_repo)
        self.traversal = TopologyTraversal(self.graph_repo)
        self.change_engine = ChangeIntelligenceEngine(self.graph_repo)
        self.blast_analyzer = BlastRadiusAnalyzer(self.graph_repo, self.traversal)

    # -----------------------------------------------------------------------
    # Context Assembly
    # -----------------------------------------------------------------------

    def assemble_workload_context(
        self,
        tenant_id: str,
        workload_name: str,
        namespace: str = "default",
        cluster_id: str = "primary",
        environment: str = "production",
    ) -> EngineeringContext:
        """
        Assemble rich, structured engineering context for a specific workload.
        Composes topology, recent changes, health findings, incidents, and historical memory.
        """
        now = datetime.now(timezone.utc)
        external_id = f"{cluster_id}/{namespace}/{workload_name}"

        # 1. Resolve or create workload node
        workload_node = self.graph_repo.get_node_by_external_id(
            tenant_id, NodeType.WORKLOAD, external_id
        )
        if not workload_node:
            workload_node = self.topology_builder.build_workload_topology(
                tenant_id=tenant_id,
                cluster_id=cluster_id,
                namespace=namespace,
                workload_name=workload_name,
                observed_at=now,
            )

        # 2. Dependencies (upstream)
        deps = self.traversal.get_upstream_dependencies(tenant_id, workload_node.node_id)
        dep_node_ids = [node.node_id for node, _depth, _rel in deps]

        # 3. Related Services (incoming SELECTS / ROUTES_TO)
        incoming_edges = self.graph_repo.get_incoming_edges(tenant_id, workload_node.node_id)
        related_service_ids: list[str] = []
        for edge in incoming_edges:
            if edge.edge_type in (EdgeType.SELECTS, EdgeType.ROUTES_TO):
                svc_node = self.graph_repo.get_node(tenant_id, edge.source_node_id)
                if svc_node and svc_node.external_id not in related_service_ids:
                    related_service_ids.append(svc_node.external_id)

        # 4. Recent Changes
        changes = self.graph_repo.list_changes(
            tenant_id=tenant_id,
            workload_name=workload_name,
            limit=20,
        )
        recent_change_ids = [ch.change_id for ch in changes]

        # 5. Current Health & Drift Findings
        active_health_finding_ids: list[str] = []
        try:
            health_findings = self.health_repo.list_findings(
                tenant_id=tenant_id,
                workload_name=workload_name,
                limit=20,
            )
            active_health_finding_ids = [f.finding_id for f in health_findings]
        except Exception as exc:
            logger.warning("Failed querying health findings for context: %s", exc)

        active_drift_finding_ids: list[str] = []
        try:
            drift_findings = self.health_repo.list_drift_findings(
                tenant_id=tenant_id,
                workload_name=workload_name,
                limit=20,
            )
            active_drift_finding_ids = [df.drift_id for df in drift_findings]
        except Exception as exc:
            logger.warning("Failed querying drift findings for context: %s", exc)

        # 6. Related Incidents
        related_incident_ids: list[str] = []
        try:
            incidents = self.incident_repo.list_incidents(
                tenant_id=tenant_id,
                limit=20,
            )
            for inc in incidents:
                # If workload is mentioned in incident affected targets or title/summary
                if (
                    workload_name in inc.title
                    or workload_name in inc.summary
                    or any(workload_name in t for t in inc.affected_targets)
                ):
                    related_incident_ids.append(inc.incident_id)
        except Exception as exc:
            logger.warning("Failed querying incidents for context: %s", exc)

        # 7. Post-Incident Learning & Remediation Outcomes
        learning_record_ids: list[str] = []
        try:
            learnings = self.memory_repo.list_learning_records(
                tenant_id=tenant_id,
                limit=20,
            )
            for lr in learnings:
                if workload_name in str(lr.triggering_incident_id):
                    learning_record_ids.append(lr.record_id)
        except Exception as exc:
            logger.warning("Failed querying learning records for context: %s", exc)

        # 8. Advisory Impact Analysis
        impact = self.blast_analyzer.analyze_impact(tenant_id, workload_node.node_id)

        # 9. Temporal Correlations (changes correlated with recent health findings)
        correlations: list[TemporalCorrelation] = []
        for fid in active_health_finding_ids[:5]:
            corrs = self.change_engine.correlate_with_observation(
                tenant_id=tenant_id,
                observation_id=fid,
                observation_type=NodeType.HEALTH_FINDING,
                observation_time=now,
                workload_name=workload_name,
                namespace=namespace,
                cluster_id=cluster_id,
            )
            correlations.extend(corrs)

        context_notes = [
            "Engineering context assembled from authoritative platform registries.",
            "ADVISORY ONLY: Topology and impact data inform operational understanding and do not authorize execution.",
        ]
        if not dep_node_ids:
            context_notes.append("No upstream dependencies declared in cluster manifest.")

        return EngineeringContext(
            tenant_id=tenant_id,
            subject_node_id=workload_node.node_id,
            subject_type=NodeType.WORKLOAD,
            subject_external_id=external_id,
            resource_name=workload_name,
            namespace=namespace,
            cluster_id=cluster_id,
            environment=environment,
            workload_name=workload_name,
            related_service_ids=related_service_ids,
            dependency_node_ids=dep_node_ids,
            recent_change_ids=recent_change_ids,
            current_health_finding_ids=active_health_finding_ids,
            current_drift_finding_ids=active_drift_finding_ids,
            related_incident_ids=related_incident_ids,
            learning_record_ids=learning_record_ids,
            impact_analysis=impact,
            temporal_correlations=correlations,
            topology_snapshot_version=now.isoformat(),
            topology_completeness="complete" if impact.topology_complete else "partial",
            assembled_at=now,
            context_notes=context_notes,
        )

    def assemble_incident_context(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> EngineeringContext | None:
        """
        Assemble structured engineering context centered around a specific incident.
        """
        now = datetime.now(timezone.utc)
        if hasattr(self.incident_repo, "get_incident"):
            incident = self.incident_repo.get_incident(tenant_id, incident_id)
        elif hasattr(self.incident_repo, "get_by_id"):
            incident = self.incident_repo.get_by_id(incident_id=incident_id, tenant_id=tenant_id)
        else:
            incident = None
        if not incident:
            return None

        # Identify primary workload from incident fields
        workload_name = incident.workload
        namespace = incident.namespace or "default"
        if not workload_name and incident.affected_resources:
            for target in incident.affected_resources:
                parts = target.split("/")
                if len(parts) >= 2:
                    workload_name = parts[1]
                    break
                elif target:
                    workload_name = target
                    break

        if not workload_name:
            workload_name = "unknown-workload"

        # Reuse workload assembly and enrich with incident focus
        ctx = self.assemble_workload_context(
            tenant_id=tenant_id,
            workload_name=workload_name,
            namespace=namespace,
        )

        # Correlate changes with this incident
        incident_correlations = self.change_engine.correlate_with_observation(
            tenant_id=tenant_id,
            observation_id=incident_id,
            observation_type=NodeType.INCIDENT,
            observation_time=incident.started_at,
            workload_name=workload_name if workload_name != "unknown-workload" else None,
            namespace=namespace,
        )

        all_correlations = ctx.temporal_correlations + incident_correlations

        return EngineeringContext(
            tenant_id=tenant_id,
            subject_node_id=ctx.subject_node_id,
            subject_type=NodeType.INCIDENT,
            subject_external_id=incident_id,
            resource_name=workload_name,
            namespace=namespace,
            cluster_id=ctx.cluster_id,
            environment=ctx.environment,
            workload_name=workload_name,
            related_service_ids=ctx.related_service_ids,
            dependency_node_ids=ctx.dependency_node_ids,
            recent_change_ids=ctx.recent_change_ids,
            current_health_finding_ids=ctx.current_health_finding_ids,
            current_drift_finding_ids=ctx.current_drift_finding_ids,
            related_incident_ids=[incident_id] + [i for i in ctx.related_incident_ids if i != incident_id],
            learning_record_ids=ctx.learning_record_ids,
            evidence_reference_ids=[e.evidence_id for e in incident.evidence],
            impact_analysis=ctx.impact_analysis,
            temporal_correlations=all_correlations,
            topology_snapshot_version=now.isoformat(),
            topology_completeness=ctx.topology_completeness,
            assembled_at=now,
            context_notes=[
                f"Engineering context assembled for incident '{incident_id}' ({incident.title}).",
                "Temporal correlations indicate changes observed near incident detection without causal attribution.",
            ],
        )

    def assemble_health_finding_context(
        self,
        tenant_id: str,
        finding_id: str,
    ) -> EngineeringContext | None:
        """
        Assemble structured engineering context centered around a specific health finding.
        """
        now = datetime.now(timezone.utc)
        finding = self.health_repo.get_finding(tenant_id, finding_id)
        if not finding:
            return None

        ctx = self.assemble_workload_context(
            tenant_id=tenant_id,
            workload_name=finding.workload_name,
            namespace=finding.namespace or "default",
            cluster_id=finding.cluster_id or "primary",
        )

        return EngineeringContext(
            tenant_id=tenant_id,
            subject_node_id=ctx.subject_node_id,
            subject_type=NodeType.HEALTH_FINDING,
            subject_external_id=finding_id,
            resource_name=finding.workload_name,
            namespace=finding.namespace,
            cluster_id=finding.cluster_id,
            environment=ctx.environment,
            workload_name=finding.workload_name,
            related_service_ids=ctx.related_service_ids,
            dependency_node_ids=ctx.dependency_node_ids,
            recent_change_ids=ctx.recent_change_ids,
            current_health_finding_ids=[finding_id] + [f for f in ctx.current_health_finding_ids if f != finding_id],
            current_drift_finding_ids=ctx.current_drift_finding_ids,
            related_incident_ids=ctx.related_incident_ids,
            impact_analysis=ctx.impact_analysis,
            temporal_correlations=ctx.temporal_correlations,
            assembled_at=now,
            context_notes=[
                f"Engineering context assembled for health finding '{finding_id}' ({finding.kind.value}).",
                f"Finding details: {finding.message}",
            ],
        )

    # -----------------------------------------------------------------------
    # Ingestion & Synchronization
    # -----------------------------------------------------------------------

    def sync_from_kubernetes_observations(
        self,
        tenant_id: str,
        cluster_id: str,
        cluster_name: str,
        environment: str = "production",
        workloads: list[dict[str, Any]] | None = None,
        observed_at: datetime | None = None,
    ) -> dict[str, int]:
        """
        Synchronize graph topology from observed Kubernetes state without direct execution.
        Returns counts of nodes and edges created/updated.
        """
        now = observed_at or datetime.now(timezone.utc)

        namespaces = list({w.get("namespace", "default") for w in (workloads or [])})
        self.topology_builder.build_cluster_hierarchy(
            tenant_id=tenant_id,
            cluster_id=cluster_id,
            cluster_name=cluster_name,
            environment=environment,
            namespaces=namespaces,
            observed_at=now,
        )

        nodes_count = len(namespaces) + 1
        edges_count = len(namespaces)

        for w in workloads or []:
            name = w.get("name")
            ns = w.get("namespace", "default")
            labels = w.get("labels", {})
            replicas = w.get("replicas", 1)
            containers = w.get("containers", [])
            services = w.get("services", [])
            config_maps = w.get("config_maps", [])

            self.topology_builder.build_workload_topology(
                tenant_id=tenant_id,
                cluster_id=cluster_id,
                namespace=ns,
                workload_name=name,
                labels=labels,
                replicas=replicas,
                containers=containers,
                services=services,
                config_maps=config_maps,
                observed_at=now,
            )
            nodes_count += 1 + len(services) + len(config_maps)
            edges_count += 1 + (len(services) * 2) + len(config_maps)

        return {"nodes_synced": nodes_count, "edges_synced": edges_count}
