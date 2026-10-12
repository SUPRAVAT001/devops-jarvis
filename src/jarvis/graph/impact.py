"""
M5 Phase 1 — Advisory Impact & Blast-Radius Analyzer.

Analyzes deterministic graph topology to compute potential impact scope.

CRITICAL INVARIANTS:
1. ADVISORY ONLY — this analysis does NOT authorize, approve, or execute anything.
2. It does NOT modify or replace RiskEngine risk classifications.
3. It does NOT bypass PolicyEngine or Approvals.
4. Unknown or missing topology is explicitly documented, never guessed.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

from jarvis.domain.graph import (
    BlastRadiusClassification,
    ImpactAnalysis,
    NodeType,
)
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.topology import TopologyTraversal

logger = logging.getLogger("jarvis.graph.impact")


class BlastRadiusAnalyzer:
    """
    Advisory blast-radius computation based on deterministic graph traversal.
    """

    def __init__(
        self,
        repository: PostgresContextGraphRepository | None = None,
        traversal: TopologyTraversal | None = None,
    ) -> None:
        self.repo = repository or PostgresContextGraphRepository()
        self.traversal = traversal or TopologyTraversal(self.repo)

    def analyze_impact(
        self,
        tenant_id: str,
        node_id: str,
        max_depth: int = 5,
    ) -> ImpactAnalysis:
        """
        Compute advisory impact and blast radius for a given context node.
        """
        now = datetime.now(timezone.utc)
        subject_node = self.repo.get_node(tenant_id, node_id)

        if not subject_node:
            return ImpactAnalysis(
                tenant_id=tenant_id,
                subject_node_id=node_id,
                subject_type=NodeType.WORKLOAD,
                blast_radius_classification=BlastRadiusClassification.UNKNOWN,
                topology_complete=False,
                unknown_dependencies=[f"Node {node_id} not found in graph"],
                analysis_notes="Advisory analysis: Subject node not found in topology graph.",
                analyzed_at=now,
            )

        downstream = self.traversal.get_downstream_dependents(
            tenant_id=tenant_id,
            node_id=node_id,
            max_depth=max_depth,
        )

        directly_affected: list[str] = []
        transitively_affected: list[str] = []
        namespaces: set[str] = set()
        clusters: set[str] = set()

        if subject_node.namespace:
            namespaces.add(subject_node.namespace)
        if subject_node.cluster_id:
            clusters.add(subject_node.cluster_id)

        max_reached_depth = 0

        for node, depth, _rel in downstream:
            if depth > max_reached_depth:
                max_reached_depth = depth

            if depth == 1:
                directly_affected.append(node.node_id)
            else:
                transitively_affected.append(node.node_id)

            if node.namespace:
                namespaces.add(node.namespace)
            if node.cluster_id:
                clusters.add(node.cluster_id)

        total_affected = len(directly_affected) + len(transitively_affected)

        # Determine classification
        if len(clusters) > 1:
            classification = BlastRadiusClassification.MULTI_CLUSTER
        elif len(namespaces) > 1:
            classification = BlastRadiusClassification.CLUSTER
        elif total_affected > 0:
            classification = BlastRadiusClassification.NAMESPACE
        else:
            classification = BlastRadiusClassification.ISOLATED

        notes = (
            f"Advisory impact: {total_affected} potentially affected resources across "
            f"{len(namespaces)} namespace(s) and {len(clusters)} cluster(s). "
            f"Max dependency depth: {max_reached_depth}. "
            "NOTE: This analysis is ADVISORY ONLY and does not bypass RiskEngine or PolicyEngine."
        )

        return ImpactAnalysis(
            tenant_id=tenant_id,
            subject_node_id=node_id,
            subject_type=subject_node.node_type,
            blast_radius_classification=classification,
            directly_affected_node_ids=directly_affected,
            transitively_affected_node_ids=transitively_affected,
            affected_namespaces=sorted(namespaces),
            affected_clusters=sorted(clusters),
            total_potentially_affected=total_affected,
            max_dependency_depth=max_reached_depth,
            topology_complete=True,
            analysis_notes=notes,
            analyzed_at=now,
        )
