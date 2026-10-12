"""
M5 Phase 1 — Deterministic Topology & Dependency Intelligence.

Constructs and traverses deterministic engineering relationships between infrastructure nodes.

KEY INVARIANTS:
1. Topology construction is STRICTLY DETERMINISTIC — no LLM speculation or invented links.
2. FACT confidence is assigned to deterministically observed relationships (e.g. selectors, namespaces).
3. 'caused_by' edges are strictly forbidden.
4. Missing / incomplete topology is explicitly tracked as unknown rather than guessed.
5. All traversals are tenant-scoped and cycle-safe.
"""

from __future__ import annotations

import logging
from collections import deque
from datetime import datetime, timezone
from typing import Any

from jarvis.domain.graph import (
    ConfidenceLevel,
    ContextEdge,
    ContextNode,
    EdgeType,
    NodeType,
)
from jarvis.graph.repository import PostgresContextGraphRepository

logger = logging.getLogger("jarvis.graph.topology")


class DeterministicTopologyBuilder:
    """
    Constructs deterministic graph representations from structured Kubernetes & platform observations.
    """

    def __init__(self, repository: PostgresContextGraphRepository | None = None) -> None:
        self.repo = repository or PostgresContextGraphRepository()

    def build_cluster_hierarchy(
        self,
        tenant_id: str,
        cluster_id: str,
        cluster_name: str,
        environment: str | None = "production",
        namespaces: list[str] | None = None,
        observed_at: datetime | None = None,
    ) -> ContextNode:
        """Create or update a Cluster node and contain its namespaces."""
        now = observed_at or datetime.now(timezone.utc)

        cluster_node = self.repo.upsert_node(
            ContextNode(
                tenant_id=tenant_id,
                node_type=NodeType.CLUSTER,
                external_id=cluster_id,
                name=cluster_name,
                cluster_id=cluster_id,
                environment=environment,
                observed_at=now,
            )
        )

        for ns in namespaces or []:
            ns_node = self.repo.upsert_node(
                ContextNode(
                    tenant_id=tenant_id,
                    node_type=NodeType.NAMESPACE,
                    external_id=f"{cluster_id}/{ns}",
                    name=ns,
                    namespace=ns,
                    cluster_id=cluster_id,
                    environment=environment,
                    observed_at=now,
                )
            )
            # Cluster CONTAINS Namespace
            self.repo.add_edge(
                ContextEdge(
                    tenant_id=tenant_id,
                    source_node_id=cluster_node.node_id,
                    target_node_id=ns_node.node_id,
                    edge_type=EdgeType.CONTAINS,
                    confidence=ConfidenceLevel.FACT,
                    rationale=f"Cluster {cluster_id} contains namespace {ns}",
                    observed_at=now,
                )
            )

        return cluster_node

    def build_workload_topology(
        self,
        tenant_id: str,
        cluster_id: str,
        namespace: str,
        workload_name: str,
        workload_type: str = "deployment",
        labels: dict[str, str] | None = None,
        replicas: int = 1,
        containers: list[dict[str, Any]] | None = None,
        services: list[str] | None = None,
        config_maps: list[str] | None = None,
        observed_at: datetime | None = None,
    ) -> ContextNode:
        """
        Create or update a Workload node with its associated container, config, and service relationships.
        """
        now = observed_at or datetime.now(timezone.utc)
        clean_labels = labels or {}

        props = {
            "workload_type": workload_type,
            "replicas": replicas,
            "container_count": len(containers or []),
        }
        if containers:
            props["images"] = [c.get("image") for c in containers if c.get("image")]

        workload_node = self.repo.upsert_node(
            ContextNode(
                tenant_id=tenant_id,
                node_type=NodeType.WORKLOAD,
                external_id=f"{cluster_id}/{namespace}/{workload_name}",
                name=workload_name,
                namespace=namespace,
                cluster_id=cluster_id,
                labels=clean_labels,
                properties=props,
                observed_at=now,
            )
        )

        # Ensure Namespace node exists and links to Workload
        ns_node = self.repo.get_node_by_external_id(
            tenant_id, NodeType.NAMESPACE, f"{cluster_id}/{namespace}"
        )
        if ns_node:
            self.repo.add_edge(
                ContextEdge(
                    tenant_id=tenant_id,
                    source_node_id=ns_node.node_id,
                    target_node_id=workload_node.node_id,
                    edge_type=EdgeType.CONTAINS,
                    confidence=ConfidenceLevel.FACT,
                    rationale=f"Namespace {namespace} contains workload {workload_name}",
                    observed_at=now,
                )
            )

        # Link ConfigMaps (configured_by)
        for cm in config_maps or []:
            cm_node = self.repo.upsert_node(
                ContextNode(
                    tenant_id=tenant_id,
                    node_type=NodeType.CONFIGURATION,
                    external_id=f"{cluster_id}/{namespace}/{cm}",
                    name=cm,
                    namespace=namespace,
                    cluster_id=cluster_id,
                    observed_at=now,
                )
            )
            self.repo.add_edge(
                ContextEdge(
                    tenant_id=tenant_id,
                    source_node_id=workload_node.node_id,
                    target_node_id=cm_node.node_id,
                    edge_type=EdgeType.CONFIGURED_BY,
                    confidence=ConfidenceLevel.FACT,
                    rationale=f"Workload {workload_name} configured by ConfigMap {cm}",
                    observed_at=now,
                )
            )

        # Link Services (Service SELECTS Workload, Service ROUTES_TO Workload)
        for svc in services or []:
            svc_node = self.repo.upsert_node(
                ContextNode(
                    tenant_id=tenant_id,
                    node_type=NodeType.SERVICE,
                    external_id=f"{cluster_id}/{namespace}/{svc}",
                    name=svc,
                    namespace=namespace,
                    cluster_id=cluster_id,
                    observed_at=now,
                )
            )
            self.repo.add_edge(
                ContextEdge(
                    tenant_id=tenant_id,
                    source_node_id=svc_node.node_id,
                    target_node_id=workload_node.node_id,
                    edge_type=EdgeType.SELECTS,
                    confidence=ConfidenceLevel.FACT,
                    rationale=f"Service {svc} selector matches workload {workload_name}",
                    observed_at=now,
                )
            )
            self.repo.add_edge(
                ContextEdge(
                    tenant_id=tenant_id,
                    source_node_id=svc_node.node_id,
                    target_node_id=workload_node.node_id,
                    edge_type=EdgeType.ROUTES_TO,
                    confidence=ConfidenceLevel.FACT,
                    rationale=f"Service {svc} routes traffic to workload {workload_name}",
                    observed_at=now,
                )
            )

        return workload_node

    def register_dependency(
        self,
        tenant_id: str,
        consumer_node_id: str,
        provider_node_id: str,
        rationale: str,
        confidence: ConfidenceLevel = ConfidenceLevel.FACT,
        observed_at: datetime | None = None,
    ) -> ContextEdge:
        """Register a directed dependency: consumer DEPENDS_ON provider."""
        now = observed_at or datetime.now(timezone.utc)
        return self.repo.add_edge(
            ContextEdge(
                tenant_id=tenant_id,
                source_node_id=consumer_node_id,
                target_node_id=provider_node_id,
                edge_type=EdgeType.DEPENDS_ON,
                confidence=confidence,
                rationale=rationale,
                observed_at=now,
            )
        )


from jarvis.domain.dependency_safety import CriticalityClassification


def classify_node_criticality(node: ContextNode) -> tuple[CriticalityClassification, str]:
    """
    Deterministic criticality classification for an infrastructure node.

    INVARIANTS:
    - Never invent criticality from resource name alone.
    - If metadata does not indicate criticality, return UNKNOWN.
    """
    labels = node.labels or {}
    props = node.properties or {}

    # Check explicit criticality labels
    crit_label = str(labels.get("criticality", "")).lower()
    if crit_label in ("critical", "high", "tier-0", "tier-1"):
        return CriticalityClassification.CRITICAL, f"Criticality label '{crit_label}'"
    if crit_label in ("low", "non-critical", "tier-3", "tier-4"):
        return CriticalityClassification.NON_CRITICAL, f"Non-critical label '{crit_label}'"

    tier_label = str(labels.get("tier", "")).lower()
    if tier_label in ("tier-0", "tier-1", "0", "1"):
        return CriticalityClassification.CRITICAL, f"Tier label '{tier_label}'"
    if tier_label in ("tier-3", "tier-4", "3", "4"):
        return CriticalityClassification.NON_CRITICAL, f"Non-critical tier '{tier_label}'"

    # Check explicit properties
    if props.get("is_stateful") is True:
        return CriticalityClassification.CRITICAL, "Stateful workload property"
    if str(props.get("workload_type", "")).lower() in ("statefulset",):
        return CriticalityClassification.CRITICAL, "StatefulSet workload kind"

    crit_prop = str(props.get("criticality", "")).lower()
    if crit_prop in ("critical", "high"):
        return CriticalityClassification.CRITICAL, f"Criticality property '{crit_prop}'"
    if crit_prop in ("low", "non-critical"):
        return CriticalityClassification.NON_CRITICAL, f"Non-critical property '{crit_prop}'"

    role = str(props.get("role", "")).lower()
    comp = str(props.get("component", "")).lower()
    if node.environment == "production" and (
        role in ("database", "datastore", "primary-db") or comp in ("database", "datastore")
    ):
        return CriticalityClassification.CRITICAL, f"Production datastore role '{role or comp}'"

    return CriticalityClassification.UNKNOWN, "No deterministic criticality metadata"


class TopologyTraversal:
    """
    Tenant-isolated, cycle-safe graph traversal for dependency and blast-radius analysis.
    """

    def __init__(self, repository: PostgresContextGraphRepository | None = None) -> None:
        self.repo = repository or PostgresContextGraphRepository()

    def get_upstream_dependencies(
        self,
        tenant_id: str,
        node_id: str,
        max_depth: int = 5,
        max_nodes: int = 50,
    ) -> list[tuple[ContextNode, int, str]]:
        """
        Find all nodes that node_id depends on or is configured by (upstream).
        Returns list of (node, depth, relationship_type) with deterministic sorting and bounds.
        """
        visited: set[str] = {node_id}
        queue: deque[tuple[str, int]] = deque([(node_id, 0)])
        results: list[tuple[ContextNode, int, str]] = []

        upstream_edge_types = {EdgeType.DEPENDS_ON, EdgeType.CONFIGURED_BY, EdgeType.RUNS_ON}

        while queue and len(results) < max_nodes:
            curr_id, depth = queue.popleft()
            if depth >= max_depth:
                continue

            outgoing = self.repo.get_outgoing_edges(tenant_id, curr_id)
            outgoing_sorted = sorted(outgoing, key=lambda e: (e.edge_type.value, e.target_node_id))
            for edge in outgoing_sorted:
                if edge.edge_type in upstream_edge_types and edge.target_node_id not in visited:
                    visited.add(edge.target_node_id)
                    target_node = self.repo.get_node(tenant_id, edge.target_node_id)
                    if target_node:
                        results.append((target_node, depth + 1, edge.edge_type.value))
                        queue.append((edge.target_node_id, depth + 1))
                        if len(results) >= max_nodes:
                            break

        results.sort(key=lambda item: (item[1], item[0].name, item[0].node_id))
        return results

    def get_downstream_dependents(
        self,
        tenant_id: str,
        node_id: str,
        max_depth: int = 5,
        max_nodes: int = 50,
    ) -> list[tuple[ContextNode, int, str]]:
        """
        Find all nodes that depend on or route to node_id (downstream - will be affected if node_id degrades).
        Returns list of (node, depth, relationship_type) with deterministic sorting and bounds.
        """
        visited: set[str] = {node_id}
        queue: deque[tuple[str, int]] = deque([(node_id, 0)])
        results: list[tuple[ContextNode, int, str]] = []

        downstream_incoming_types = {
            EdgeType.DEPENDS_ON,
            EdgeType.CONFIGURED_BY,
            EdgeType.SELECTS,
            EdgeType.ROUTES_TO,
        }

        while queue and len(results) < max_nodes:
            curr_id, depth = queue.popleft()
            if depth >= max_depth:
                continue

            # Check who points to curr_id with depends_on / selects / routes_to
            incoming = self.repo.get_incoming_edges(tenant_id, curr_id)
            incoming_sorted = sorted(incoming, key=lambda e: (e.edge_type.value, e.source_node_id))
            for edge in incoming_sorted:
                if edge.edge_type in downstream_incoming_types and edge.source_node_id not in visited:
                    visited.add(edge.source_node_id)
                    source_node = self.repo.get_node(tenant_id, edge.source_node_id)
                    if source_node:
                        results.append((source_node, depth + 1, edge.edge_type.value))
                        queue.append((edge.source_node_id, depth + 1))
                        if len(results) >= max_nodes:
                            break

            if len(results) >= max_nodes:
                break

            # Also check if curr_id is a container (Namespace CONTAINS Workload)
            outgoing = self.repo.get_outgoing_edges(tenant_id, curr_id, EdgeType.CONTAINS)
            outgoing_sorted = sorted(outgoing, key=lambda e: (e.edge_type.value, e.target_node_id))
            for edge in outgoing_sorted:
                if edge.target_node_id not in visited:
                    visited.add(edge.target_node_id)
                    target_node = self.repo.get_node(tenant_id, edge.target_node_id)
                    if target_node:
                        results.append((target_node, depth + 1, EdgeType.CONTAINS.value))
                        queue.append((edge.target_node_id, depth + 1))
                        if len(results) >= max_nodes:
                            break

        results.sort(key=lambda item: (item[1], item[0].name, item[0].node_id))
        return results

    def find_dependency_paths(
        self,
        tenant_id: str,
        start_node_id: str,
        direction: str = "upstream",
        max_depth: int = 5,
        max_nodes: int = 50,
    ) -> list[list[tuple[ContextNode, str]]]:
        """
        Deterministically discover multi-hop paths of (ContextNode, edge_type).
        direction: "upstream" follows outgoing depends_on/configured_by edges.
                   "downstream" follows incoming depends_on/selects/routes_to edges.
        Cycle-safe and bounded by max_depth and max_nodes.
        """
        paths: list[list[tuple[ContextNode, str]]] = []
        start_node = self.repo.get_node(tenant_id, start_node_id)
        if not start_node:
            return paths

        upstream_edge_types = {EdgeType.DEPENDS_ON, EdgeType.CONFIGURED_BY, EdgeType.RUNS_ON}
        downstream_incoming_types = {
            EdgeType.DEPENDS_ON,
            EdgeType.CONFIGURED_BY,
            EdgeType.SELECTS,
            EdgeType.ROUTES_TO,
        }

        # Queue contains: (current_node_id, current_path, visited_in_path)
        queue: deque[tuple[str, list[tuple[ContextNode, str]], set[str]]] = deque(
            [(start_node_id, [(start_node, "root")], {start_node_id})]
        )

        total_nodes_visited = 1

        while queue and total_nodes_visited < max_nodes:
            curr_id, current_path, in_path = queue.popleft()
            depth = len(current_path) - 1

            if depth >= max_depth:
                if len(current_path) > 1:
                    paths.append(current_path)
                continue

            extended = False

            if direction == "upstream":
                edges = self.repo.get_outgoing_edges(tenant_id, curr_id)
                edges_sorted = sorted(edges, key=lambda e: (e.edge_type.value, e.target_node_id))
                for edge in edges_sorted:
                    if edge.edge_type in upstream_edge_types and edge.target_node_id not in in_path:
                        target_node = self.repo.get_node(tenant_id, edge.target_node_id)
                        if target_node:
                            extended = True
                            total_nodes_visited += 1
                            new_path = list(current_path) + [(target_node, edge.edge_type.value)]
                            new_in_path = set(in_path)
                            new_in_path.add(edge.target_node_id)
                            queue.append((edge.target_node_id, new_path, new_in_path))
                            paths.append(new_path)
            else:
                edges = self.repo.get_incoming_edges(tenant_id, curr_id)
                edges_sorted = sorted(edges, key=lambda e: (e.edge_type.value, e.source_node_id))
                for edge in edges_sorted:
                    if edge.edge_type in downstream_incoming_types and edge.source_node_id not in in_path:
                        source_node = self.repo.get_node(tenant_id, edge.source_node_id)
                        if source_node:
                            extended = True
                            total_nodes_visited += 1
                            new_path = list(current_path) + [(source_node, edge.edge_type.value)]
                            new_in_path = set(in_path)
                            new_in_path.add(edge.source_node_id)
                            queue.append((edge.source_node_id, new_path, new_in_path))
                            paths.append(new_path)

        # Deterministic sorting of discovered paths
        paths.sort(key=lambda p: (len(p), [node.name for node, _ in p]))
        return paths
