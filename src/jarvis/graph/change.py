"""
M5 Phase 1 — Change Intelligence Engine.

Provides deterministic recording and temporal/structural correlation for engineering changes.

CRITICAL INVARIANTS:
1. Changes are RECORDED from authoritative systems (Tasks, Failover, Rollback, Deployments) — NEVER fabricated.
2. Temporal & structural correlations MUST NOT claim causality.
   - Allowed: "Change X occurred 42.0 seconds before HealthFinding Y on workload Z"
   - FORBIDDEN: "Change X caused incident Y"
3. All operations are strictly tenant-isolated.
4. Confidence levels and temporal offsets are explicitly tracked.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from jarvis.domain.graph import (
    ChangeKind,
    ChangeRecord,
    ConfidenceLevel,
    ContextEdge,
    ContextNode,
    EdgeType,
    NodeType,
    TemporalCorrelation,
)
from jarvis.graph.repository import PostgresContextGraphRepository

logger = logging.getLogger("jarvis.graph.change")


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class ChangeIntelligenceEngine:
    """
    Deterministic tracking and temporal/structural correlation of engineering changes.
    """

    def __init__(self, repository: PostgresContextGraphRepository | None = None) -> None:
        self.repo = repository or PostgresContextGraphRepository()

    def record_change(
        self,
        tenant_id: str,
        change_kind: ChangeKind,
        source_type: NodeType,
        source_id: str,
        description: str,
        changed_at: datetime | None = None,
        target_resource_id: str | None = None,
        workload_name: str | None = None,
        namespace: str | None = None,
        cluster_id: str | None = None,
        environment: str | None = None,
        previous_value: str | None = None,
        new_value: str | None = None,
        image_digest: str | None = None,
        correlation_id: str | None = None,
        causation_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ChangeRecord:
        """
        Persist a deterministic change record and link it to the target resource node.
        """
        now = _ensure_utc(changed_at) or datetime.now(timezone.utc)
        ck = ChangeKind(change_kind) if isinstance(change_kind, str) else change_kind
        st = NodeType(source_type) if isinstance(source_type, str) else source_type

        change = ChangeRecord(
            tenant_id=tenant_id,
            change_kind=ck,
            source_type=st,
            source_id=source_id,
            target_resource_id=target_resource_id,
            cluster_id=cluster_id,
            namespace=namespace,
            workload_name=workload_name,
            environment=environment,
            description=description,
            previous_value=previous_value,
            new_value=new_value,
            image_digest=image_digest,
            changed_at=now,
            correlation_id=correlation_id,
            causation_id=causation_id,
            metadata=metadata or {},
        )

        persisted = self.repo.record_change(change)

        # Register Change as a ContextNode so it can participate in the graph
        props = {
            "change_kind": ck.value,
            "source_type": st.value,
            "source_id": source_id,
            "previous_value": previous_value,
            "new_value": new_value,
        }
        if image_digest:
            props["image_digest"] = image_digest

        change_node = self.repo.upsert_node(
            ContextNode(
                tenant_id=tenant_id,
                node_type=NodeType.CHANGE,
                external_id=persisted.change_id,
                name=f"Change: {ck.value} on {workload_name or 'resource'}",
                namespace=namespace,
                cluster_id=cluster_id,
                environment=environment,
                properties=props,
                observed_at=now,
            )
        )

        # If we have a target_resource_id, create an edge
        if target_resource_id:
            self.repo.add_edge(
                ContextEdge(
                    tenant_id=tenant_id,
                    source_node_id=target_resource_id,
                    target_node_id=change_node.node_id,
                    edge_type=EdgeType.CHANGED_BY,
                    confidence=ConfidenceLevel.FACT,
                    rationale=f"Resource changed by {change_kind.value}: {description}",
                    observed_at=now,
                )
            )

        return persisted

    def correlate_with_observation(
        self,
        tenant_id: str,
        observation_id: str,
        observation_type: NodeType,
        observation_time: datetime,
        workload_name: str | None = None,
        namespace: str | None = None,
        cluster_id: str | None = None,
        time_window_seconds: float = 900.0,  # 15 minutes default
    ) -> list[TemporalCorrelation]:
        """
        Correlate recent changes with an observation (e.g., incident or health finding).
        Performs strictly temporal and structural correlation.
        NEVER claims causality without deterministic proof.
        """
        obs_utc = _ensure_utc(observation_time) or datetime.now(timezone.utc)
        since_time = datetime.fromtimestamp(
            obs_utc.timestamp() - time_window_seconds, tz=timezone.utc
        )

        recent_changes = self.repo.list_changes(
            tenant_id=tenant_id,
            workload_name=workload_name,
            since=since_time,
            limit=50,
        )

        correlations: list[TemporalCorrelation] = []

        for ch in recent_changes:
            # Check structural overlap
            shared_res: list[str] = []
            if workload_name and ch.workload_name == workload_name:
                shared_res.append(f"workload:{workload_name}")
            if namespace and ch.namespace == namespace:
                shared_res.append(f"namespace:{namespace}")
            if cluster_id and ch.cluster_id == cluster_id:
                shared_res.append(f"cluster:{cluster_id}")

            # If workload is specified, require workload match or namespace match
            if workload_name and not shared_res:
                continue

            delta_sec = obs_utc.timestamp() - ch.changed_at.timestamp()

            # Format strictly factual, non-causal description
            if delta_sec >= 0:
                desc = (
                    f"Change '{ch.change_kind.value}' ({ch.description}) occurred "
                    f"{delta_sec:.1f}s before {observation_type.value} '{observation_id}'"
                )
            else:
                desc = (
                    f"Change '{ch.change_kind.value}' ({ch.description}) occurred "
                    f"{abs(delta_sec):.1f}s after {observation_type.value} '{observation_id}'"
                )

            tc = TemporalCorrelation(
                tenant_id=tenant_id,
                change_id=ch.change_id,
                observation_id=observation_id,
                observation_type=observation_type,
                time_delta_seconds=delta_sec,
                shared_resources=shared_res,
                description=desc,
            )
            correlations.append(tc)

            # Record graph edge between change and observation if nodes exist
            ch_node = self.repo.get_node_by_external_id(
                tenant_id, NodeType.CHANGE, ch.change_id
            )
            obs_node = self.repo.get_node_by_external_id(
                tenant_id, observation_type, observation_id
            )
            if ch_node and obs_node:
                self.repo.add_edge(
                    ContextEdge(
                        tenant_id=tenant_id,
                        source_node_id=ch_node.node_id,
                        target_node_id=obs_node.node_id,
                        edge_type=EdgeType.CORRELATED_WITH,
                        confidence=ConfidenceLevel.HIGH if shared_res else ConfidenceLevel.MEDIUM,
                        rationale=desc,
                        temporal_offset_seconds=delta_sec,
                        observed_at=obs_utc,
                    )
                )

        return correlations
