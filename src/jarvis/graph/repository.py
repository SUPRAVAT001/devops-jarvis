"""
M5 Phase 1 — Engineering Context Graph PostgreSQL Repository.

Provides atomic, strictly tenant-scoped storage and retrieval for:
- ContextNode: Infrastructure context nodes
- ContextEdge: Directed relationships between context nodes
- ChangeRecord: Deterministic records of observed change events

SECURITY & ARCHITECTURAL INVARIANTS:
1. Every query strictly enforces tenant_id predicate.
2. Cross-tenant access is physically impossible.
3. No credentials, kubeconfig, private keys, or tokens stored or returned.
4. ON DELETE CASCADE ensures integrity for dependent edges.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import and_, delete, desc, select

from jarvis.db.models import ChangeRecordModel, ContextEdgeModel, ContextNodeModel
from jarvis.db.session import SessionLocal
from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    ChangeRecord,
    ConfidenceLevel,
    ContextEdge,
    ContextNode,
    EdgeType,
    NodeType,
)

logger = logging.getLogger("jarvis.graph.repository")


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _scrub_properties(props: dict[str, Any]) -> dict[str, Any]:
    """Sanitize properties dictionary to ensure no sensitive material is persisted."""
    forbidden_keys = {
        "password",
        "secret",
        "token",
        "private_key",
        "kubeconfig",
        "credential",
        "api_key",
        "authorization",
        "bearer",
    }
    scrubbed = {}
    for k, v in props.items():
        if any(f_key in k.lower() for f_key in forbidden_keys):
            scrubbed[k] = "[REDACTED]"
        elif isinstance(v, dict):
            scrubbed[k] = _scrub_properties(v)
        else:
            scrubbed[k] = v
    return scrubbed


class PostgresContextGraphRepository:
    """PostgreSQL storage and query engine for engineering context graph and changes."""

    # -----------------------------------------------------------------------
    # ContextNode Operations
    # -----------------------------------------------------------------------

    def upsert_node(self, node: ContextNode) -> ContextNode:
        """
        Insert or update a ContextNode.
        If a node with the same (tenant_id, node_type, external_id) exists, update it.
        """
        clean_props = _scrub_properties(node.properties)
        clean_labels = _scrub_properties(node.labels)

        with SessionLocal() as session:
            stmt = select(ContextNodeModel).where(
                and_(
                    ContextNodeModel.tenant_id == node.tenant_id,
                    ContextNodeModel.node_type == node.node_type.value,
                    ContextNodeModel.external_id == node.external_id,
                )
            )
            existing = session.execute(stmt).scalar_one_or_none()

            now_utc = datetime.now(timezone.utc)

            if existing:
                existing.name = node.name
                existing.namespace = node.namespace
                existing.cluster_id = node.cluster_id
                existing.environment = node.environment
                existing.labels = clean_labels
                existing.properties = clean_props
                existing.observed_at = _ensure_utc(node.observed_at) or now_utc
                existing.updated_at = now_utc
                existing.is_active = node.is_active
                session.commit()
                return self._model_to_node(existing)
            else:
                model = ContextNodeModel(
                    node_id=node.node_id,
                    tenant_id=node.tenant_id,
                    node_type=node.node_type.value,
                    external_id=node.external_id,
                    name=node.name,
                    namespace=node.namespace,
                    cluster_id=node.cluster_id,
                    environment=node.environment,
                    labels=clean_labels,
                    properties=clean_props,
                    observed_at=_ensure_utc(node.observed_at) or now_utc,
                    created_at=_ensure_utc(node.created_at) or now_utc,
                    updated_at=_ensure_utc(node.updated_at) or now_utc,
                    is_active=node.is_active,
                )
                session.add(model)
                session.commit()
                return self._model_to_node(model)

    def get_node(self, tenant_id: str, node_id: str) -> ContextNode | None:
        """Retrieve a single ContextNode by node_id strictly within tenant_id."""
        with SessionLocal() as session:
            stmt = select(ContextNodeModel).where(
                and_(
                    ContextNodeModel.tenant_id == tenant_id,
                    ContextNodeModel.node_id == node_id,
                )
            )
            model = session.execute(stmt).scalar_one_or_none()
            return self._model_to_node(model) if model else None

    def get_node_by_external_id(
        self, tenant_id: str, node_type: NodeType, external_id: str
    ) -> ContextNode | None:
        """Retrieve a single ContextNode by external_id and type strictly within tenant_id."""
        with SessionLocal() as session:
            stmt = select(ContextNodeModel).where(
                and_(
                    ContextNodeModel.tenant_id == tenant_id,
                    ContextNodeModel.node_type == node_type.value,
                    ContextNodeModel.external_id == external_id,
                )
            )
            model = session.execute(stmt).scalar_one_or_none()
            return self._model_to_node(model) if model else None

    def list_nodes(
        self,
        tenant_id: str,
        node_type: NodeType | None = None,
        namespace: str | None = None,
        cluster_id: str | None = None,
        is_active: bool | None = True,
        limit: int = 100,
    ) -> list[ContextNode]:
        """List context nodes matching filters, strictly tenant-scoped."""
        with SessionLocal() as session:
            conditions = [ContextNodeModel.tenant_id == tenant_id]
            if node_type is not None:
                conditions.append(ContextNodeModel.node_type == node_type.value)
            if namespace is not None:
                conditions.append(ContextNodeModel.namespace == namespace)
            if cluster_id is not None:
                conditions.append(ContextNodeModel.cluster_id == cluster_id)
            if is_active is not None:
                conditions.append(ContextNodeModel.is_active == is_active)

            stmt = (
                select(ContextNodeModel)
                .where(and_(*conditions))
                .order_by(desc(ContextNodeModel.observed_at))
                .limit(limit)
            )
            models = session.execute(stmt).scalars().all()
            return [self._model_to_node(m) for m in models]

    def delete_node(self, tenant_id: str, node_id: str) -> bool:
        """Delete a node and cascade its edges strictly within tenant_id."""
        with SessionLocal() as session:
            stmt = select(ContextNodeModel).where(
                and_(
                    ContextNodeModel.tenant_id == tenant_id,
                    ContextNodeModel.node_id == node_id,
                )
            )
            model = session.execute(stmt).scalar_one_or_none()
            if not model:
                return False
            session.delete(model)
            session.commit()
            return True

    # -----------------------------------------------------------------------
    # ContextEdge Operations
    # -----------------------------------------------------------------------

    def add_edge(self, edge: ContextEdge) -> ContextEdge:
        """
        Add or update a directed relationship edge.
        If an edge with same (tenant_id, source, target, edge_type) exists, update it.
        """
        clean_props = _scrub_properties(edge.properties)

        with SessionLocal() as session:
            stmt = select(ContextEdgeModel).where(
                and_(
                    ContextEdgeModel.tenant_id == edge.tenant_id,
                    ContextEdgeModel.source_node_id == edge.source_node_id,
                    ContextEdgeModel.target_node_id == edge.target_node_id,
                    ContextEdgeModel.edge_type == edge.edge_type.value,
                )
            )
            existing = session.execute(stmt).scalar_one_or_none()
            now_utc = datetime.now(timezone.utc)

            if existing:
                existing.confidence = edge.confidence.value
                existing.rationale = edge.rationale
                existing.temporal_offset_seconds = edge.temporal_offset_seconds
                existing.properties = clean_props
                existing.observed_at = _ensure_utc(edge.observed_at) or now_utc
                session.commit()
                return self._model_to_edge(existing)
            else:
                model = ContextEdgeModel(
                    edge_id=edge.edge_id,
                    tenant_id=edge.tenant_id,
                    source_node_id=edge.source_node_id,
                    target_node_id=edge.target_node_id,
                    edge_type=edge.edge_type.value,
                    confidence=edge.confidence.value,
                    rationale=edge.rationale,
                    temporal_offset_seconds=edge.temporal_offset_seconds,
                    properties=clean_props,
                    observed_at=_ensure_utc(edge.observed_at) or now_utc,
                    created_at=_ensure_utc(edge.created_at) or now_utc,
                )
                session.add(model)
                session.commit()
                return self._model_to_edge(model)

    def get_outgoing_edges(
        self, tenant_id: str, source_node_id: str, edge_type: EdgeType | None = None
    ) -> list[ContextEdge]:
        """Get outgoing relationships from source_node_id strictly within tenant_id."""
        with SessionLocal() as session:
            conditions = [
                ContextEdgeModel.tenant_id == tenant_id,
                ContextEdgeModel.source_node_id == source_node_id,
            ]
            if edge_type is not None:
                conditions.append(ContextEdgeModel.edge_type == edge_type.value)

            stmt = select(ContextEdgeModel).where(and_(*conditions))
            models = session.execute(stmt).scalars().all()
            return [self._model_to_edge(m) for m in models]

    def get_incoming_edges(
        self, tenant_id: str, target_node_id: str, edge_type: EdgeType | None = None
    ) -> list[ContextEdge]:
        """Get incoming relationships to target_node_id strictly within tenant_id."""
        with SessionLocal() as session:
            conditions = [
                ContextEdgeModel.tenant_id == tenant_id,
                ContextEdgeModel.target_node_id == target_node_id,
            ]
            if edge_type is not None:
                conditions.append(ContextEdgeModel.edge_type == edge_type.value)

            stmt = select(ContextEdgeModel).where(and_(*conditions))
            models = session.execute(stmt).scalars().all()
            return [self._model_to_edge(m) for m in models]

    def list_edges(
        self,
        tenant_id: str,
        edge_type: EdgeType | None = None,
        limit: int = 200,
    ) -> list[ContextEdge]:
        """List edges strictly within tenant_id."""
        with SessionLocal() as session:
            conditions = [ContextEdgeModel.tenant_id == tenant_id]
            if edge_type is not None:
                conditions.append(ContextEdgeModel.edge_type == edge_type.value)

            stmt = (
                select(ContextEdgeModel)
                .where(and_(*conditions))
                .order_by(desc(ContextEdgeModel.observed_at))
                .limit(limit)
            )
            models = session.execute(stmt).scalars().all()
            return [self._model_to_edge(m) for m in models]

    # -----------------------------------------------------------------------
    # ChangeRecord Operations
    # -----------------------------------------------------------------------

    def record_change(self, change: ChangeRecord) -> ChangeRecord:
        """Persist a deterministic change record."""
        clean_meta = _scrub_properties(change.metadata)

        with SessionLocal() as session:
            model = ChangeRecordModel(
                change_id=change.change_id,
                tenant_id=change.tenant_id,
                change_kind=change.change_kind.value,
                source_type=change.source_type.value,
                source_id=change.source_id,
                target_resource_id=change.target_resource_id,
                cluster_id=change.cluster_id,
                namespace=change.namespace,
                workload_name=change.workload_name,
                environment=change.environment,
                description=change.description,
                previous_value=change.previous_value,
                new_value=change.new_value,
                image_digest=change.image_digest,
                changed_at=_ensure_utc(change.changed_at) or datetime.now(timezone.utc),
                correlation_id=change.correlation_id,
                causation_id=change.causation_id,
                metadata_json=clean_meta,
                created_at=_ensure_utc(change.created_at) or datetime.now(timezone.utc),
            )
            session.add(model)
            session.commit()
            return self._model_to_change(model)

    def get_change(self, tenant_id: str, change_id: str) -> ChangeRecord | None:
        """Get a single change record strictly within tenant_id."""
        with SessionLocal() as session:
            stmt = select(ChangeRecordModel).where(
                and_(
                    ChangeRecordModel.tenant_id == tenant_id,
                    ChangeRecordModel.change_id == change_id,
                )
            )
            model = session.execute(stmt).scalar_one_or_none()
            return self._model_to_change(model) if model else None

    def list_changes(
        self,
        tenant_id: str,
        workload_name: str | None = None,
        since: datetime | None = None,
        change_kind: ChangeKind | None = None,
        environment: str | None = None,
        limit: int = 50,
    ) -> list[ChangeRecord]:
        """List changes matching filters, strictly tenant-scoped."""
        with SessionLocal() as session:
            conditions = [ChangeRecordModel.tenant_id == tenant_id]
            if workload_name is not None:
                conditions.append(ChangeRecordModel.workload_name == workload_name)
            if change_kind is not None:
                conditions.append(ChangeRecordModel.change_kind == change_kind.value)
            if environment is not None:
                conditions.append(ChangeRecordModel.environment == environment)
            if since is not None:
                conditions.append(ChangeRecordModel.changed_at >= _ensure_utc(since))

            stmt = (
                select(ChangeRecordModel)
                .where(and_(*conditions))
                .order_by(desc(ChangeRecordModel.changed_at))
                .limit(limit)
            )
            models = session.execute(stmt).scalars().all()
            return [self._model_to_change(m) for m in models]

    # -----------------------------------------------------------------------
    # Converters
    # -----------------------------------------------------------------------

    @staticmethod
    def _model_to_node(m: ContextNodeModel) -> ContextNode:
        return ContextNode(
            node_id=m.node_id,
            tenant_id=m.tenant_id,
            node_type=NodeType(m.node_type),
            external_id=m.external_id,
            name=m.name,
            namespace=m.namespace,
            cluster_id=m.cluster_id,
            environment=m.environment,
            labels=dict(m.labels or {}),
            properties=dict(m.properties or {}),
            observed_at=m.observed_at,
            created_at=m.created_at,
            updated_at=m.updated_at,
            is_active=m.is_active,
        )

    @staticmethod
    def _model_to_edge(m: ContextEdgeModel) -> ContextEdge:
        return ContextEdge(
            edge_id=m.edge_id,
            tenant_id=m.tenant_id,
            source_node_id=m.source_node_id,
            target_node_id=m.target_node_id,
            edge_type=EdgeType(m.edge_type),
            confidence=ConfidenceLevel(m.confidence),
            rationale=m.rationale,
            temporal_offset_seconds=m.temporal_offset_seconds,
            properties=dict(m.properties or {}),
            observed_at=m.observed_at,
            created_at=m.created_at,
        )

    @staticmethod
    def _model_to_change(m: ChangeRecordModel) -> ChangeRecord:
        return ChangeRecord(
            change_id=m.change_id,
            tenant_id=m.tenant_id,
            change_kind=ChangeKind(m.change_kind),
            source_type=NodeType(m.source_type),
            source_id=m.source_id,
            target_resource_id=m.target_resource_id,
            cluster_id=m.cluster_id,
            namespace=m.namespace,
            workload_name=m.workload_name,
            environment=m.environment,
            description=m.description,
            previous_value=m.previous_value,
            new_value=m.new_value,
            image_digest=m.image_digest,
            changed_at=m.changed_at,
            correlation_id=m.correlation_id,
            causation_id=m.causation_id,
            metadata=dict(m.metadata_json or {}),
            created_at=m.created_at,
        )
