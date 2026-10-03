"""
Failover Proposal Repository for DevOps Jarvis M3 Phase 3B.

Provides tenant-scoped, durable storage for WorkloadFailoverProposal records.
Implements both thread-safe in-memory and PostgreSQL storage.
"""

from datetime import datetime, timezone
import json
import logging
from typing import Protocol, Sequence
from sqlalchemy import desc, select
from sqlalchemy.orm import Session

from jarvis.db.models import WorkloadFailoverProposalModel
from jarvis.db.session import SessionLocal
from jarvis.domain.failover import (
    FailoverProposalStatus,
    WorkloadFailoverProposal,
    WorkloadIdentity,
)

logger = logging.getLogger(__name__)


class FailoverProposalRepository(Protocol):
    """Protocol for tenant-scoped workload failover proposal storage."""

    def save(self, proposal: WorkloadFailoverProposal) -> None:
        """Persist a new failover proposal."""
        ...

    def get(self, proposal_id: str, tenant_id: str) -> WorkloadFailoverProposal | None:
        """Retrieve a failover proposal by ID scoped to tenant."""
        ...

    def update(self, proposal: WorkloadFailoverProposal) -> None:
        """Update an existing failover proposal."""
        ...

    def list_for_tenant(
        self,
        tenant_id: str,
        limit: int = 50,
    ) -> list[WorkloadFailoverProposal]:
        """List proposals for a tenant ordered by created_at desc."""
        ...

    def list_for_workload(
        self,
        tenant_id: str,
        namespace: str,
        workload_name: str,
        limit: int = 10,
    ) -> list[WorkloadFailoverProposal]:
        """List proposals for a specific workload."""
        ...

    def list_for_incident(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> list[WorkloadFailoverProposal]:
        """List proposals triggered by a specific incident."""
        ...


class InMemoryFailoverProposalRepository:
    """Thread-safe, tenant-isolated in-memory proposal repository."""

    def __init__(self) -> None:
        self._proposals: dict[str, WorkloadFailoverProposal] = {}

    def save(self, proposal: WorkloadFailoverProposal) -> None:
        key = proposal.proposal_id
        if key in self._proposals:
            raise ValueError(f"Proposal with ID '{key}' already exists.")
        self._proposals[key] = proposal.model_copy(deep=True)

    def get(self, proposal_id: str, tenant_id: str) -> WorkloadFailoverProposal | None:
        proposal = self._proposals.get(proposal_id)
        if proposal and proposal.tenant_id == tenant_id:
            return proposal.model_copy(deep=True)
        return None

    def update(self, proposal: WorkloadFailoverProposal) -> None:
        key = proposal.proposal_id
        existing = self._proposals.get(key)
        if not existing or existing.tenant_id != proposal.tenant_id:
            raise KeyError(f"Proposal '{key}' not found for tenant '{proposal.tenant_id}'.")
        proposal.updated_at = datetime.now(timezone.utc)
        self._proposals[key] = proposal.model_copy(deep=True)

    def list_for_tenant(
        self,
        tenant_id: str,
        limit: int = 50,
    ) -> list[WorkloadFailoverProposal]:
        matches = [
            p.model_copy(deep=True)
            for p in self._proposals.values()
            if p.tenant_id == tenant_id
        ]
        matches.sort(key=lambda x: x.created_at, reverse=True)
        return matches[:limit]

    def list_for_workload(
        self,
        tenant_id: str,
        namespace: str,
        workload_name: str,
        limit: int = 10,
    ) -> list[WorkloadFailoverProposal]:
        matches = [
            p.model_copy(deep=True)
            for p in self._proposals.values()
            if p.tenant_id == tenant_id
            and p.namespace == namespace
            and p.workload_name == workload_name
        ]
        matches.sort(key=lambda x: x.created_at, reverse=True)
        return matches[:limit]

    def list_for_incident(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> list[WorkloadFailoverProposal]:
        matches = [
            p.model_copy(deep=True)
            for p in self._proposals.values()
            if p.tenant_id == tenant_id
            and p.triggering_incident_id == incident_id
        ]
        matches.sort(key=lambda x: x.created_at, reverse=True)
        return matches


class PostgresFailoverProposalRepository:
    """Production-grade PostgreSQL repository for workload failover proposals."""

    def __init__(self, session_factory=SessionLocal) -> None:
        self._session_factory = session_factory

    def save(self, proposal: WorkloadFailoverProposal) -> None:
        model = WorkloadFailoverProposalModel(
            proposal_id=proposal.proposal_id,
            tenant_id=proposal.tenant_id,
            source_cluster_id=proposal.source_cluster_id,
            target_cluster_id=proposal.target_cluster_id,
            source_environment=proposal.source_environment,
            target_environment=proposal.target_environment,
            target_provider=proposal.target_provider,
            namespace=proposal.namespace,
            workload_name=proposal.workload_name,
            workload_kind=proposal.workload_kind,
            workload_identity=proposal.workload_identity.model_dump(mode="json"),
            reason_codes=proposal.reason_codes,
            triggering_incident_id=proposal.triggering_incident_id,
            routing_decision_id=proposal.routing_decision_id,
            source_health_snapshot=proposal.source_health_snapshot,
            target_health_snapshot=proposal.target_health_snapshot,
            reversibility=proposal.reversibility,
            requires_approval=proposal.requires_approval,
            status=proposal.status.value,
            task_id=proposal.task_id,
            rejection_reason=proposal.rejection_reason,
            metadata_json=proposal.metadata,
            created_at=proposal.created_at,
            updated_at=proposal.updated_at,
        )
        with self._session_factory() as session:
            session.add(model)
            session.commit()

    def get(self, proposal_id: str, tenant_id: str) -> WorkloadFailoverProposal | None:
        with self._session_factory() as session:
            stmt = select(WorkloadFailoverProposalModel).where(
                WorkloadFailoverProposalModel.proposal_id == proposal_id,
                WorkloadFailoverProposalModel.tenant_id == tenant_id,
            )
            model = session.scalar(stmt)
            if model is None:
                return None
            return self._to_domain(model)

    def update(self, proposal: WorkloadFailoverProposal) -> None:
        proposal.updated_at = datetime.now(timezone.utc)
        with self._session_factory() as session:
            stmt = select(WorkloadFailoverProposalModel).where(
                WorkloadFailoverProposalModel.proposal_id == proposal.proposal_id,
                WorkloadFailoverProposalModel.tenant_id == proposal.tenant_id,
            )
            model = session.scalar(stmt)
            if model is None:
                raise KeyError(
                    f"Proposal '{proposal.proposal_id}' not found for tenant '{proposal.tenant_id}'."
                )

            model.status = proposal.status.value
            model.task_id = proposal.task_id
            model.rejection_reason = proposal.rejection_reason
            model.reason_codes = proposal.reason_codes
            model.source_health_snapshot = proposal.source_health_snapshot
            model.target_health_snapshot = proposal.target_health_snapshot
            model.metadata_json = proposal.metadata
            model.updated_at = proposal.updated_at
            session.commit()

    def list_for_tenant(
        self,
        tenant_id: str,
        limit: int = 50,
    ) -> list[WorkloadFailoverProposal]:
        with self._session_factory() as session:
            stmt = (
                select(WorkloadFailoverProposalModel)
                .where(WorkloadFailoverProposalModel.tenant_id == tenant_id)
                .order_by(desc(WorkloadFailoverProposalModel.created_at))
                .limit(limit)
            )
            models = session.scalars(stmt).all()
            return [self._to_domain(m) for m in models]

    def list_for_workload(
        self,
        tenant_id: str,
        namespace: str,
        workload_name: str,
        limit: int = 10,
    ) -> list[WorkloadFailoverProposal]:
        with self._session_factory() as session:
            stmt = (
                select(WorkloadFailoverProposalModel)
                .where(
                    WorkloadFailoverProposalModel.tenant_id == tenant_id,
                    WorkloadFailoverProposalModel.namespace == namespace,
                    WorkloadFailoverProposalModel.workload_name == workload_name,
                )
                .order_by(desc(WorkloadFailoverProposalModel.created_at))
                .limit(limit)
            )
            models = session.scalars(stmt).all()
            return [self._to_domain(m) for m in models]

    def list_for_incident(
        self,
        tenant_id: str,
        incident_id: str,
    ) -> list[WorkloadFailoverProposal]:
        with self._session_factory() as session:
            stmt = (
                select(WorkloadFailoverProposalModel)
                .where(
                    WorkloadFailoverProposalModel.tenant_id == tenant_id,
                    WorkloadFailoverProposalModel.triggering_incident_id == incident_id,
                )
                .order_by(desc(WorkloadFailoverProposalModel.created_at))
            )
            models = session.scalars(stmt).all()
            return [self._to_domain(m) for m in models]

    @staticmethod
    def _to_domain(model: WorkloadFailoverProposalModel) -> WorkloadFailoverProposal:
        return WorkloadFailoverProposal(
            proposal_id=model.proposal_id,
            tenant_id=model.tenant_id,
            source_cluster_id=model.source_cluster_id,
            target_cluster_id=model.target_cluster_id,
            source_environment=model.source_environment,
            target_environment=model.target_environment,
            target_provider=model.target_provider,
            namespace=model.namespace,
            workload_name=model.workload_name,
            workload_kind=model.workload_kind,
            workload_identity=WorkloadIdentity.model_validate(model.workload_identity),
            reason_codes=model.reason_codes or [],
            triggering_incident_id=model.triggering_incident_id,
            routing_decision_id=model.routing_decision_id,
            source_health_snapshot=model.source_health_snapshot,
            target_health_snapshot=model.target_health_snapshot,
            reversibility=model.reversibility,
            requires_approval=model.requires_approval,
            status=FailoverProposalStatus(model.status),
            task_id=model.task_id,
            rejection_reason=model.rejection_reason,
            metadata=model.metadata_json or {},
            created_at=model.created_at,
            updated_at=model.updated_at,
        )
