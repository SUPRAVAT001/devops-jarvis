"""
PostgreSQL Persistence Repository for M2 AI Root-Cause Analysis (RCA).

Provides atomic, tenant-scoped storage, versioning, and querying of RCA analyses,
hypotheses, and remediation proposals.
"""

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import desc, func, select, update

from jarvis.db.models import IncidentModel, RCAAnalysisModel
from jarvis.db.session import SessionLocal
from jarvis.domain.rca import (
    DiagnosticHypothesis,
    EvidenceReference,
    FaultCategory,
    RCAAnalysis,
    RemediationProposal,
    RootCauseProposal,
    RootCauseStatus,
)


def _json_safe(obj: Any) -> Any:
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, dict):
        return {k: _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_json_safe(v) for v in obj]
    return obj


class PostgresRCARepository:
    """PostgreSQL storage and query engine for RCA analyses."""

    def _to_domain(self, model: RCAAnalysisModel) -> RCAAnalysis:
        created_at = model.created_at
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=timezone.utc)

        # Deserialize hypotheses
        hypotheses: list[DiagnosticHypothesis] = []
        for h_dict in (model.hypotheses_json or []):
            hypotheses.append(DiagnosticHypothesis.model_validate(h_dict))

        # Deserialize root cause proposal
        rc_proposal: RootCauseProposal | None = None
        if model.root_cause_proposal_json:
            rc_proposal = RootCauseProposal.model_validate(model.root_cause_proposal_json)

        # Deserialize remediation proposal
        rem_proposal: RemediationProposal | None = None
        if model.remediation_proposal_json:
            rem_proposal = RemediationProposal.model_validate(model.remediation_proposal_json)

        return RCAAnalysis(
            analysis_id=model.analysis_id,
            incident_id=model.incident_id,
            tenant_id=model.tenant_id,
            version=model.version,
            status=RootCauseStatus(model.status),
            primary_category=FaultCategory(model.primary_category),
            confidence=model.confidence,
            summary=model.summary,
            hypotheses=hypotheses,
            root_cause_proposal=rc_proposal,
            remediation_proposal=rem_proposal,
            deterministic_signals=model.deterministic_signals or [],
            evidence_snapshot=model.evidence_snapshot or [],
            provider_metadata=model.provider_metadata or {},
            created_at=created_at,
        )

    def save(self, analysis: RCAAnalysis) -> None:
        """
        Persist a versioned RCA analysis and update the parent incident's root_cause_status.
        """
        model = RCAAnalysisModel(
            analysis_id=analysis.analysis_id,
            incident_id=analysis.incident_id,
            tenant_id=analysis.tenant_id,
            version=analysis.version,
            status=analysis.status.value if hasattr(analysis.status, "value") else str(analysis.status),
            primary_category=analysis.primary_category.value if hasattr(analysis.primary_category, "value") else str(analysis.primary_category),
            confidence=analysis.confidence,
            summary=analysis.summary,
            hypotheses_json=[h.model_dump(mode="json") for h in analysis.hypotheses],
            root_cause_proposal_json=analysis.root_cause_proposal.model_dump(mode="json") if analysis.root_cause_proposal else None,
            remediation_proposal_json=analysis.remediation_proposal.model_dump(mode="json") if analysis.remediation_proposal else None,
            deterministic_signals=_json_safe(analysis.deterministic_signals),
            evidence_snapshot=_json_safe(analysis.evidence_snapshot),
            provider_metadata=_json_safe(analysis.provider_metadata),
            created_at=analysis.created_at,
        )

        with SessionLocal() as session:
            session.add(model)
            # Update root_cause_status on parent incident
            session.execute(
                update(IncidentModel)
                .where(
                    IncidentModel.incident_id == analysis.incident_id,
                    IncidentModel.tenant_id == analysis.tenant_id,
                )
                .values(
                    root_cause_status=analysis.status.value if hasattr(analysis.status, "value") else str(analysis.status),
                    updated_at=datetime.now(timezone.utc),
                )
            )
            session.commit()

    def update_remediation_proposal(
        self,
        tenant_id: str,
        analysis_id: str,
        remediation_proposal: RemediationProposal,
    ) -> None:
        """Atomically update the remediation proposal on an RCA analysis record."""
        with SessionLocal() as session:
            session.execute(
                update(RCAAnalysisModel)
                .where(
                    RCAAnalysisModel.analysis_id == analysis_id,
                    RCAAnalysisModel.tenant_id == tenant_id,
                )
                .values(
                    remediation_proposal_json=remediation_proposal.model_dump(mode="json"),
                )
            )
            session.commit()

    def get_by_id(self, tenant_id: str, analysis_id: str) -> RCAAnalysis | None:
        """Fetch a specific RCA analysis by ID enforcing tenant isolation."""
        with SessionLocal() as session:
            stmt = select(RCAAnalysisModel).where(
                RCAAnalysisModel.analysis_id == analysis_id,
                RCAAnalysisModel.tenant_id == tenant_id,
            )
            model = session.execute(stmt).scalars().first()
            if not model:
                return None
            return self._to_domain(model)

    def get_latest_for_incident(self, tenant_id: str, incident_id: str) -> RCAAnalysis | None:
        """Fetch the most recent RCA analysis version for an incident."""
        with SessionLocal() as session:
            stmt = (
                select(RCAAnalysisModel)
                .where(
                    RCAAnalysisModel.incident_id == incident_id,
                    RCAAnalysisModel.tenant_id == tenant_id,
                )
                .order_by(desc(RCAAnalysisModel.version))
                .limit(1)
            )
            model = session.execute(stmt).scalars().first()
            if not model:
                return None
            return self._to_domain(model)

    def list_for_incident(self, tenant_id: str, incident_id: str) -> list[RCAAnalysis]:
        """Fetch full versioned history of RCA analyses for an incident."""
        with SessionLocal() as session:
            stmt = (
                select(RCAAnalysisModel)
                .where(
                    RCAAnalysisModel.incident_id == incident_id,
                    RCAAnalysisModel.tenant_id == tenant_id,
                )
                .order_by(RCAAnalysisModel.version.asc())
            )
            models = session.execute(stmt).scalars().all()
            return [self._to_domain(m) for m in models]

    def get_next_version(self, tenant_id: str, incident_id: str) -> int:
        """Determine next version number for an incident's RCA runs."""
        with SessionLocal() as session:
            stmt = select(func.max(RCAAnalysisModel.version)).where(
                RCAAnalysisModel.incident_id == incident_id,
                RCAAnalysisModel.tenant_id == tenant_id,
            )
            max_ver = session.execute(stmt).scalar()
            return (max_ver or 0) + 1
