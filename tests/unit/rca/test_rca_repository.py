"""
Unit and persistence tests for PostgresRCARepository (M2 Phase 3).
"""

from datetime import datetime, timezone
from uuid import uuid4
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.domain.rca import (
    DiagnosticHypothesis,
    EvidenceReference,
    FaultCategory,
    RCAAnalysis,
    RemediationProposal,
    RootCauseProposal,
    RootCauseStatus,
)
from jarvis.rca.repository import PostgresRCARepository


def _ensure_test_incident(incident_id: str, tenant_id: str) -> None:
    repo = PostgresIncidentRepository()
    now = datetime.now(timezone.utc)
    inc = Incident(
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=IncidentStatus.OPEN,
        severity=EventSeverity.CRITICAL,
        title="Test Incident for RCA Repo",
        summary="Test summary",
        started_at=now,
        last_observed_at=now,
        service="payment-service",
        workload="payment-service",
        namespace="default",
        dedup_key=f"dedup-{incident_id}-{uuid4().hex[:6]}",
    )
    repo.save(inc)


def test_rca_repository_save_and_retrieve():
    inc_id = f"inc-repo-test-{uuid4().hex[:8]}"
    tenant_id = f"tenant-repo-{uuid4().hex[:8]}"
    _ensure_test_incident(inc_id, tenant_id)

    rca_repo = PostgresRCARepository()
    inc_repo = PostgresIncidentRepository()

    now = datetime.now(timezone.utc)
    analysis_id = f"analysis-{uuid4().hex[:8]}"
    hypo = DiagnosticHypothesis(
        incident_id=inc_id,
        category=FaultCategory.OOM,
        title="OOM Crash",
        explanation="Memory exceeded",
        confidence=0.92,
        supporting_evidence=[
            EvidenceReference(
                event_id="e1",
                event_type="log",
                source="loki",
                timestamp=now,
                summary="exit code 137",
                relevance_score=0.9,
            )
        ],
    )
    analysis = RCAAnalysis(
        analysis_id=analysis_id,
        incident_id=inc_id,
        tenant_id=tenant_id,
        version=1,
        status=RootCauseStatus.CONFIRMED,
        primary_category=FaultCategory.OOM,
        confidence=0.92,
        summary="OOM confirmed",
        hypotheses=[hypo],
        root_cause_proposal=RootCauseProposal(
            incident_id=inc_id,
            selected_hypothesis=hypo,
            status=RootCauseStatus.CONFIRMED,
            confidence=0.92,
            explanation="OOM killed container",
        ),
        created_at=now,
    )

    rca_repo.save(analysis)

    # 1. Retrieve by ID
    retrieved = rca_repo.get_by_id(tenant_id=tenant_id, analysis_id=analysis_id)
    assert retrieved is not None
    assert retrieved.analysis_id == analysis_id
    assert retrieved.primary_category == FaultCategory.OOM
    assert retrieved.confidence == 0.92
    assert len(retrieved.hypotheses) == 1

    # 2. Check parent incident status was updated in DB
    updated_incident = inc_repo.get_by_id(tenant_id=tenant_id, incident_id=inc_id)
    assert updated_incident is not None
    assert updated_incident.root_cause_status == "confirmed"


def test_rca_repository_versioning():
    inc_id = f"inc-repo-test-{uuid4().hex[:8]}"
    tenant_id = f"tenant-repo-{uuid4().hex[:8]}"
    _ensure_test_incident(inc_id, tenant_id)

    rca_repo = PostgresRCARepository()
    now = datetime.now(timezone.utc)

    # Version 1
    v1 = rca_repo.get_next_version(tenant_id, inc_id)
    assert v1 == 1

    a1 = RCAAnalysis(
        analysis_id=f"analysis-v1-{uuid4().hex[:8]}",
        incident_id=inc_id,
        tenant_id=tenant_id,
        version=1,
        status=RootCauseStatus.HYPOTHESIS_FORMULATED,
        primary_category=FaultCategory.UNKNOWN,
        confidence=0.40,
        summary="Initial run",
        created_at=now,
    )
    rca_repo.save(a1)

    # Version 2
    v2 = rca_repo.get_next_version(tenant_id, inc_id)
    assert v2 == 2

    a2 = RCAAnalysis(
        analysis_id=f"analysis-v2-{uuid4().hex[:8]}",
        incident_id=inc_id,
        tenant_id=tenant_id,
        version=2,
        status=RootCauseStatus.CONFIRMED,
        primary_category=FaultCategory.OOM,
        confidence=0.95,
        summary="Second run with new logs",
        created_at=now,
    )
    rca_repo.save(a2)

    # Latest should be v2
    latest = rca_repo.get_latest_for_incident(tenant_id, inc_id)
    assert latest is not None
    assert latest.version == 2
    assert latest.primary_category == FaultCategory.OOM

    # History should have 2 entries
    history = rca_repo.list_for_incident(tenant_id, inc_id)
    assert len(history) == 2
    assert history[0].version == 1
    assert history[1].version == 2


def test_rca_repository_tenant_isolation():
    inc_id = f"inc-repo-test-{uuid4().hex[:8]}"
    tenant_a = f"tenant-alpha-{uuid4().hex[:8]}"
    tenant_b = f"tenant-beta-{uuid4().hex[:8]}"
    _ensure_test_incident(inc_id, tenant_a)

    rca_repo = PostgresRCARepository()
    now = datetime.now(timezone.utc)

    analysis_id = f"analysis-tenant-iso-{uuid4().hex[:8]}"
    a = RCAAnalysis(
        analysis_id=analysis_id,
        incident_id=inc_id,
        tenant_id=tenant_a,
        version=1,
        status=RootCauseStatus.CONFIRMED,
        primary_category=FaultCategory.OOM,
        confidence=0.90,
        summary="Tenant A analysis",
        created_at=now,
    )
    rca_repo.save(a)

    # Tenant B cannot see Tenant A's analysis
    assert rca_repo.get_by_id(tenant_id=tenant_b, analysis_id=analysis_id) is None
    assert rca_repo.get_latest_for_incident(tenant_id=tenant_b, incident_id=inc_id) is None
    assert len(rca_repo.list_for_incident(tenant_id=tenant_b, incident_id=inc_id)) == 0
