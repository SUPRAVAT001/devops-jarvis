"""
Unit tests for RCA domain models (M2 Phase 3).
"""

from datetime import datetime, timezone
import pytest
from pydantic import ValidationError

from jarvis.domain.intent import IntentSchema
from jarvis.domain.rca import (
    DiagnosticHypothesis,
    EvidenceReference,
    FaultCategory,
    RCAAnalysis,
    RemediationProposal,
    RootCauseProposal,
    RootCauseStatus,
)


def test_evidence_reference_valid_and_utc():
    ref = EvidenceReference(
        event_id="evt-1",
        event_type="alert",
        source="alertmanager",
        timestamp=datetime.now(),
        summary="HighMemoryUsage alert firing",
        relevance_score=0.95,
    )
    assert ref.timestamp.tzinfo == timezone.utc
    assert ref.relevance_score == 0.95


def test_evidence_reference_relevance_bounds():
    with pytest.raises(ValidationError):
        EvidenceReference(
            event_id="evt-1",
            event_type="alert",
            source="alertmanager",
            timestamp=datetime.now(timezone.utc),
            summary="test",
            relevance_score=1.5,
        )


def test_diagnostic_hypothesis_valid():
    h = DiagnosticHypothesis(
        incident_id="inc-1",
        category=FaultCategory.OOM,
        title="OOMKilled detected",
        explanation="Container exceeded memory limit of 512Mi.",
        confidence=0.92,
        affected_resources=["deployment/payment-service"],
        reasoning_summary="Exit code 137 observed.",
    )
    assert h.category == FaultCategory.OOM
    assert h.confidence == 0.92
    assert len(h.hypothesis_id) > 0


def test_diagnostic_hypothesis_confidence_bounds():
    with pytest.raises(ValidationError):
        DiagnosticHypothesis(
            incident_id="inc-1",
            category=FaultCategory.OOM,
            title="OOMKilled",
            explanation="Invalid confidence",
            confidence=1.1,
        )


def test_root_cause_proposal_valid():
    h = DiagnosticHypothesis(
        incident_id="inc-1",
        category=FaultCategory.DATABASE_DEADLOCK,
        title="Database deadlock",
        explanation="Row lock contention between batch updates.",
        confidence=0.88,
    )
    rcp = RootCauseProposal(
        incident_id="inc-1",
        selected_hypothesis=h,
        status=RootCauseStatus.HYPOTHESIS_FORMULATED,
        confidence=0.88,
        explanation="Deadlock observed in postgres logs.",
    )
    assert rcp.status == RootCauseStatus.HYPOTHESIS_FORMULATED
    assert rcp.selected_hypothesis.category == FaultCategory.DATABASE_DEADLOCK


def test_remediation_proposal_with_intent():
    intent = IntentSchema(
        request_id="req-1",
        tenant_id="tenant-1",
        user_id="jarvis-rca",
        action="deploy",
        service="payment-service",
        environment="production",
        version="v1.2.3",
        replicas=3,
    )
    rem = RemediationProposal(
        incident_id="inc-1",
        hypothesis_id="hypo-1",
        action_type="rollback",
        target_service="payment-service",
        target_environment="production",
        description="Rollback payment-service to v1.2.3",
        rationale="Reverts faulty configuration commit.",
        reversibility="reversible",
        affected_scope=["deployment/payment-service"],
        requires_human_review=True,
        proposed_intent=intent,
    )
    assert rem.requires_human_review is True
    assert rem.proposed_intent is not None
    assert rem.proposed_intent.service == "payment-service"


def test_rca_analysis_versioning():
    analysis = RCAAnalysis(
        incident_id="inc-1",
        tenant_id="tenant-1",
        version=2,
        status=RootCauseStatus.CONFIRMED,
        primary_category=FaultCategory.OOM,
        confidence=0.95,
        summary="Confirmed OOM failure.",
        created_at=datetime.now(timezone.utc),
    )
    assert analysis.version == 2
    assert analysis.status == RootCauseStatus.CONFIRMED
