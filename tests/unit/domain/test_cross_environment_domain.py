"""
Unit tests for M5 Phase 4 Cross-Environment domain models.
"""

from datetime import datetime, timezone
import pytest
from pydantic import ValidationError

from jarvis.domain.cross_environment import (
    ChangeLineage,
    CrossEnvironmentContext,
    CrossEnvironmentCorrelation,
    CrossEnvironmentImpactForecast,
    DriftClassification,
    EnvironmentDrift,
    EnvironmentType,
    EvidenceClassification,
    LineageEvidence,
    LineageRelationType,
)
from jarvis.domain.graph import BlastRadiusClassification, ChangeKind


def test_lineage_evidence_validation():
    now = datetime.now(timezone.utc)
    ev = LineageEvidence(
        evidence_type="matching_image_tag",
        classification=EvidenceClassification.OBSERVED,
        description="Identical image tag 'v1.9.0' observed in staging and prod",
        observed_at=now,
        source_change_id="ch-1",
        target_change_id="ch-2",
    )
    assert ev.classification == EvidenceClassification.OBSERVED
    assert ev.evidence_type == "matching_image_tag"

    # extra='forbid' test
    with pytest.raises(ValidationError):
        LineageEvidence(
            evidence_type="test",
            description="desc",
            unknown_field="fail",
        )


def test_change_lineage_model():
    now = datetime.now(timezone.utc)
    lineage = ChangeLineage(
        tenant_id="tenant-001",
        workload_name="payments",
        source_environment="staging",
        target_environment="production",
        source_version="v1.9.0",
        target_version="v1.9.0",
        relationship_type=LineageRelationType.PROMOTION,
        temporal_delta_seconds=1200.0,
        confidence=0.95,
        is_promotion=True,
        lineage_notes="Verified artifact promotion",
    )
    assert lineage.is_promotion is True
    assert lineage.confidence == 0.95
    assert lineage.relationship_type == LineageRelationType.PROMOTION


def test_cross_environment_correlation_non_causal_contract():
    corr = CrossEnvironmentCorrelation(
        tenant_id="tenant-001",
        source_environment="staging",
        target_environment="production",
        source_change_id="ch-001",
        source_change_kind=ChangeKind.WORKLOAD_DEPLOYED,
        target_observation_id="inc-001",
        target_observation_type="incident",
        workload_name="payments",
        source_version="v1.9.0",
        time_delta_seconds=900.0,
        description="Staging change occurred 900s before production incident. Temporal correlation only — causality not asserted.",
        evidence_strength=0.85,
    )
    assert corr.evidence_strength == 0.85
    assert "causality not asserted" in corr.description


def test_environment_drift_model():
    drift = EnvironmentDrift(
        tenant_id="tenant-001",
        workload_name="payments",
        source_environment="staging",
        target_environment="production",
        image_drift=True,
        source_image="payments:v1.9.0",
        target_image="payments:v1.8.0",
        replica_drift=True,
        source_replicas=2,
        target_replicas=5,
        classification=DriftClassification.EXPECTED,
        drift_details=["Image differs", "Replicas differ"],
    )
    assert drift.image_drift is True
    assert drift.replica_drift is True
    assert drift.classification == DriftClassification.EXPECTED


def test_impact_forecast_advisory_disclaimer():
    forecast = CrossEnvironmentImpactForecast(
        tenant_id="tenant-001",
        source_workload="payments",
        source_environment="staging",
        target_environment="production",
        blast_radius_classification=BlastRadiusClassification.NAMESPACE,
        confidence=0.8,
        reasoning=["Target workload present in production"],
    )
    assert "ADVISORY ONLY" in forecast.advisory_disclaimer
    assert forecast.blast_radius_classification == BlastRadiusClassification.NAMESPACE


def test_composite_cross_environment_context():
    ctx = CrossEnvironmentContext(
        tenant_id="tenant-001",
        target_workload="payments",
        summary_notes=["1 confirmed promotion", "drift detected"],
    )
    assert ctx.tenant_id == "tenant-001"
    assert len(ctx.summary_notes) == 2
    assert ctx.is_unknown is False


def test_change_lineage_with_immutable_digests():
    dig_src = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
    dig_tgt = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
    lineage = ChangeLineage(
        tenant_id="tenant-001",
        workload_name="payments",
        source_environment="development",
        target_environment="staging",
        source_version="1.3.0",
        target_version="1.3.0",
        source_digest=dig_src,
        target_digest=dig_tgt,
        relationship_type=LineageRelationType.PROMOTION,
        confidence=0.90,
        is_promotion=True,
    )
    assert lineage.source_digest == dig_src
    assert lineage.target_digest == dig_tgt
    assert lineage.is_promotion is True


def test_change_lineage_malformed_digest_rejected():
    with pytest.raises(ValidationError):
        ChangeLineage(
            tenant_id="tenant-001",
            workload_name="payments",
            source_environment="development",
            target_environment="staging",
            source_digest="invalid-digest",
        )

    with pytest.raises(ValidationError):
        ChangeLineage(
            tenant_id="tenant-001",
            workload_name="payments",
            source_environment="development",
            target_environment="staging",
            target_digest="sha256:bad",
        )


def test_lineage_evidence_matching_digest():
    now = datetime.now(timezone.utc)
    ev = LineageEvidence(
        evidence_type="matching_image_digest",
        classification=EvidenceClassification.OBSERVED,
        description="Identical cryptographic image digest verified across environments",
        observed_at=now,
        properties={"image_digest": "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"},
    )
    assert ev.evidence_type == "matching_image_digest"
    assert ev.classification == EvidenceClassification.OBSERVED


def test_lineage_evidence_digest_divergence():
    now = datetime.now(timezone.utc)
    ev = LineageEvidence(
        evidence_type="digest_divergence",
        classification=EvidenceClassification.OBSERVED,
        description="Cryptographic image digest mismatch despite identical version tags",
        observed_at=now,
        properties={
            "source_digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "target_digest": "sha256:2222222222222222222222222222222222222222222222222222222222222222",
        },
    )
    assert ev.evidence_type == "digest_divergence"
    assert ev.classification == EvidenceClassification.OBSERVED
