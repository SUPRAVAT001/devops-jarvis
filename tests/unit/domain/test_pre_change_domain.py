"""
Unit tests for M5 Phase 5 Pre-Change Engineering Intelligence domain models.

Verifies:
- Valid PreChangeAssessment and child models
- Extra fields rejected (ConfigDict(extra="forbid"))
- Advisory disclaimer presence and immutability
- Cryptographic container image digest validation and normalization
- Invalid digest formats rejected via validate_image_digest
- Provenance tiers
- Epistemic evidence classification (OBSERVED, CORRELATED, INFERRED, UNKNOWN)
- Advisory ForecastConcernLevel remains distinct from M1 RiskLevel
- Predicted impact and BlastRadiusClassification reuse
- Historical change patterns and lessons learned
- Unknown and stale telemetry flags
"""

from datetime import datetime, timezone
import pytest
from pydantic import ValidationError

from jarvis.domain.cross_environment import EvidenceClassification
from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.pre_change import (
    M5_5_ADVISORY_DISCLAIMER,
    ArtifactProvenance,
    AssessmentStatus,
    ChangeEvidence,
    ChangeRiskFactor,
    ChangeRiskForecast,
    ForecastConcernLevel,
    HistoricalChangePattern,
    PreChangeAssessment,
    PreChangeSimulationContext,
    PredictedImpact,
    ProvenanceTier,
)
from jarvis.domain.risk import RiskLevel


# ---------------------------------------------------------------------------
# Test Helpers
# ---------------------------------------------------------------------------

VALID_SHA256 = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
VALID_SHA256_UPSTREAM = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"


def make_valid_provenance(**kwargs) -> ArtifactProvenance:
    payload = {
        "image_repository": "checkout-service",
        "image_tag": "v2.0.0",
        "image_digest": VALID_SHA256,
        "provenance_tier": ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
        "upstream_environment": "staging",
        "upstream_digest": VALID_SHA256,
        "promotion_lineage_id": "lineage-001",
        "is_divergent": False,
        "confidence": 0.98,
        "source_references": ["ev-1"],
        "verification_notes": "Cryptographic digest verified against staging build.",
    }
    payload.update(kwargs)
    return ArtifactProvenance(**payload)


def make_valid_forecast(**kwargs) -> ChangeRiskForecast:
    payload = {
        "overall_concern": ForecastConcernLevel.LOW_CONCERN,
        "risk_factors": [
            ChangeRiskFactor(
                category="artifact",
                severity=ForecastConcernLevel.INFORMATIONAL,
                summary="Matching image digest verified.",
                evidence_refs=["ev-1"],
            )
        ],
        "confidence": 0.95,
        "summary": "Low concern forecast backed by verified artifact digest.",
    }
    payload.update(kwargs)
    return ChangeRiskForecast(**payload)


def make_valid_impact(**kwargs) -> PredictedImpact:
    payload = {
        "blast_radius_classification": BlastRadiusClassification.NAMESPACE,
        "affected_workloads": ["checkout-service"],
        "affected_environments": ["production"],
        "affected_namespaces": ["prod"],
        "upstream_dependencies": ["db-postgres"],
        "downstream_dependents": ["gateway-api"],
        "unhealthy_dependencies_count": 0,
        "degraded_dependents_count": 0,
        "confidence": 0.9,
        "uncertainty": [],
        "evidence_refs": ["ev-2"],
        "impact_summary": "Impact confined to prod namespace.",
    }
    payload.update(kwargs)
    return PredictedImpact(**payload)


def make_valid_simulation_context(**kwargs) -> PreChangeSimulationContext:
    payload = {
        "predicted_blast_radius": "NAMESPACE",
        "precondition_warnings": ["Check database connection pool headroom"],
        "required_post_verifications": ["Verify pod readiness and OCI digest match"],
        "provenance_verified": True,
    }
    payload.update(kwargs)
    return PreChangeSimulationContext(**payload)


def make_valid_assessment(**kwargs) -> PreChangeAssessment:
    payload = {
        "tenant_id": "tenant-test-01",
        "workload_name": "checkout-service",
        "target_environment": "production",
        "target_namespace": "prod",
        "target_cluster": "cluster-prod-1",
        "action_type": "kubernetes.deploy_workload",
        "task_id": "task-12345",
        "action_id": "action-67890",
        "intent_reference": "intent-deploy-checkout",
        "artifact_provenance": make_valid_provenance(),
        "risk_forecast": make_valid_forecast(),
        "predicted_impact": make_valid_impact(),
        "historical_patterns": [
            HistoricalChangePattern(
                pattern_type="similar_workload_failure",
                workload="checkout-service",
                environment="production",
                similarity_score=0.88,
                incident_id="inc-404",
                title="Previous OOMKilled crash on v1.9",
                root_cause_summary="Memory limit was set too low for peak traffic",
                previous_outcome="rolled_back",
                recurrence_indicator=False,
                lessons_learned=["Ensure memory request is at least 1Gi"],
            )
        ],
        "evidence_items": [
            ChangeEvidence(
                evidence_type="image_digest_match",
                classification=EvidenceClassification.OBSERVED,
                source_reference="context_graph",
                description="Digest matches staging artifact exactly",
                confidence=1.0,
            )
        ],
        "simulation_context": make_valid_simulation_context(),
        "uncertainty": [],
        "is_unknown": False,
        "is_stale": False,
        "status": AssessmentStatus.COMPLETED,
        "schema_version": "1.0",
        "advisory_disclaimer": M5_5_ADVISORY_DISCLAIMER,
    }
    payload.update(kwargs)
    return PreChangeAssessment(**payload)


# ---------------------------------------------------------------------------
# Domain Model Tests
# ---------------------------------------------------------------------------


def test_valid_pre_change_assessment():
    """Verify that a complete, valid PreChangeAssessment builds successfully."""
    assessment = make_valid_assessment()
    assert assessment.tenant_id == "tenant-test-01"
    assert assessment.workload == "checkout-service"
    assert assessment.workload_name == "checkout-service"
    assert assessment.target_environment == "production"
    assert len(assessment.evidence) == 1
    assert assessment.status == AssessmentStatus.COMPLETED
    assert assessment.advisory_disclaimer == M5_5_ADVISORY_DISCLAIMER


def test_extra_fields_rejected_on_all_models():
    """Verify extra='forbid' constraint on all M5.5 pre-change models."""
    with pytest.raises(ValidationError):
        ChangeEvidence(
            evidence_type="test",
            source_reference="test",
            description="test",
            unexpected_field="forbidden",
        )

    with pytest.raises(ValidationError):
        ArtifactProvenance(
            image_repository="repo",
            image_tag="tag",
            provenance_tier=ProvenanceTier.MUTABLE_TAG_MATCH,
            verification_notes="notes",
            unexpected_field="forbidden",
        )

    with pytest.raises(ValidationError):
        ChangeRiskFactor(
            category="artifact",
            severity=ForecastConcernLevel.LOW_CONCERN,
            summary="summary",
            unexpected_field="forbidden",
        )

    with pytest.raises(ValidationError):
        ChangeRiskForecast(
            overall_concern=ForecastConcernLevel.LOW_CONCERN,
            summary="summary",
            unexpected_field="forbidden",
        )

    with pytest.raises(ValidationError):
        PredictedImpact(
            blast_radius_classification=BlastRadiusClassification.ISOLATED,
            impact_summary="isolated",
            unexpected_field="forbidden",
        )

    with pytest.raises(ValidationError):
        HistoricalChangePattern(
            pattern_type="similar_workload_failure",
            workload="wl",
            environment="prod",
            title="title",
            unexpected_field="forbidden",
        )

    with pytest.raises(ValidationError):
        PreChangeSimulationContext(
            predicted_blast_radius="ISOLATED",
            unexpected_field="forbidden",
        )

    with pytest.raises(ValidationError):
        make_valid_assessment(unexpected_field="forbidden")


def test_advisory_disclaimer_mandatory_and_validated():
    """Verify advisory disclaimer cannot be empty or omit ADVISORY ONLY."""
    with pytest.raises(ValidationError, match="mandatory advisory disclaimer"):
        make_valid_assessment(advisory_disclaimer="")

    with pytest.raises(ValidationError, match="mandatory advisory disclaimer"):
        make_valid_assessment(advisory_disclaimer="This change is fully approved and authorized to execute.")

    assessment = make_valid_assessment()
    assert "ADVISORY ONLY" in assessment.advisory_disclaimer


def test_artifact_provenance_digest_validation():
    """Verify digest validation using authoritative sha256 regex."""
    # Valid lowercase hex digest
    prov = make_valid_provenance(image_digest=VALID_SHA256)
    assert prov.image_digest == VALID_SHA256

    # Valid uppercase hex digest normalized to lowercase
    upper_digest = f"sha256:{'A' * 64}"
    prov_upper = make_valid_provenance(image_digest=upper_digest)
    assert prov_upper.image_digest == f"sha256:{'a' * 64}"

    # Absent digest allowed (e.g. for MUTABLE_TAG_MATCH)
    prov_none = make_valid_provenance(
        image_digest=None,
        provenance_tier=ProvenanceTier.MUTABLE_TAG_MATCH,
        verification_notes="Digest not provided",
    )
    assert prov_none.image_digest is None

    # Invalid digest format rejected
    with pytest.raises(ValidationError):
        make_valid_provenance(image_digest="invalid-sha256-digest")

    # Short hex rejected
    with pytest.raises(ValidationError):
        make_valid_provenance(image_digest="sha256:abcd")

    # Upstream digest also validated
    with pytest.raises(ValidationError):
        make_valid_provenance(upstream_digest="md5:badbadbad")


def test_epistemic_classification_reuse():
    """Verify reuse of existing EvidenceClassification enum."""
    assert EvidenceClassification.OBSERVED.value == "OBSERVED"
    assert EvidenceClassification.CORRELATED.value == "CORRELATED"
    assert EvidenceClassification.INFERRED.value == "INFERRED"
    assert EvidenceClassification.UNKNOWN.value == "UNKNOWN"

    ev = ChangeEvidence(
        evidence_type="telemetry_gap",
        classification=EvidenceClassification.UNKNOWN,
        source_reference="health",
        description="Health metrics unavailable for past 30m",
        is_unknown=True,
    )
    assert ev.classification == EvidenceClassification.UNKNOWN
    assert ev.is_unknown is True


def test_concern_levels_separate_from_risk_level():
    """
    CRITICAL ARCHITECTURAL TEST:
    Verify ForecastConcernLevel is completely distinct from M1 RiskLevel.
    Ensures M5.5 does NOT duplicate or replace RiskEngine.
    """
    assert ForecastConcernLevel.INFORMATIONAL.value == "INFORMATIONAL"
    assert ForecastConcernLevel.LOW_CONCERN.value == "LOW_CONCERN"
    assert ForecastConcernLevel.MODERATE_CONCERN.value == "MODERATE_CONCERN"
    assert ForecastConcernLevel.ELEVATED_CONCERN.value == "ELEVATED_CONCERN"
    assert ForecastConcernLevel.CRITICAL_CONCERN.value == "CRITICAL_CONCERN"

    # Verify no enum intersection with M1 RiskLevel
    risk_level_values = {lvl.value for lvl in RiskLevel}
    concern_level_values = {lvl.value for lvl in ForecastConcernLevel}
    assert risk_level_values.isdisjoint(concern_level_values), (
        "ForecastConcernLevel must not share values with M1 RiskLevel to prevent ambiguity"
    )

    # Verify RiskLevel cannot be passed as ForecastConcernLevel
    with pytest.raises(ValidationError):
        ChangeRiskForecast(
            overall_concern=RiskLevel.HIGH,  # type: ignore
            summary="test",
        )


def test_predicted_impact_blast_radius_reuse():
    """Verify predicted impact reuses BlastRadiusClassification."""
    impact = make_valid_impact(
        blast_radius_classification=BlastRadiusClassification.CLUSTER,
        unhealthy_dependencies_count=2,
        degraded_dependents_count=1,
        uncertainty=["Third-party external egress not mapped"],
    )
    assert impact.blast_radius_classification == BlastRadiusClassification.CLUSTER
    assert impact.unhealthy_dependencies_count == 2
    assert len(impact.uncertainty) == 1


def test_historical_change_pattern_grounding():
    """Verify historical pattern model captures past incident grounding."""
    pat = HistoricalChangePattern(
        pattern_type="rollback_recurrence",
        workload="payment-api",
        environment="production",
        similarity_score=0.92,
        incident_id="inc-2026-99",
        change_id="ch-2026-88",
        title="Payment gateway timeout on replica scale-down",
        root_cause_summary="Connection drain timeout exceeded client keepalive",
        previous_outcome="failed",
        recurrence_indicator=True,
        lessons_learned=["Extend terminationGracePeriodSeconds to 60s"],
    )
    assert pat.similarity_score == 0.92
    assert pat.recurrence_indicator is True
    assert pat.previous_outcome == "failed"


def test_unknown_and_stale_evidence_semantics():
    """Verify unknown and stale evidence fields."""
    ev = ChangeEvidence(
        evidence_type="stale_drift",
        classification=EvidenceClassification.INFERRED,
        source_reference="cross_environment",
        description="Drift evaluation performed with stale snapshot (>15m)",
        confidence=0.5,
        is_stale=True,
        is_unknown=False,
    )
    assert ev.is_stale is True
    assert ev.confidence == 0.5


def test_serialization_roundtrip():
    """Verify deterministic JSON serialization and deserialization."""
    original = make_valid_assessment()
    dumped = original.model_dump(mode="json")
    rehydrated = PreChangeAssessment.model_validate(dumped)

    assert rehydrated.assessment_id == original.assessment_id
    assert rehydrated.tenant_id == original.tenant_id
    assert rehydrated.workload_name == original.workload_name
    assert rehydrated.artifact_provenance.image_digest == original.artifact_provenance.image_digest
    assert rehydrated.risk_forecast.overall_concern == original.risk_forecast.overall_concern
    assert rehydrated.predicted_impact.blast_radius_classification == original.predicted_impact.blast_radius_classification
    assert rehydrated.advisory_disclaimer == original.advisory_disclaimer
