"""
Unit tests for PostgresPreChangeRepository (M5 Phase 5).

Verifies:
- Save and retrieve PreChangeAssessment
- Strict tenant isolation (cross-tenant access is impossible)
- List assessments by workload
- List assessments by task_id and action_id
- Secret scrubbing of sensitive properties in payload
- Non-existent assessment retrieval returns None
- Delete assessment within tenant scope
"""

from datetime import datetime, timezone
import pytest
from uuid import uuid4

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
from jarvis.pre_change.repository import PostgresPreChangeRepository


@pytest.fixture
def repo():
    return PostgresPreChangeRepository()


@pytest.fixture
def tenant_a():
    return f"tenant-pca-a-{uuid4().hex[:8]}"


@pytest.fixture
def tenant_b():
    return f"tenant-pca-b-{uuid4().hex[:8]}"


def build_sample_assessment(tenant_id: str, workload_name: str = "payment-service", **kwargs) -> PreChangeAssessment:
    sha = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
    payload = {
        "tenant_id": tenant_id,
        "workload_name": workload_name,
        "target_environment": "production",
        "target_namespace": "production",
        "target_cluster": "cluster-prod",
        "action_type": "kubernetes.deploy_workload",
        "task_id": f"task-{uuid4().hex[:6]}",
        "action_id": f"action-{uuid4().hex[:6]}",
        "intent_reference": "intent-rollout",
        "artifact_provenance": ArtifactProvenance(
            image_repository=workload_name,
            image_tag="1.2.0",
            image_digest=sha,
            provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
            upstream_environment="staging",
            upstream_digest=sha,
            promotion_lineage_id="lin-100",
            is_divergent=False,
            confidence=0.99,
            source_references=["ev-prov-1"],
            verification_notes="Verified matching digest from staging.",
        ),
        "risk_forecast": ChangeRiskForecast(
            overall_concern=ForecastConcernLevel.LOW_CONCERN,
            risk_factors=[
                ChangeRiskFactor(
                    category="artifact",
                    severity=ForecastConcernLevel.INFORMATIONAL,
                    summary="Cryptographic digest verified.",
                    evidence_refs=["ev-prov-1"],
                )
            ],
            confidence=0.95,
            summary="Low concern pre-change forecast.",
        ),
        "predicted_impact": PredictedImpact(
            blast_radius_classification=BlastRadiusClassification.NAMESPACE,
            affected_workloads=[workload_name],
            affected_environments=["production"],
            affected_namespaces=["production"],
            upstream_dependencies=["db-cluster"],
            downstream_dependents=["web-gateway"],
            unhealthy_dependencies_count=0,
            degraded_dependents_count=0,
            confidence=0.92,
            uncertainty=[],
            evidence_refs=["ev-top-1"],
            impact_summary="Namespace-confined blast radius.",
        ),
        "historical_patterns": [
            HistoricalChangePattern(
                pattern_type="similar_workload_failure",
                workload=workload_name,
                environment="production",
                similarity_score=0.75,
                incident_id="inc-prev-01",
                title="Previous transient timeout",
                root_cause_summary="Cold start delay",
                previous_outcome="resolved",
                recurrence_indicator=False,
                lessons_learned=["Configured startup probe initialDelaySeconds"],
            )
        ],
        "evidence_items": [
            ChangeEvidence(
                evidence_type="image_digest_match",
                classification=EvidenceClassification.OBSERVED,
                source_reference="context_graph",
                description="Digest matches staging artifact",
                confidence=1.0,
                properties={"build_token": "SUPER_SECRET_TOKEN", "normal_field": "public_data"},
            )
        ],
        "simulation_context": PreChangeSimulationContext(
            predicted_blast_radius="NAMESPACE",
            precondition_warnings=[],
            required_post_verifications=["Verify pod readiness"],
            provenance_verified=True,
        ),
        "uncertainty": [],
        "is_unknown": False,
        "is_stale": False,
        "status": AssessmentStatus.COMPLETED,
        "schema_version": "1.0",
        "advisory_disclaimer": M5_5_ADVISORY_DISCLAIMER,
        "created_at": datetime.now(timezone.utc),
        "completed_at": datetime.now(timezone.utc),
    }
    payload.update(kwargs)
    return PreChangeAssessment(**payload)


def test_save_and_get_assessment(repo, tenant_a):
    """Verify persisting and retrieving an assessment by ID."""
    assessment = build_sample_assessment(tenant_id=tenant_a)
    saved = repo.save_assessment(assessment)
    assert saved.assessment_id == assessment.assessment_id
    assert saved.tenant_id == tenant_a
    assert saved.workload_name == "payment-service"

    fetched = repo.get_assessment(tenant_id=tenant_a, assessment_id=assessment.assessment_id)
    assert fetched is not None
    assert fetched.assessment_id == assessment.assessment_id
    assert fetched.tenant_id == tenant_a
    assert fetched.workload_name == "payment-service"
    assert fetched.risk_forecast.overall_concern == ForecastConcernLevel.LOW_CONCERN
    assert fetched.artifact_provenance.provenance_tier == ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED


def test_tenant_isolation(repo, tenant_a, tenant_b):
    """
    CRITICAL SECURITY TEST:
    Verify Tenant B cannot read or list assessments owned by Tenant A.
    """
    assessment_a = build_sample_assessment(tenant_id=tenant_a)
    repo.save_assessment(assessment_a)

    # Tenant B attempts to fetch Tenant A's assessment
    cross_tenant_fetch = repo.get_assessment(tenant_id=tenant_b, assessment_id=assessment_a.assessment_id)
    assert cross_tenant_fetch is None

    # Tenant B lists by workload
    tenant_b_list = repo.list_assessments_by_workload(tenant_id=tenant_b, workload_name=assessment_a.workload_name)
    assert len(tenant_b_list) == 0

    # Tenant A can fetch their own assessment
    tenant_a_fetch = repo.get_assessment(tenant_id=tenant_a, assessment_id=assessment_a.assessment_id)
    assert tenant_a_fetch is not None


def test_list_assessments_by_workload(repo, tenant_a):
    """Verify listing assessments filtered by workload."""
    wl1 = f"wl-alpha-{uuid4().hex[:6]}"
    wl2 = f"wl-beta-{uuid4().hex[:6]}"

    a1 = build_sample_assessment(tenant_id=tenant_a, workload_name=wl1)
    a2 = build_sample_assessment(tenant_id=tenant_a, workload_name=wl1)
    a3 = build_sample_assessment(tenant_id=tenant_a, workload_name=wl2)

    repo.save_assessment(a1)
    repo.save_assessment(a2)
    repo.save_assessment(a3)

    wl1_items = repo.list_assessments_by_workload(tenant_id=tenant_a, workload_name=wl1)
    assert len(wl1_items) == 2
    for item in wl1_items:
        assert item.workload_name == wl1

    wl2_items = repo.list_assessments_by_workload(tenant_id=tenant_a, workload_name=wl2)
    assert len(wl2_items) == 1
    assert wl2_items[0].workload_name == wl2


def test_list_by_task_and_action(repo, tenant_a):
    """Verify listing assessments filtered by task_id and action_id."""
    task_id = f"task-specific-{uuid4().hex[:6]}"
    action_id = f"action-specific-{uuid4().hex[:6]}"

    assessment = build_sample_assessment(tenant_id=tenant_a, task_id=task_id, action_id=action_id)
    repo.save_assessment(assessment)

    by_task = repo.list_assessments_by_task(tenant_id=tenant_a, task_id=task_id)
    assert len(by_task) == 1
    assert by_task[0].task_id == task_id

    by_action = repo.list_assessments_by_action(tenant_id=tenant_a, action_id=action_id)
    assert len(by_action) == 1
    assert by_action[0].action_id == action_id

    # Non-matching task
    empty_task = repo.list_assessments_by_task(tenant_id=tenant_a, task_id="non-existent-task")
    assert len(empty_task) == 0


def test_secret_scrubbing_on_save(repo, tenant_a):
    """Verify that credentials and tokens are scrubbed before persistence."""
    assessment = build_sample_assessment(tenant_id=tenant_a)
    saved = repo.save_assessment(assessment)

    # Inspect the saved evidence properties
    assert len(saved.evidence_items) == 1
    props = saved.evidence_items[0].properties
    assert props["build_token"] == "[REDACTED]"
    assert props["normal_field"] == "public_data"


def test_delete_assessment(repo, tenant_a, tenant_b):
    """Verify deleting an assessment is tenant-scoped."""
    assessment = build_sample_assessment(tenant_id=tenant_a)
    repo.save_assessment(assessment)

    # Tenant B cannot delete Tenant A's assessment
    deleted_cross = repo.delete_assessment(tenant_id=tenant_b, assessment_id=assessment.assessment_id)
    assert deleted_cross is False

    # Assessment still exists for Tenant A
    assert repo.get_assessment(tenant_id=tenant_a, assessment_id=assessment.assessment_id) is not None

    # Tenant A deletes their assessment
    deleted = repo.delete_assessment(tenant_id=tenant_a, assessment_id=assessment.assessment_id)
    assert deleted is True

    # Assessment is gone
    assert repo.get_assessment(tenant_id=tenant_a, assessment_id=assessment.assessment_id) is None
