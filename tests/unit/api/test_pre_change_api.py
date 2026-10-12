"""
Unit tests for Pre-Change Engineering Intelligence REST API (M5 Phase 5 / Phase 4).

Tests cover:
1. Authenticated assessment list
2. Tenant isolation (Tenant A cannot see Tenant B's assessments)
3. Assessment retrieval by ID
4. Cross-tenant retrieval rejection (returns 404 authorization-safe)
5. Evaluation endpoint (/api/v1/pre-change/evaluate)
6. Malformed digest rejection (returns 422)
7. Invalid action type rejection (returns 422)
8. Bounded list query parameters
9. Advisory disclaimer preservation
10. Uncertainty preservation
11. Evidence serialization with epistemic classifications
12. No secret leakage in response payloads
"""

from datetime import datetime, timezone
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.domain.graph import BlastRadiusClassification, ContextNode, NodeType
from jarvis.domain.pre_change import (
    M5_5_ADVISORY_DISCLAIMER,
    ArtifactProvenance,
    AssessmentStatus,
    ChangeEvidence,
    ChangeRiskFactor,
    ChangeRiskForecast,
    EvidenceClassification,
    ForecastConcernLevel,
    HistoricalChangePattern,
    PreChangeAssessment,
    PreChangeSimulationContext,
    PredictedImpact,
    ProvenanceTier,
)
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str = "tenant-test", user_id: str = "operator-1") -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": ["operator"]},
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


@pytest.fixture
def client():
    return TestClient(app)


@pytest.fixture
def pre_change_repo():
    return PostgresPreChangeRepository()


@pytest.fixture
def graph_repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def tenant():
    return f"tenant-pca-{uuid4().hex[:8]}"


def _create_sample_assessment(
    tenant_id: str,
    workload_name: str = "payment-service",
    digest: str = "sha256:1111111111111111111111111111111111111111111111111111111111111111",
    concern: ForecastConcernLevel = ForecastConcernLevel.LOW_CONCERN,
    authoritative_risk: str | None = "LOW",
) -> PreChangeAssessment:
    now = datetime.now(timezone.utc)
    return PreChangeAssessment(
        assessment_id=f"pca-{uuid4().hex[:12]}",
        tenant_id=tenant_id,
        task_id=f"task-{uuid4().hex[:8]}",
        action_id=f"act-{uuid4().hex[:8]}",
        workload_name=workload_name,
        target_environment="production",
        target_namespace="default",
        target_cluster="cluster-1",
        action_type="kubernetes.deploy_workload",
        artifact_provenance=ArtifactProvenance(
            image_repository=f"repo/{workload_name}",
            image_tag="1.0.0",
            image_digest=digest,
            provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
            verification_notes="Verified matching digest.",
            upstream_environment="staging",
            upstream_digest=digest,
            is_divergent=False,
            confidence=0.99,
            source_references=["ev-prov-1"],
        ),
        risk_forecast=ChangeRiskForecast(
            overall_concern=concern,
            risk_factors=[
                ChangeRiskFactor(
                    category="artifact",
                    severity=concern,
                    summary="Localized blast radius impact.",
                    evidence_refs=["ev-prov-1"],
                )
            ],
            confidence=0.9,
            summary="Low concern pre-change forecast.",
        ),
        predicted_impact=PredictedImpact(
            blast_radius_classification=BlastRadiusClassification.ISOLATED,
            affected_workloads=[workload_name],
            affected_environments=["production"],
            affected_namespaces=["default"],
            upstream_dependencies=["db-service"],
            downstream_dependents=["gateway"],
            unhealthy_dependencies_count=0,
            degraded_dependents_count=0,
            confidence=0.9,
            uncertainty=[],
            evidence_refs=["ev-top-1"],
            impact_summary="Isolated impact.",
        ),
        historical_patterns=[
            HistoricalChangePattern(
                pattern_type="similar_workload_failure",
                workload=workload_name,
                environment="production",
                similarity_score=0.5,
                incident_id="inc-1",
                title="Previous deploy",
                root_cause_summary="Transient error",
                previous_outcome="success",
                recurrence_indicator=False,
                lessons_learned=[],
            )
        ],
        evidence_items=[
            ChangeEvidence(
                evidence_type="image_digest_match",
                classification=EvidenceClassification.OBSERVED,
                source_reference="context_graph",
                description="Digest verified cryptographically.",
                confidence=1.0,
            ),
            ChangeEvidence(
                evidence_type="temporal_correlation",
                classification=EvidenceClassification.CORRELATED,
                source_reference="cross_environment",
                description="Correlation detected; causation not established.",
                confidence=0.7,
            ),
        ],
        simulation_context=PreChangeSimulationContext(
            predicted_blast_radius="ISOLATED",
            precondition_warnings=[],
            required_post_verifications=["verify_pod_health"],
            provenance_verified=True,
        ),
        uncertainty=["Telemetry window near threshold"],
        is_unknown=False,
        is_stale=False,
        authoritative_m1_plan_risk=authoritative_risk,
        status=AssessmentStatus.COMPLETED,
        schema_version="1.0",
        advisory_disclaimer=M5_5_ADVISORY_DISCLAIMER,
        created_at=now,
        completed_at=now,
    )


# ---------------------------------------------------------------------------
# 1. Authenticated Assessment List
# ---------------------------------------------------------------------------

def test_authenticated_assessment_list(client, pre_change_repo, tenant):
    # Unauthenticated request fails with 401/403
    unauth_resp = client.get("/api/v1/pre-change/assessments")
    assert unauth_resp.status_code in (401, 403)

    # Persist two assessments
    a1 = _create_sample_assessment(tenant, workload_name="svc-alpha")
    a2 = _create_sample_assessment(tenant, workload_name="svc-beta")
    pre_change_repo.save_assessment(a1)
    pre_change_repo.save_assessment(a2)

    resp = client.get(
        "/api/v1/pre-change/assessments",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["count"] >= 2
    assert data["tenant_id"] == tenant
    workloads = [item["workload"] for item in data["assessments"]]
    assert "svc-alpha" in workloads
    assert "svc-beta" in workloads


# ---------------------------------------------------------------------------
# 2. Tenant Isolation
# ---------------------------------------------------------------------------

def test_tenant_isolation_list(client, pre_change_repo):
    tenant_a = f"tenant-a-{uuid4().hex[:8]}"
    tenant_b = f"tenant-b-{uuid4().hex[:8]}"

    a_assessment = _create_sample_assessment(tenant_a, workload_name="isolated-a")
    b_assessment = _create_sample_assessment(tenant_b, workload_name="isolated-b")
    pre_change_repo.save_assessment(a_assessment)
    pre_change_repo.save_assessment(b_assessment)

    # Tenant A lists assessments
    resp_a = client.get(
        "/api/v1/pre-change/assessments",
        headers={"Authorization": f"Bearer {make_token(tenant_a)}"},
    )
    assert resp_a.status_code == 200
    items_a = resp_a.json()["assessments"]
    assert all(i["tenant_id"] == tenant_a for i in items_a)
    assert any(i["workload"] == "isolated-a" for i in items_a)
    assert not any(i["workload"] == "isolated-b" for i in items_a)

    # Tenant B lists assessments
    resp_b = client.get(
        "/api/v1/pre-change/assessments",
        headers={"Authorization": f"Bearer {make_token(tenant_b)}"},
    )
    assert resp_b.status_code == 200
    items_b = resp_b.json()["assessments"]
    assert all(i["tenant_id"] == tenant_b for i in items_b)
    assert any(i["workload"] == "isolated-b" for i in items_b)
    assert not any(i["workload"] == "isolated-a" for i in items_b)


# ---------------------------------------------------------------------------
# 3. Assessment Retrieval
# ---------------------------------------------------------------------------

def test_assessment_retrieval(client, pre_change_repo, tenant):
    assessment = _create_sample_assessment(tenant, workload_name="checkout-api")
    pre_change_repo.save_assessment(assessment)

    resp = client.get(
        f"/api/v1/pre-change/assessments/{assessment.assessment_id}",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["assessment_id"] == assessment.assessment_id
    assert data["workload"] == "checkout-api"
    assert data["workload_name"] == "checkout-api"
    assert data["environment"] == "production"
    assert data["digest_status"] == "IMMUTABLE_DIGEST_VERIFIED"
    assert data["forecast_concern"] == "LOW_CONCERN"
    assert data["authoritative_m1_plan_risk"] == "LOW"
    assert data["authoritative_risk_label"] == "Authoritative M1 Plan Risk"
    assert data["blast_radius"] == "ISOLATED"


# ---------------------------------------------------------------------------
# 4. Cross-Tenant Retrieval Rejection (returns 404)
# ---------------------------------------------------------------------------

def test_cross_tenant_retrieval_rejection(client, pre_change_repo):
    tenant_owner = f"owner-{uuid4().hex[:8]}"
    tenant_attacker = f"attacker-{uuid4().hex[:8]}"

    assessment = _create_sample_assessment(tenant_owner, workload_name="secret-corp")
    pre_change_repo.save_assessment(assessment)

    # Tenant Attacker tries to retrieve Tenant Owner's assessment
    resp = client.get(
        f"/api/v1/pre-change/assessments/{assessment.assessment_id}",
        headers={"Authorization": f"Bearer {make_token(tenant_attacker)}"},
    )
    assert resp.status_code == 404
    assert "not found" in resp.json()["detail"].lower()


# ---------------------------------------------------------------------------
# 5. Evaluation Endpoint (/api/v1/pre-change/evaluate)
# ---------------------------------------------------------------------------

def test_evaluation_endpoint(client, tenant):
    payload = {
        "workload": "payment-api",
        "target_environment": "production",
        "target_namespace": "production",
        "image_repository": "docker.io/corp/payment",
        "image_tag": "1.4.0",
        "image_digest": "sha256:2222222222222222222222222222222222222222222222222222222222222222",
        "planned_replicas": 3,
        "evaluate_authoritative_risk": True,
        "persist": True,
    }

    resp = client.post(
        "/api/v1/pre-change/evaluate",
        json=payload,
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["workload"] == "payment-api"
    assert data["environment"] == "production"
    assert "assessment_id" in data
    assert "forecast_concern" in data
    assert data["digest_status"] in [
        "IMMUTABLE_DIGEST_VERIFIED",
        "MUTABLE_TAG_MATCH",
        "UNVERIFIED_ARTIFACT",
        "DIGEST_DIVERGENCE",
        "UNKNOWN",
    ]
    # Production namespace in M1 results in CRITICAL plan risk
    assert data["authoritative_m1_plan_risk"] == "CRITICAL"
    assert data["authoritative_risk_label"] == "Authoritative M1 Plan Risk"
    assert M5_5_ADVISORY_DISCLAIMER in data["advisory_disclaimer"]

    # Verify persistence
    get_resp = client.get(
        f"/api/v1/pre-change/assessments/{data['assessment_id']}",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert get_resp.status_code == 200
    assert get_resp.json()["assessment_id"] == data["assessment_id"]


# ---------------------------------------------------------------------------
# 6. Malformed Digest Rejection (returns 422)
# ---------------------------------------------------------------------------

def test_malformed_digest_rejected(client, tenant):
    # Malformed digest not matching sha256:<64 hex>
    bad_payloads = [
        {"workload": "api", "image_digest": "md5:abcdef"},
        {"workload": "api", "image_digest": "sha256:not-valid-hex-chars"},
        {"workload": "api", "image_digest": "sha256:1234"},
        {"workload": "api", "image_digest": "http://evil.com/image"},
    ]

    for p in bad_payloads:
        resp = client.post(
            "/api/v1/pre-change/evaluate",
            json=p,
            headers={"Authorization": f"Bearer {make_token(tenant)}"},
        )
        assert resp.status_code == 422


# ---------------------------------------------------------------------------
# 7. Invalid Action Type Rejection (returns 422)
# ---------------------------------------------------------------------------

def test_invalid_action_rejected(client, tenant):
    # Arbitrary shell or forbidden action types
    bad_actions = [
        "shell.execute_bash",
        "kubernetes.delete_all_namespaces",
        "subprocess.run",
        "random_action",
    ]

    for act in bad_actions:
        resp = client.post(
            "/api/v1/pre-change/evaluate",
            json={"workload": "api", "action_type": act},
            headers={"Authorization": f"Bearer {make_token(tenant)}"},
        )
        assert resp.status_code == 422


# ---------------------------------------------------------------------------
# 8. Bounded List Query
# ---------------------------------------------------------------------------

def test_bounded_list_query(client, pre_change_repo, tenant):
    for i in range(15):
        pre_change_repo.save_assessment(_create_sample_assessment(tenant, workload_name=f"svc-{i}"))

    resp_small = client.get(
        "/api/v1/pre-change/assessments?limit=5",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp_small.status_code == 200
    assert len(resp_small.json()["assessments"]) == 5

    # Filter by workload
    resp_filter = client.get(
        "/api/v1/pre-change/assessments?workload=svc-3",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp_filter.status_code == 200
    items = resp_filter.json()["assessments"]
    assert len(items) == 1
    assert items[0]["workload"] == "svc-3"


# ---------------------------------------------------------------------------
# 9. Advisory Disclaimer Preservation
# ---------------------------------------------------------------------------

def test_advisory_disclaimer_preserved(client, pre_change_repo, tenant):
    a = _create_sample_assessment(tenant, workload_name="disclaimer-check")
    pre_change_repo.save_assessment(a)

    resp = client.get(
        f"/api/v1/pre-change/assessments/{a.assessment_id}",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert "ADVISORY ONLY" in data["advisory_disclaimer"]
    assert data["advisory_disclaimer"] == M5_5_ADVISORY_DISCLAIMER


# ---------------------------------------------------------------------------
# 10. Uncertainty Preservation
# ---------------------------------------------------------------------------

def test_uncertainty_preserved_in_api(client, pre_change_repo, tenant):
    now = datetime.now(timezone.utc)
    uncertain_assessment = PreChangeAssessment(
        assessment_id=f"pca-{uuid4().hex[:12]}",
        tenant_id=tenant,
        workload_name="uncertain-svc",
        target_environment="staging",
        artifact_provenance=ArtifactProvenance(
            image_repository="repo/unknown",
            image_tag="latest",
            provenance_tier=ProvenanceTier.UNKNOWN,
            verification_notes="Missing container image digest telemetry",
        ),
        risk_forecast=ChangeRiskForecast(
            overall_concern=ForecastConcernLevel.MODERATE_CONCERN,
            confidence=0.4,
            summary="Uncertain forecast",
        ),
        predicted_impact=PredictedImpact(
            blast_radius_classification=BlastRadiusClassification.UNKNOWN,
            affected_workloads=["uncertain-svc"],
            affected_environments=["staging"],
            affected_namespaces=["default"],
            upstream_dependencies=[],
            downstream_dependents=[],
            impact_summary="Uncertain impact.",
        ),
        uncertainty=["Unknown topology", "Absent cryptographic digest", "Stale health metrics"],
        is_unknown=True,
        is_stale=True,
        status=AssessmentStatus.COMPLETED,
        advisory_disclaimer=M5_5_ADVISORY_DISCLAIMER,
        simulation_context=PreChangeSimulationContext(
            predicted_blast_radius="UNKNOWN",
        ),
        created_at=now,
    )
    pre_change_repo.save_assessment(uncertain_assessment)

    resp = client.get(
        f"/api/v1/pre-change/assessments/{uncertain_assessment.assessment_id}",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["is_unknown"] is True
    assert data["is_stale"] is True
    assert "Unknown topology" in data["uncertainty"]
    assert "Absent cryptographic digest" in data["uncertainty"]


# ---------------------------------------------------------------------------
# 11. Evidence Serialization & Epistemic Classification
# ---------------------------------------------------------------------------

def test_evidence_serialization(client, pre_change_repo, tenant):
    a = _create_sample_assessment(tenant, workload_name="evidence-svc")
    pre_change_repo.save_assessment(a)

    resp = client.get(
        f"/api/v1/pre-change/assessments/{a.assessment_id}",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    evidence = resp.json()["evidence"]
    assert len(evidence) >= 2
    classifications = [e["classification"] for e in evidence]
    assert "OBSERVED" in classifications
    assert "CORRELATED" in classifications

    correlated_item = next(e for e in evidence if e["classification"] == "CORRELATED")
    assert "Correlation detected; causation not established" in correlated_item["description"]


# ---------------------------------------------------------------------------
# 12. No Secret Leakage
# ---------------------------------------------------------------------------

def test_no_secret_leakage(client, pre_change_repo, tenant):
    a = _create_sample_assessment(tenant, workload_name="security-check")
    pre_change_repo.save_assessment(a)

    resp = client.get(
        f"/api/v1/pre-change/assessments/{a.assessment_id}",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    text = resp.text.lower()
    for sensitive_keyword in ["password", "secret_key", "bearer ", "private_key", "aws_secret"]:
        assert sensitive_keyword not in text


# ---------------------------------------------------------------------------
# 13. Evaluation with Digest Divergence Escalates Authoritative Risk
# ---------------------------------------------------------------------------

def test_evaluation_endpoint_digest_divergence_escalates_authoritative_risk(client, graph_repo, tenant):
    from datetime import timedelta
    from jarvis.domain.graph import ChangeKind, ChangeRecord, NodeType

    workload = "checkout-payment-api"
    staging_digest = f"sha256:{'a' * 64}"
    target_divergent_digest = f"sha256:{'b' * 64}"
    now = datetime.now(timezone.utc)

    # Seed upstream staging change record with known digest
    stg_change = ChangeRecord(
        tenant_id=tenant,
        change_kind=ChangeKind.WORKLOAD_DEPLOYED,
        source_type=NodeType.TASK,
        source_id="task-stg-verified",
        workload_name=workload,
        environment="staging",
        description="Verified staging promotion build v1.2.0",
        new_value=f"{workload}:1.2.0",
        image_digest=staging_digest,
        changed_at=now - timedelta(minutes=30),
    )
    graph_repo.record_change(stg_change)

    payload = {
        "workload": workload,
        "target_environment": "development",
        "target_namespace": "development",
        "image_repository": f"corp/{workload}",
        "image_tag": "1.2.0",
        "image_digest": target_divergent_digest,
        "planned_replicas": 1,
        "evaluate_authoritative_risk": True,
        "persist": True,
    }

    resp = client.post(
        "/api/v1/pre-change/evaluate",
        json=payload,
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["digest_status"] == "DIGEST_DIVERGENCE"
    assert data["authoritative_m1_plan_risk"] == "HIGH"
    assert data["forecast_concern"] in ["ELEVATED_CONCERN", "CRITICAL_CONCERN"]
    assert M5_5_ADVISORY_DISCLAIMER in data["advisory_disclaimer"]

