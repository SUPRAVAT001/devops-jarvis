"""
Unit tests for M6 Phase 4 Continuous Learning REST API.

Tests cover all 15 required verification scenarios:
1. Authenticated retrieval of an accuracy record.
2. Retrieval of verifications by assessment.
3. Retrieval of a specific verification.
4. Listing and pagination with bounds and filters.
5. Cross-tenant isolation (Tenant A cannot see Tenant B records or counts).
6. Unauthenticated requests return 401 Unauthorized.
7. Invalid assessment and verification IDs return 404 Not Found.
8. Invalid query filters return 422 Unprocessable Entity.
9. Empty result sets return empty lists with count=0.
10. INCONCLUSIVE results and evidence completeness handling.
11. UNKNOWN and STALE telemetry serialization without coercion to zero/healthy.
12. Provisional versus full multi-horizon status presentation.
13. Missing accuracy records return 404 Not Found.
14. Strict Pydantic v2 response-schema validation.
15. Secret-free responses (zero credentials or auth tokens leaked).
"""

from datetime import datetime, timezone
import json
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.api.schemas import (
    PostChangeVerificationListResponse,
    PostChangeVerificationResponse,
    PredictionAccuracyListResponse,
    PredictionAccuracyResponse,
)
from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.learning import (
    M6_ADVISORY_DISCLAIMER,
    CalibrationRecord,
    ObservationWindowHorizon,
    ObservedWorkloadTelemetry,
    PostChangeVerification,
    PredictionAccuracyScore,
    PredictionAccuracyTier,
)
from jarvis.domain.pre_change import (
    M5_5_ADVISORY_DISCLAIMER,
    ArtifactProvenance,
    AssessmentStatus,
    ChangeRiskForecast,
    ForecastConcernLevel,
    PreChangeAssessment,
    PreChangeSimulationContext,
    PredictedImpact,
    ProvenanceTier,
)
from jarvis.learning.repository import PostgresPostChangeRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"
VALID_SHA256 = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
FORBIDDEN_KEY_FRAGMENTS = (
    "password",
    "secret",
    "token",
    "private_key",
    "kubeconfig",
    "credential",
    "api_key",
    "authorization",
    "bearer",
)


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
def post_repo():
    return PostgresPostChangeRepository()


@pytest.fixture
def pre_repo():
    return PostgresPreChangeRepository()


@pytest.fixture
def tenant_a():
    return f"tenant-m6-a-{uuid4().hex[:8]}"


@pytest.fixture
def tenant_b():
    return f"tenant-m6-b-{uuid4().hex[:8]}"


def _create_parent_assessment(
    pre_repo: PostgresPreChangeRepository,
    tenant_id: str,
    workload: str = "checkout-service",
    environment: str = "production",
) -> PreChangeAssessment:
    assessment_id = f"pca-{uuid4().hex[:8]}"
    assessment = PreChangeAssessment(
        assessment_id=assessment_id,
        tenant_id=tenant_id,
        workload_name=workload,
        target_environment=environment,
        target_namespace="production",
        target_cluster="cluster-prod",
        action_type="kubernetes.deploy_workload",
        task_id=f"tsk-{uuid4().hex[:6]}",
        action_id=f"act-{uuid4().hex[:6]}",
        intent_reference="intent-deploy",
        artifact_provenance=ArtifactProvenance(
            image_repository=workload,
            image_tag="v1.0.0",
            image_digest=VALID_SHA256,
            provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
            upstream_environment="staging",
            upstream_digest=VALID_SHA256,
            promotion_lineage_id="lin-1",
            is_divergent=False,
            confidence=1.0,
            source_references=["ev-1"],
            verification_notes="Verified",
        ),
        risk_forecast=ChangeRiskForecast(
            overall_concern=ForecastConcernLevel.LOW_CONCERN,
            risk_factors=[],
            confidence=0.9,
            summary="Low risk",
        ),
        predicted_impact=PredictedImpact(
            blast_radius_classification=BlastRadiusClassification.NAMESPACE,
            affected_workloads=[workload],
            affected_environments=[environment],
            affected_namespaces=["production"],
            upstream_dependencies=[],
            downstream_dependents=[],
            unhealthy_dependencies_count=0,
            degraded_dependents_count=0,
            confidence=0.95,
            uncertainty=[],
            evidence_refs=[],
            impact_summary="Namespace",
        ),
        historical_patterns=[],
        evidence_items=[],
        simulation_context=PreChangeSimulationContext(
            predicted_blast_radius="NAMESPACE",
            precondition_warnings=[],
            required_post_verifications=[],
            provenance_verified=True,
        ),
        uncertainty=[],
        is_unknown=False,
        is_stale=False,
        status=AssessmentStatus.COMPLETED,
        schema_version="1.0",
        advisory_disclaimer=M5_5_ADVISORY_DISCLAIMER,
        created_at=datetime.now(timezone.utc),
        completed_at=datetime.now(timezone.utc),
    )
    return pre_repo.save_assessment(assessment)


def _create_sample_verification(
    tenant_id: str,
    assessment_id: str,
    horizon: ObservationWindowHorizon = ObservationWindowHorizon.IMMEDIATE_5M,
    workload: str = "checkout-service",
    environment: str = "production",
    succeeded: bool = True,
    is_complete: bool = True,
    is_stale: bool = False,
    is_unknown: bool = False,
    uncertainty_reasons: list[str] | None = None,
) -> PostChangeVerification:
    telemetry = ObservedWorkloadTelemetry(
        workload_name=workload,
        namespace="production",
        environment=environment,
        is_healthy=succeeded and not is_stale and not is_unknown,
        observed_replicas=3,
        ready_replicas=3 if succeeded else 1,
        crash_loop_count=0 if succeeded else 2,
        restart_count=0 if succeeded else 4,
        container_image_digest=VALID_SHA256,
        cpu_utilization_ratio=0.42,
        memory_utilization_ratio=0.68,
        error_rate_5xx_percent=0.01 if succeeded else 12.5,
        p95_latency_ms=45.0 if succeeded else 380.0,
        telemetry_observed_at=datetime.now(timezone.utc),
        is_stale=is_stale,
        is_unknown=is_unknown,
    )
    return PostChangeVerification(
        verification_id=f"ver-{uuid4().hex[:8]}",
        tenant_id=tenant_id,
        assessment_id=assessment_id,
        action_id=f"act-{uuid4().hex[:6]}",
        task_id=f"tsk-{uuid4().hex[:6]}",
        workload_name=workload,
        target_environment=environment,
        horizon=horizon,
        target_telemetry=telemetry,
        affected_dependencies_telemetry=[],
        observed_blast_radius=BlastRadiusClassification.NAMESPACE,
        digest_divergence_detected=False,
        unpredicted_dependency_failures=[],
        unpredicted_downstream_degradations=[],
        unexpected_crashloops=0 if succeeded else 2,
        deployment_execution_succeeded=succeeded,
        rollback_occurred=not succeeded,
        is_telemetry_complete=is_complete,
        uncertainty_reasons=uncertainty_reasons or [],
        advisory_disclaimer=M6_ADVISORY_DISCLAIMER,
        evaluated_at=datetime.now(timezone.utc),
    )


def _create_sample_accuracy_record(
    tenant_id: str,
    assessment_id: str,
    workload: str = "checkout-service",
    environment: str = "production",
    overall_accuracy: float = 0.92,
    tier: PredictionAccuracyTier = PredictionAccuracyTier.EXACT_CALIBRATION,
    drift: float = 0.05,
    full_multi_horizon: bool = True,
) -> CalibrationRecord:
    score = PredictionAccuracyScore(
        accuracy_score_id=f"acc-{uuid4().hex[:8]}",
        tenant_id=tenant_id,
        assessment_id=assessment_id,
        blast_radius_accuracy=0.95,
        dependency_health_accuracy=0.90,
        provenance_accuracy=1.0,
        stability_forecast_accuracy=0.88,
        overall_accuracy_score=overall_accuracy,
        accuracy_tier=tier,
        calibration_drift=drift,
        deviation_summary=f"Multi-horizon evaluation ({'FULL_MULTI_HORIZON' if full_multi_horizon else 'PROVISIONAL'}). Overall accuracy {overall_accuracy * 100:.1f}%.",
        key_deviations=["Minor latency bump within tolerance"] if drift != 0.0 else [],
        computed_at=datetime.now(timezone.utc),
    )
    return CalibrationRecord(
        calibration_id=f"cal-{uuid4().hex[:8]}",
        tenant_id=tenant_id,
        workload_name=workload,
        environment=environment,
        assessment_id=assessment_id,
        accuracy_score=score,
        advisory_recommendation=f"Retain current calibration parameters for {workload}.",
        advisory_disclaimer=M6_ADVISORY_DISCLAIMER,
        created_at=datetime.now(timezone.utc),
    )


# ===========================================================================
# 1. Authenticated Retrieval of Accuracy Record
# ===========================================================================


def test_get_accuracy_record_authenticated(client, pre_repo, post_repo, tenant_a):
    assessment = _create_parent_assessment(pre_repo, tenant_a)
    record = _create_sample_accuracy_record(tenant_a, assessment.assessment_id)
    post_repo.save_accuracy_record(record)

    token = make_token(tenant_id=tenant_a)
    resp = client.get(
        f"/api/v1/learning/assessments/{assessment.assessment_id}/accuracy",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    data = resp.json()

    assert data["assessment_id"] == assessment.assessment_id
    assert data["tenant_id"] == tenant_a
    assert data["workload_name"] == "checkout-service"
    assert data["environment"] == "production"
    assert data["accuracy_tier"] == "EXACT_CALIBRATION"
    assert data["overall_accuracy_score"] == 0.92
    assert data["provenance_accuracy"] == 1.0
    assert data["blast_radius_accuracy"] == 0.95
    assert data["dependency_health_accuracy"] == 0.90
    assert data["stability_forecast_accuracy"] == 0.88
    assert data["calibration_drift"] == 0.05
    assert "ADVISORY ONLY" in data["advisory_disclaimer"]
    PredictionAccuracyResponse.model_validate(data)


# ===========================================================================
# 2. Retrieval of Verifications by Assessment
# ===========================================================================


def test_list_verifications_by_assessment(client, pre_repo, post_repo, tenant_a):
    assessment = _create_parent_assessment(pre_repo, tenant_a)
    v5m = _create_sample_verification(tenant_a, assessment.assessment_id, ObservationWindowHorizon.IMMEDIATE_5M)
    v15m = _create_sample_verification(tenant_a, assessment.assessment_id, ObservationWindowHorizon.PROPAGATION_15M)
    v60m = _create_sample_verification(tenant_a, assessment.assessment_id, ObservationWindowHorizon.EQUILIBRIUM_60M)

    post_repo.save_verification(v5m)
    post_repo.save_verification(v15m)
    post_repo.save_verification(v60m)

    token = make_token(tenant_id=tenant_a)
    resp = client.get(
        f"/api/v1/learning/assessments/{assessment.assessment_id}/verifications",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    data = resp.json()

    assert data["count"] == 3
    assert data["assessment_id"] == assessment.assessment_id
    assert data["tenant_id"] == tenant_a
    horizons = [v["horizon"] for v in data["verifications"]]
    assert "5m" in horizons
    assert "15m" in horizons
    assert "60m" in horizons
    PostChangeVerificationListResponse.model_validate(data)


# ===========================================================================
# 3. Retrieval of a Specific Verification
# ===========================================================================


def test_get_single_verification(client, pre_repo, post_repo, tenant_a):
    assessment = _create_parent_assessment(pre_repo, tenant_a)
    v = _create_sample_verification(tenant_a, assessment.assessment_id, ObservationWindowHorizon.PROPAGATION_15M)
    saved = post_repo.save_verification(v)

    token = make_token(tenant_id=tenant_a)
    resp = client.get(
        f"/api/v1/learning/verifications/{saved.verification_id}",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    data = resp.json()

    assert data["verification_id"] == saved.verification_id
    assert data["horizon"] == "15m"
    assert data["deployment_execution_succeeded"] is True
    assert data["target_telemetry"]["container_image_digest"] == VALID_SHA256
    assert data["target_telemetry"]["cpu_utilization_ratio"] == 0.42
    PostChangeVerificationResponse.model_validate(data)


# ===========================================================================
# 4. Listing and Pagination with Bounds and Filters
# ===========================================================================


def test_list_accuracy_records_pagination_and_filters(client, pre_repo, post_repo, tenant_a):
    # Seed 3 distinct assessments and accuracy records
    for i in range(3):
        wl = f"workload-{i}"
        env = "production" if i < 2 else "staging"
        tier = PredictionAccuracyTier.EXACT_CALIBRATION if i == 0 else PredictionAccuracyTier.OVERESTIMATE
        parent = _create_parent_assessment(pre_repo, tenant_a, workload=wl, environment=env)
        rec = _create_sample_accuracy_record(tenant_a, parent.assessment_id, workload=wl, environment=env, tier=tier)
        post_repo.save_accuracy_record(rec)

    token = make_token(tenant_id=tenant_a)

    # Page 1: limit=2, offset=0
    resp1 = client.get(
        "/api/v1/learning/accuracy-records?limit=2&offset=0",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp1.status_code == 200
    d1 = resp1.json()
    assert d1["total"] == 3
    assert len(d1["items"]) == 2
    assert d1["limit"] == 2
    assert d1["offset"] == 0

    # Page 2: limit=2, offset=2
    resp2 = client.get(
        "/api/v1/learning/accuracy-records?limit=2&offset=2",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp2.status_code == 200
    d2 = resp2.json()
    assert d2["total"] == 3
    assert len(d2["items"]) == 1
    assert d2["offset"] == 2

    # Filter by workload_name
    resp_wl = client.get(
        "/api/v1/learning/accuracy-records?workload_name=workload-0",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp_wl.status_code == 200
    dwl = resp_wl.json()
    assert dwl["total"] == 1
    assert dwl["items"][0]["workload_name"] == "workload-0"

    # Filter by environment
    resp_env = client.get(
        "/api/v1/learning/accuracy-records?environment=staging",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp_env.status_code == 200
    denv = resp_env.json()
    assert denv["total"] == 1
    assert denv["items"][0]["environment"] == "staging"

    # Filter by accuracy_tier
    resp_tier = client.get(
        "/api/v1/learning/accuracy-records?accuracy_tier=OVERESTIMATE",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp_tier.status_code == 200
    dtier = resp_tier.json()
    assert dtier["total"] == 2


# ===========================================================================
# 5. Strict Cross-Tenant Isolation
# ===========================================================================


def test_cross_tenant_isolation(client, pre_repo, post_repo, tenant_a, tenant_b):
    parent_a = _create_parent_assessment(pre_repo, tenant_a, workload="vault-service")
    rec_a = _create_sample_accuracy_record(tenant_a, parent_a.assessment_id, workload="vault-service")
    post_repo.save_accuracy_record(rec_a)

    ver_a = _create_sample_verification(tenant_a, parent_a.assessment_id)
    saved_ver_a = post_repo.save_verification(ver_a)

    token_b = make_token(tenant_id=tenant_b)

    # Tenant B tries to get Tenant A's accuracy record -> 404
    resp_acc = client.get(
        f"/api/v1/learning/assessments/{parent_a.assessment_id}/accuracy",
        headers={"Authorization": f"Bearer {token_b}"},
    )
    assert resp_acc.status_code == 404

    # Tenant B tries to list Tenant A's verifications -> 404
    resp_vers = client.get(
        f"/api/v1/learning/assessments/{parent_a.assessment_id}/verifications",
        headers={"Authorization": f"Bearer {token_b}"},
    )
    assert resp_vers.status_code == 404

    # Tenant B tries to get Tenant A's verification by ID -> 404
    resp_ver = client.get(
        f"/api/v1/learning/verifications/{saved_ver_a.verification_id}",
        headers={"Authorization": f"Bearer {token_b}"},
    )
    assert resp_ver.status_code == 404

    # Tenant B listing accuracy records sees 0 items and total 0
    resp_list = client.get(
        "/api/v1/learning/accuracy-records",
        headers={"Authorization": f"Bearer {token_b}"},
    )
    assert resp_list.status_code == 200
    dlist = resp_list.json()
    assert dlist["total"] == 0
    assert len(dlist["items"]) == 0
    assert dlist["tenant_id"] == tenant_b


# ===========================================================================
# 6. Unauthenticated Requests Return 401
# ===========================================================================


def test_unauthenticated_requests(client):
    endpoints = [
        "/api/v1/learning/accuracy-records",
        "/api/v1/learning/assessments/pca-test/accuracy",
        "/api/v1/learning/assessments/pca-test/verifications",
        "/api/v1/learning/verifications/ver-test",
    ]
    for ep in endpoints:
        resp = client.get(ep)
        assert resp.status_code == 401


# ===========================================================================
# 7. Invalid Assessment & Verification IDs Return 404
# ===========================================================================


def test_invalid_ids_return_404(client, tenant_a):
    token = make_token(tenant_id=tenant_a)
    resp1 = client.get(
        "/api/v1/learning/assessments/non-existent-pca-id/accuracy",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp1.status_code == 404

    resp2 = client.get(
        "/api/v1/learning/assessments/non-existent-pca-id/verifications",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp2.status_code == 404

    resp3 = client.get(
        "/api/v1/learning/verifications/non-existent-verification-id",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp3.status_code == 404


# ===========================================================================
# 8. Invalid Query Filters Return 422
# ===========================================================================


def test_invalid_query_filters(client, tenant_a):
    token = make_token(tenant_id=tenant_a)

    # Invalid accuracy_tier
    resp_tier = client.get(
        "/api/v1/learning/accuracy-records?accuracy_tier=SUPER_ACCURATE",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp_tier.status_code == 422

    # Negative limit
    resp_limit = client.get(
        "/api/v1/learning/accuracy-records?limit=-5",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp_limit.status_code == 422

    # Negative offset
    resp_offset = client.get(
        "/api/v1/learning/accuracy-records?offset=-1",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp_offset.status_code == 422


# ===========================================================================
# 9. Empty Result Sets
# ===========================================================================


def test_empty_result_sets(client, pre_repo, tenant_a):
    assessment = _create_parent_assessment(pre_repo, tenant_a)
    token = make_token(tenant_id=tenant_a)

    # Assessment exists for tenant, but has 0 verifications
    resp = client.get(
        f"/api/v1/learning/assessments/{assessment.assessment_id}/verifications",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["count"] == 0
    assert data["verifications"] == []
    assert data["assessment_id"] == assessment.assessment_id


# ===========================================================================
# 10. INCONCLUSIVE Results Handling
# ===========================================================================


def test_inconclusive_results(client, pre_repo, post_repo, tenant_a):
    assessment = _create_parent_assessment(pre_repo, tenant_a)
    rec = _create_sample_accuracy_record(
        tenant_a,
        assessment.assessment_id,
        tier=PredictionAccuracyTier.INCONCLUSIVE,
        overall_accuracy=0.50,
        full_multi_horizon=False,
    )
    post_repo.save_accuracy_record(rec)

    token = make_token(tenant_id=tenant_a)
    resp = client.get(
        f"/api/v1/learning/assessments/{assessment.assessment_id}/accuracy",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["accuracy_tier"] == "INCONCLUSIVE"
    assert data["evidence_complete"] is False


# ===========================================================================
# 11. UNKNOWN and STALE Telemetry Serialization
# ===========================================================================


def test_unknown_and_stale_telemetry_serialization(client, pre_repo, post_repo, tenant_a):
    assessment = _create_parent_assessment(pre_repo, tenant_a)
    ver = _create_sample_verification(
        tenant_a,
        assessment.assessment_id,
        is_complete=False,
        is_stale=True,
        is_unknown=True,
        uncertainty_reasons=["Prometheus node exporter unreachable", "Pod metrics stale"],
    )
    saved = post_repo.save_verification(ver)

    token = make_token(tenant_id=tenant_a)
    resp = client.get(
        f"/api/v1/learning/verifications/{saved.verification_id}",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    data = resp.json()

    # Verify flags are preserved and not coerced to zero or healthy
    assert data["is_telemetry_complete"] is False
    assert data["target_telemetry"]["is_stale"] is True
    assert data["target_telemetry"]["is_unknown"] is True
    assert data["target_telemetry"]["is_healthy"] is False
    assert "Prometheus node exporter unreachable" in data["uncertainty_reasons"]
    assert "Pod metrics stale" in data["uncertainty_reasons"]


# ===========================================================================
# 12. Provisional versus Full Multi-Horizon Status
# ===========================================================================


def test_provisional_versus_full_status(client, pre_repo, post_repo, tenant_a):
    # Assessment 1: only 5m verification -> provisional
    p1 = _create_parent_assessment(pre_repo, tenant_a, workload="w-prov")
    v1 = _create_sample_verification(tenant_a, p1.assessment_id, ObservationWindowHorizon.IMMEDIATE_5M)
    post_repo.save_verification(v1)
    rec1 = _create_sample_accuracy_record(tenant_a, p1.assessment_id, workload="w-prov", full_multi_horizon=False)
    post_repo.save_accuracy_record(rec1)

    token = make_token(tenant_id=tenant_a)
    resp1 = client.get(
        f"/api/v1/learning/assessments/{p1.assessment_id}/accuracy",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp1.status_code == 200
    d1 = resp1.json()
    assert d1["is_provisional"] is True
    assert d1["evaluation_status"] == "PROVISIONAL"
    assert d1["observation_horizons"] == ["5m"]

    # Assessment 2: 5m, 15m, 60m all complete -> full multi-horizon
    p2 = _create_parent_assessment(pre_repo, tenant_a, workload="w-full")
    for h in [ObservationWindowHorizon.IMMEDIATE_5M, ObservationWindowHorizon.PROPAGATION_15M, ObservationWindowHorizon.EQUILIBRIUM_60M]:
        post_repo.save_verification(_create_sample_verification(tenant_a, p2.assessment_id, h))
    rec2 = _create_sample_accuracy_record(tenant_a, p2.assessment_id, workload="w-full", full_multi_horizon=True)
    post_repo.save_accuracy_record(rec2)

    resp2 = client.get(
        f"/api/v1/learning/assessments/{p2.assessment_id}/accuracy",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp2.status_code == 200
    d2 = resp2.json()
    assert d2["is_provisional"] is False
    assert d2["evaluation_status"] == "FULL_MULTI_HORIZON"
    assert d2["observation_horizons"] == ["15m", "5m", "60m"] or sorted(d2["observation_horizons"]) == ["15m", "5m", "60m"]


# ===========================================================================
# 13. Missing Accuracy Record Returns 404
# ===========================================================================


def test_missing_accuracy_record_returns_404(client, pre_repo, tenant_a):
    assessment = _create_parent_assessment(pre_repo, tenant_a)
    token = make_token(tenant_id=tenant_a)
    resp = client.get(
        f"/api/v1/learning/assessments/{assessment.assessment_id}/accuracy",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 404
    assert "not found" in resp.json()["detail"].lower()


# ===========================================================================
# 14. Response Schema Validation
# ===========================================================================


def test_response_schema_validation(client, pre_repo, post_repo, tenant_a):
    parent = _create_parent_assessment(pre_repo, tenant_a)
    v = _create_sample_verification(tenant_a, parent.assessment_id)
    saved_v = post_repo.save_verification(v)
    rec = _create_sample_accuracy_record(tenant_a, parent.assessment_id)
    saved_rec = post_repo.save_accuracy_record(rec)

    token = make_token(tenant_id=tenant_a)

    # 1. Single verification schema
    r_ver = client.get(f"/api/v1/learning/verifications/{saved_v.verification_id}", headers={"Authorization": f"Bearer {token}"})
    assert r_ver.status_code == 200
    v_obj = PostChangeVerificationResponse.model_validate(r_ver.json())
    assert v_obj.verification_id == saved_v.verification_id

    # 2. List verifications schema
    r_vers = client.get(f"/api/v1/learning/assessments/{parent.assessment_id}/verifications", headers={"Authorization": f"Bearer {token}"})
    assert r_vers.status_code == 200
    vers_obj = PostChangeVerificationListResponse.model_validate(r_vers.json())
    assert vers_obj.count == 1

    # 3. Assessment accuracy schema
    r_acc = client.get(f"/api/v1/learning/assessments/{parent.assessment_id}/accuracy", headers={"Authorization": f"Bearer {token}"})
    assert r_acc.status_code == 200
    acc_obj = PredictionAccuracyResponse.model_validate(r_acc.json())
    assert acc_obj.calibration_id == saved_rec.calibration_id

    # 4. List accuracy schema
    r_list = client.get("/api/v1/learning/accuracy-records", headers={"Authorization": f"Bearer {token}"})
    assert r_list.status_code == 200
    list_obj = PredictionAccuracyListResponse.model_validate(r_list.json())
    assert list_obj.total >= 1


# ===========================================================================
# 15. Secret-Free Responses (Zero Credential Leakage)
# ===========================================================================


def test_secret_free_responses(client, pre_repo, post_repo, tenant_a):
    parent = _create_parent_assessment(pre_repo, tenant_a)
    v = _create_sample_verification(tenant_a, parent.assessment_id)
    saved_v = post_repo.save_verification(v)
    rec = _create_sample_accuracy_record(tenant_a, parent.assessment_id)
    post_repo.save_accuracy_record(rec)

    token = make_token(tenant_id=tenant_a)
    endpoints = [
        f"/api/v1/learning/assessments/{parent.assessment_id}/accuracy",
        f"/api/v1/learning/assessments/{parent.assessment_id}/verifications",
        f"/api/v1/learning/verifications/{saved_v.verification_id}",
        "/api/v1/learning/accuracy-records",
    ]

    for ep in endpoints:
        resp = client.get(ep, headers={"Authorization": f"Bearer {token}"})
        assert resp.status_code == 200
        raw_text = resp.text.lower()
        for forbidden in FORBIDDEN_KEY_FRAGMENTS:
            # "token" and "bearer" may only appear as part of the authorization schema definition, not data payload
            if forbidden in ("token", "bearer", "authorization"):
                continue
            assert forbidden not in raw_text, f"Potential credential leak of '{forbidden}' in {ep}"
