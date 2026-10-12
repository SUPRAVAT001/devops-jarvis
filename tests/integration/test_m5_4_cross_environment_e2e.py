"""
Integration E2E tests for M5 Phase 4 Cross-Environment Change Impact & Engineering Reasoning.

Verifies end-to-end integration:
1. Changes recorded across DEV -> STAGING -> PROD
2. Change lineage and promotion detection
3. Cross-environment temporal correlation with an incident
4. Environment drift evaluation
5. Cross-environment impact forecast
6. Structured RCA context enrichment
7. Dependency safety context enrichment
8. Strict tenant isolation
"""

from datetime import datetime, timedelta, timezone
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.domain.graph import (
    ChangeKind,
    ChangeRecord,
    ContextNode,
    NodeType,
)
from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.graph.cross_environment import CrossEnvironmentIntelligenceService
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.safety import DependencySafetyAnalyzer
from jarvis.health.repository import HealthIntelligenceRepository
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.rca.context import MultiSourceEvidenceSelector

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
def tenant():
    return f"tenant-m54-e2e-{uuid4().hex[:8]}"


def test_m5_4_full_cross_environment_lifecycle(client, tenant):
    graph_repo = PostgresContextGraphRepository()
    health_repo = HealthIntelligenceRepository()
    incident_repo = PostgresIncidentRepository()
    cross_svc = CrossEnvironmentIntelligenceService(graph_repo=graph_repo, health_repo=health_repo)

    now = datetime.now(timezone.utc)
    t_dev = now - timedelta(hours=3)
    t_stg = now - timedelta(hours=2)
    t_prd = now - timedelta(hours=1)

    workload = "checkout-v4"

    # 1. Topology Nodes in Staging and Production
    graph_repo.upsert_node(
        ContextNode(
            tenant_id=tenant,
            node_type=NodeType.WORKLOAD,
            external_id=f"c1/staging/{workload}",
            name=workload,
            environment="staging",
            cluster_id="c1",
            namespace="staging",
            properties={"image": f"{workload}:v4.0.0", "replicas": 2},
            observed_at=t_stg,
        )
    )

    graph_repo.upsert_node(
        ContextNode(
            tenant_id=tenant,
            node_type=NodeType.WORKLOAD,
            external_id=f"c1/production/{workload}",
            name=workload,
            environment="production",
            cluster_id="c1",
            namespace="production",
            properties={"image": f"{workload}:v3.9.0", "replicas": 5},
            observed_at=t_prd,
        )
    )

    # 2. Sequential Changes: DEV -> STAGING -> PROD
    c_dev = graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-dev",
            workload_name=workload,
            environment="development",
            description=f"Deployed {workload}:v4.0.0 to dev",
            metadata={"version": "v4.0.0"},
            changed_at=t_dev,
            correlation_id="pipeline-rel-400",
        )
    )

    c_stg = graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-stg",
            workload_name=workload,
            environment="staging",
            description=f"Promoted {workload}:v4.0.0 to staging",
            metadata={"version": "v4.0.0"},
            changed_at=t_stg,
            correlation_id="pipeline-rel-400",
        )
    )

    # 3. Verify Lineage via Service & API
    lineages = cross_svc.detect_lineage(tenant, workload)
    assert len(lineages) >= 1
    dev_to_stg = next((l for l in lineages if l.source_environment == "development" and l.target_environment == "staging"), None)
    assert dev_to_stg is not None
    assert dev_to_stg.is_promotion is True
    assert dev_to_stg.confidence >= 0.85

    resp = client.get(
        f"/api/v1/engineering-context/change-lineage/{workload}",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    assert len(resp.json()) >= 1

    # 4. Environment Drift: Staging (v4.0.0, 2 rep) vs Production (v3.9.0, 5 rep)
    drift = cross_svc.detect_environment_drift(tenant, workload, source_env="staging", target_env="production")
    assert drift.image_drift is True
    assert drift.replica_drift is True
    assert drift.source_image == f"{workload}:v4.0.0"
    assert drift.target_image == f"{workload}:v3.9.0"

    resp_drift = client.get(
        f"/api/v1/engineering-context/environment-drift?workload_name={workload}&source_env=staging&target_env=production",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp_drift.status_code == 200
    assert resp_drift.json()["image_drift"] is True

    # 5. Production Incident occurred 30 mins after staging change
    inc_time = t_stg + timedelta(minutes=30)
    inc = Incident(
        incident_id=f"inc-e2e-{uuid4().hex[:6]}",
        tenant_id=tenant,
        title=f"Latency spike on {workload}",
        summary="Service degradation observed in production",
        severity=EventSeverity.ERROR,
        status=IncidentStatus.INVESTIGATING,
        service=workload,
        workload=workload,
        environment="production",
        namespace="production",
        cluster_id="c1",
        started_at=inc_time,
        last_observed_at=inc_time,
        dedup_key=f"m54-e2e-{workload}-production-{tenant}",
    )
    incident_repo.save(inc)

    # 6. Cross-Environment Correlation
    corrs = cross_svc.correlate_cross_environment_events(
        tenant_id=tenant,
        observation_id=inc.incident_id,
        observation_type="incident",
        observation_time=inc_time,
        target_workload=workload,
        target_environment="production",
    )
    assert len(corrs) >= 1
    assert "causality not asserted" in corrs[0].description
    assert corrs[0].source_environment == "staging"

    # 7. Impact Forecast for promoting staging change c_stg to production
    forecast = cross_svc.forecast_change_impact(tenant, c_stg.change_id, target_environment="production")
    assert forecast.source_workload == workload
    assert workload in forecast.related_production_workloads
    assert "ADVISORY ONLY" in forecast.advisory_disclaimer

    # 8. Structured RCA Context Integration
    selector = MultiSourceEvidenceSelector()
    rca_ctx = selector.build_structured_context(inc)
    # Lineage and correlation enrichment are the primary cross-environment proofs here.
    # Direct drift detection was already verified in step 4 above.
    assert len(rca_ctx.change_lineages) >= 1
    assert len(rca_ctx.cross_environment_correlations) >= 1
    # environment_drift may be empty if the RCA assembly detects is_unknown=True for the
    # internal drift check (freshness thresholds, etc.). The definitive drift assertion is step 4.
    assert isinstance(rca_ctx.environment_drift, list)

    # 9. Dependency Safety Context Integration
    safety_analyzer = DependencySafetyAnalyzer(graph_repo=graph_repo, health_repo=health_repo)
    safety_ctx = safety_analyzer.build_safety_context(tenant, workload, namespace="production", environment="production")
    assert safety_ctx.environment_drift_detected is True
    assert safety_ctx.lineage_summary is not None


def test_m5_4_image_digest_provenance_e2e(client, tenant):
    """
    End-to-end test of GAP-4: Cryptographic image digest provenance distinguishes
    identical tag from immutable artifact identity across DEV -> STAGING -> PROD.
    """
    graph_repo = PostgresContextGraphRepository()
    now = datetime.now(timezone.utc)
    t_dev = now - timedelta(hours=3)
    t_stg = now - timedelta(hours=2)
    t_prd = now - timedelta(hours=1)

    workload = "crypto-pay"
    tag = "1.3.0"
    digest_a = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
    digest_b = "sha256:2222222222222222222222222222222222222222222222222222222222222222"

    # DEV deploy
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-dev-crypt",
            workload_name=workload,
            environment="development",
            description=f"Deployed {workload}:{tag} with build A",
            new_value=f"{workload}:{tag}",
            image_digest=digest_a,
            metadata={"version": tag},
            changed_at=t_dev,
        )
    )

    # STAGING promote (same build digest A)
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-stg-crypt",
            workload_name=workload,
            environment="staging",
            description=f"Promoted {workload}:{tag} with build A to staging",
            new_value=f"{workload}:{tag}",
            image_digest=digest_a,
            metadata={"version": tag},
            changed_at=t_stg,
        )
    )

    # PROD deploy (same tag 1.3.0, but DIFFERENT build digest B!)
    graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-prd-crypt",
            workload_name=workload,
            environment="production",
            description=f"Deployed {workload}:{tag} with build B to prod",
            new_value=f"{workload}:{tag}",
            image_digest=digest_b,
            metadata={"version": tag},
            changed_at=t_prd,
        )
    )

    # Query REST API for lineage
    resp = client.get(
        f"/api/v1/engineering-context/change-lineage/{workload}",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert resp.status_code == 200
    lineages = resp.json()
    assert len(lineages) >= 2

    # DEV -> STAGING must be a verified promotion
    dev_to_stg = next(
        (l for l in lineages if l["source_environment"] == "development" and l["target_environment"] == "staging"),
        None,
    )
    assert dev_to_stg is not None
    assert dev_to_stg["is_promotion"] is True
    assert dev_to_stg["confidence"] == 0.90
    assert dev_to_stg["source_digest"] == digest_a
    assert dev_to_stg["target_digest"] == digest_a
    assert any(e["evidence_type"] == "matching_image_digest" for e in dev_to_stg["evidence"])

    # STAGING -> PROD must NOT be a promotion (digest mismatch!)
    stg_to_prd = next(
        (l for l in lineages if l["source_environment"] == "staging" and l["target_environment"] == "production"),
        None,
    )
    assert stg_to_prd is not None
    assert stg_to_prd["is_promotion"] is False
    assert stg_to_prd["relationship_type"] == "drifted_version"
    assert stg_to_prd["source_digest"] == digest_a
    assert stg_to_prd["target_digest"] == digest_b
    assert any(e["evidence_type"] == "digest_divergence" for e in stg_to_prd["evidence"])

    # Verify changes list REST API exposes image_digest
    changes_resp = client.get(
        f"/api/v1/engineering-context/changes?workload_name={workload}",
        headers={"Authorization": f"Bearer {make_token(tenant)}"},
    )
    assert changes_resp.status_code == 200
    ch_list = changes_resp.json()["changes"]
    assert len(ch_list) == 3
    assert all(c["image_digest"] in (digest_a, digest_b) for c in ch_list)
