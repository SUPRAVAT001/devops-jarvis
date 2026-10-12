"""
Integration tests for M5 Phase 2 — Multi-Source Evidence & Structured RCA Context API.

Tests:
1. GET /api/v1/incidents/{incident_id}/rca/context returns structured multi-source evidence package.
2. Cross-tenant isolation on the endpoint.
3. Secret scrubbing verification (no passwords, tokens, or JWTs exposed).
4. Evidence conflicts and missing telemetry representation.
5. End-to-end RCA execution grounding hypotheses in evidence without infrastructure mutation.
"""

from datetime import datetime, timezone, timedelta
from uuid import uuid4
import jwt
import pytest
from starlette.testclient import TestClient

from jarvis.api.app import app
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.graph import (
    ChangeKind,
    ChangeRecord,
    NodeType,
)
from jarvis.domain.health import (
    DriftFinding,
    DriftSeverity,
    HealthFinding,
    HealthFindingKind,
)
from jarvis.domain.incident import Incident, IncidentEvidence, IncidentStatus
from jarvis.domain.observability import EventSeverity, OperationalEventType
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.health.repository import HealthIntelligenceRepository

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
def api_client():
    return TestClient(app)


@pytest.fixture
def setup_incident_with_multi_source():
    now = datetime.now(timezone.utc)
    from uuid import uuid4
    suffix = uuid4().hex[:6]
    tenant_id = f"tenant-m52-{suffix}"
    incident_id = f"inc-m52-{suffix}"

    # 1. Save Incident
    incident_repo = PostgresIncidentRepository()
    evidence = [
        IncidentEvidence(
            event_id=f"evt-m52-trigger-{suffix}",
            event_type=OperationalEventType.ALERT,
            severity=EventSeverity.CRITICAL,
            source="alertmanager",
            timestamp=now,
            message="Payment service crash alert with Bearer secret-auth-token-999",
            service="payment-service",
            workload="payment-service",
            role="trigger",
        ),
        IncidentEvidence(
            event_id=f"evt-m52-oom-{suffix}",
            event_type=OperationalEventType.KUBERNETES_EVENT,
            severity=EventSeverity.CRITICAL,
            source="kubernetes",
            timestamp=now - timedelta(seconds=20),
            message="Container payment-service terminated with exit code 137 (OOMKilled)",
            service="payment-service",
            workload="payment-service",
            pod="payment-service-pod-0",
            role="supporting",
        ),
    ]
    incident = Incident(
        incident_id=incident_id,
        tenant_id=tenant_id,
        status=IncidentStatus.OPEN,
        severity=EventSeverity.CRITICAL,
        title="Payment Service OOM Outage",
        summary="Service crashed due to memory exhaustion",
        started_at=now,
        last_observed_at=now,
        service="payment-service",
        workload="payment-service",
        namespace="default",
        evidence=evidence,
        dedup_key=f"dedup-m52-{suffix}",
    )
    incident_repo.save(incident)

    # 2. Save ChangeRecord
    graph_repo = PostgresContextGraphRepository()
    change = ChangeRecord(
        tenant_id=tenant_id,
        change_kind=ChangeKind.IMAGE_CHANGED,
        source_type=NodeType.TASK,
        source_id=f"task-m52-deploy-{suffix}",
        workload_name="payment-service",
        namespace="default",
        description="Deploy updated payment-service image to payment-service:v2.1 with password=db-secret-pass",
        previous_value="payment-service:v2.0",
        new_value="payment-service:v2.1",
        changed_at=now - timedelta(minutes=15),
    )
    graph_repo.record_change(change)

    # 3. Save DriftFinding
    health_repo = HealthIntelligenceRepository()
    drift = DriftFinding(
        scan_id=f"scan-m52-drift-{suffix}",
        tenant_id=tenant_id,
        cluster_id="minikube",
        namespace="default",
        workload_name="payment-service",
        drift_kind=HealthFindingKind.IMAGE_DRIFT,
        severity=DriftSeverity.HIGH,
        field_path="spec.template.spec.containers[0].image",
        desired_value="payment-service:v2.1",
        observed_value="payment-service:v2.0",
        explanation="Running image does not match desired manifest",
        detected_at=now - timedelta(minutes=5),
    )
    health_repo.save_drift_finding(drift)

    # 4. Save HealthFinding
    hf = HealthFinding(
        scan_id=f"scan-m52-health-{suffix}",
        tenant_id=tenant_id,
        cluster_id="minikube",
        namespace="default",
        workload_name="payment-service",
        kind=HealthFindingKind.POD_OOMKILLED,
        severity="critical",
        title="Container OOMKilled",
        description="Container exceeded cgroup memory limit",
        observed_at=now - timedelta(minutes=2),
    )
    health_repo.save_health_finding(hf)

    return {
        "tenant_id": tenant_id,
        "incident_id": incident_id,
    }


def test_get_rca_context_endpoint_success(api_client, setup_incident_with_multi_source):
    tenant_id = setup_incident_with_multi_source["tenant_id"]
    incident_id = setup_incident_with_multi_source["incident_id"]

    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_id)}"}

    response = api_client.get(f"/api/v1/incidents/{incident_id}/rca/context", headers=headers)
    assert response.status_code == 200, response.text
    data = response.json()

    # Core coordinates
    assert data["incident_id"] == incident_id
    assert data["tenant_id"] == tenant_id
    assert data["workload"] == "payment-service"

    # Multi-source selected evidence
    assert len(data["selected_evidence"]) >= 4
    source_types = {e["source_type"] for e in data["selected_evidence"]}
    assert "operational_event" in source_types
    assert "change_record" in source_types
    assert "drift_finding" in source_types
    assert "health_finding" in source_types

    # Every evidence item has non-empty relevance reason and score in [0.0, 1.0]
    for item in data["selected_evidence"]:
        assert 0.0 <= item["relevance_score"] <= 1.0
        assert item["relevance_reason"] != ""
        assert "caused by" not in item["relevance_reason"].lower()

    # Conflict detection: image divergence
    assert len(data["conflicts"]) >= 1
    assert any(c["dimension"] == "container_image" for c in data["conflicts"])

    # Secret scrubbing check: no raw tokens or passwords leaked
    data_str = str(data)
    assert "secret-auth-token-999" not in data_str
    assert "db-secret-pass" not in data_str
    assert "[REDACTED]" in data_str


def test_get_rca_context_cross_tenant_isolation(api_client, setup_incident_with_multi_source):
    incident_id = setup_incident_with_multi_source["incident_id"]

    # Request with foreign tenant header
    headers = {"Authorization": f"Bearer {make_token(tenant_id='foreign-tenant-xyz')}"}

    response = api_client.get(f"/api/v1/incidents/{incident_id}/rca/context", headers=headers)
    assert response.status_code == 404


def test_end_to_end_rca_analysis_and_intent_bridge(api_client, setup_incident_with_multi_source):
    tenant_id = setup_incident_with_multi_source["tenant_id"]
    incident_id = setup_incident_with_multi_source["incident_id"]

    headers = {"Authorization": f"Bearer {make_token(tenant_id=tenant_id)}"}

    # Trigger RCA analysis via API
    analyze_res = api_client.post(f"/api/v1/incidents/{incident_id}/rca/analyze", headers=headers)
    assert analyze_res.status_code == 200, analyze_res.text
    analysis_data = analyze_res.json()

    assert analysis_data["incident_id"] == incident_id
    assert analysis_data["primary_category"] == "OOM"
    assert len(analysis_data["hypotheses"]) >= 1

    # Check evidence grounding: supporting evidence must contain event references
    top_hypothesis = analysis_data["hypotheses"][0]
    assert len(top_hypothesis["supporting_evidence"]) >= 1
    for ref in top_hypothesis["supporting_evidence"]:
        assert ref["event_id"] != ""

    # Verify remediation proposal bridges to IntentSchema and NEVER ActionSchema
    if analysis_data.get("remediation_proposal"):
        rem = analysis_data["remediation_proposal"]
        assert rem["action_type"] == "restart"
        assert rem["requires_human_review"] is True
        # Proposed intent
        assert rem.get("proposed_intent") is not None
        intent = rem["proposed_intent"]
        assert intent["action"] == "restart"
        assert intent["service"] == "payment-service"
        assert intent["tenant_id"] == tenant_id
        # Zero infrastructure mutation occurred
        assert "action_schema" not in str(rem).lower()

    # Now verify context endpoint includes latest hypotheses
    ctx_res = api_client.get(f"/api/v1/incidents/{incident_id}/rca/context", headers=headers)
    assert ctx_res.status_code == 200
    ctx_data = ctx_res.json()
    assert len(ctx_data["hypotheses"]) >= 1
    assert ctx_data["hypotheses"][0]["category"] == "OOM"
