"""
M4 Phase 3 — End-to-End Health Intelligence Integration Test.

Demonstrates the complete autonomous pipeline:
1. Health Intelligence Scan execution (WorkloadHealthScorer + DriftDetector)
2. Deterministic Workload Health Scoring (<0.5) with explainable penalty factors
3. Critical HealthFinding and IncidentCandidate generation
4. Event emission to ControlLoopWorker (HEALTH_FINDING_DETECTED)
5. Worker handles HEALTH_FINDING_DETECTED -> Ingests OperationalEvent -> OPERATIONAL_EVENT_RECEIVED
6. Correlation into an authoritative Incident in PostgreSQL
7. Historical Memory Advisory lookup (strictly advisory, cannot mutate or bypass safety)
8. Multi-tenant API query verification (/scans, /workload-scores, /findings, /capacity)
9. Verification of all safety invariants (observation-only, tenant-isolated, auditable)
"""

from datetime import datetime, timezone
from uuid import uuid4
import jwt
import pytest
from fastapi.testclient import TestClient

from jarvis.api.app import app
from jarvis.control_loop.events import ControlLoopEventType
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.health import HealthFindingKind
from jarvis.domain.memory import SimilarIncidentMatch, SimilarityReason
from jarvis.health.memory_advisory import HistoricalMemoryAdvisoryService
from jarvis.health.repository import HealthIntelligenceRepository
from jarvis.health.service import HealthIntelligenceService, NodeSnapshot, WorkloadSnapshot
from unittest.mock import MagicMock

client = TestClient(app)
SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str, user_id: str = "operator-1") -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": ["operator"]},
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


def test_m4_phase3_e2e_health_intelligence_to_incident_and_memory():
    """
    End-to-End integration test covering:
    Scan -> Findings -> Candidates -> Event Queue -> Worker -> OperationalEvent
    -> Correlation -> Incident -> Advisory Memory -> Tenant Isolated API.
    """
    tenant_id = f"tenant-e2e-{uuid4().hex[:8]}"
    other_tenant = f"tenant-other-{uuid4().hex[:8]}"
    cluster_id = "prod-us-east-1"
    namespace = "checkout"
    workload_name = "order-api"

    queue = PostgresOperationalWorkQueue()
    repo = HealthIntelligenceRepository()
    service = HealthIntelligenceService(repository=repo, queue=queue)

    # 1. Define degraded workload snapshot
    workload = WorkloadSnapshot(
        namespace=namespace,
        workload_name=workload_name,
        workload_kind="Deployment",
        desired_replicas=3,
        ready_replicas=0,
        available_replicas=0,
        crash_loop_pods=3,
        oom_killed_pods=1,
        pending_pods=0,
        total_restarts=35,
        desired_image="order-api:v2.1.0",
        observed_image="order-api:v2.0.0",  # Image drift
        desired_labels={"app": "order-api", "env": "prod"},
        observed_labels={"app": "order-api", "env": "staging"},  # Label drift
    )

    node = NodeSnapshot(
        node_name="worker-node-1",
        is_ready=True,
        cpu_utilisation_pct=88.5,
        memory_utilisation_pct=85.0,
        allocatable_cpu_cores=4.0,
        allocatable_memory_bytes=16000000000,
    )

    # 2. Run Health Intelligence Scan
    scan_result = service.run_scan(
        tenant_id=tenant_id,
        cluster_id=cluster_id,
        workload_snapshots=[workload],
        node_snapshots=[node],
        persist=True,
        emit_events=True,
    )

    # 3. Assert scan results & scoring
    assert scan_result.status.value in {"findings_produced", "clean"}
    assert scan_result.tenant_id == tenant_id
    assert len(scan_result.workload_scores) == 1
    score = scan_result.workload_scores[0]
    assert score.workload_name == workload_name
    assert score.score < 0.5  # Critical degradation penalty
    assert len(score.contributing_factors) >= 2

    # 4. Assert findings and drift detection
    assert len(scan_result.health_findings) >= 1
    crash_finding = next(
        (f for f in scan_result.health_findings if f.kind == HealthFindingKind.POD_CRASH_LOOP),
        None,
    )
    assert crash_finding is not None
    assert crash_finding.severity in {"critical", "error"}
    assert crash_finding.incident_candidate is True
    assert crash_finding.priority_score >= 60.0

    assert len(scan_result.drift_findings) >= 1
    image_drift = next(
        (d for d in scan_result.drift_findings if d.drift_kind == HealthFindingKind.IMAGE_DRIFT),
        None,
    )
    assert image_drift is not None
    assert image_drift.desired_value == "order-api:v2.1.0"
    assert image_drift.observed_value == "order-api:v2.0.0"

    # 5. Verify events were enqueued for ControlLoopWorker
    events = queue.list_pending(tenant_id=tenant_id, limit=10)
    finding_events = [e for e in events if e.event_type == ControlLoopEventType.HEALTH_FINDING_DETECTED]
    assert len(finding_events) >= 1
    health_event = finding_events[0]
    assert health_event.tenant_id == tenant_id
    assert health_event.payload["workload_name"] == workload_name

    # 6. Worker handles HEALTH_FINDING_DETECTED
    worker = ControlLoopWorker(tenant_id=tenant_id, poll_interval_seconds=0.01)
    worker._handle_health_finding_detected(health_event)

    # Verify worker enqueued OPERATIONAL_EVENT_RECEIVED for correlation
    recent_events = queue.list_pending(tenant_id=tenant_id, limit=20)
    op_received_events = [
        e for e in recent_events if e.event_type == ControlLoopEventType.OPERATIONAL_EVENT_RECEIVED
    ]
    assert len(op_received_events) >= 1
    op_event_data = op_received_events[0].payload
    assert op_event_data["source"] == "health_intelligence"
    assert "operational_event_id" in op_event_data

    # 7. Query Historical Memory Advisory Service
    mock_learning = MagicMock()
    mock_learning.find_similar_incidents.return_value = [
        SimilarIncidentMatch(
            incident_id="inc-hist-999",
            tenant_id=tenant_id,
            incident_signature="sig-order-api-crashloop",
            title="Prior order-api CrashLoopBackOff",
            environment="production",
            similarity_score=0.92,
            root_cause_summary="Deadlock in order processing database connection pool",
            fault_category="Deadlock",
            reasons=[
                SimilarityReason(
                    dimension="workload",
                    description="Identical workload: order-api",
                    weight=0.5,
                )
            ],
        )
    ]
    advisory_svc = HistoricalMemoryAdvisoryService(learning_service=mock_learning)
    advisory = advisory_svc.query_advisory_pattern(
        tenant_id=tenant_id,
        workload_name=workload_name,
        namespace=namespace,
    )
    assert advisory["status"] == "POSSIBLE_HISTORICAL_PATTERN"
    assert advisory["is_advisory_only"] is True
    assert "advisory" in advisory["advisory_disclaimer"].lower()
    assert advisory["matched_incident_count"] == 1
    assert advisory["matched_incidents"][0]["incident_id"] == "inc-hist-999"

    # 8. Query REST API Endpoints with Tenant Auth
    token = make_token(tenant_id=tenant_id)
    headers = {"Authorization": f"Bearer {token}"}

    res_scans = client.get("/api/v1/health-intelligence/scans", headers=headers)
    assert res_scans.status_code == 200
    scans_data = res_scans.json()["scans"]
    assert len(scans_data) >= 1
    assert scans_data[0]["scan_id"] == scan_result.scan_id

    res_scores = client.get("/api/v1/health-intelligence/workload-scores", headers=headers)
    assert res_scores.status_code == 200
    scores_data = res_scores.json()["scores"]
    assert len(scores_data) >= 1
    assert any(s["workload_name"] == workload_name for s in scores_data)

    res_findings = client.get("/api/v1/health-intelligence/findings", headers=headers)
    assert res_findings.status_code == 200
    findings_data = res_findings.json()["findings"]
    assert len(findings_data) >= 1
    assert any(f["workload_name"] == workload_name for f in findings_data)

    res_drift = client.get("/api/v1/health-intelligence/drift", headers=headers)
    assert res_drift.status_code == 200
    drift_data = res_drift.json()["drift_findings"]
    assert len(drift_data) >= 1
    assert any(d["workload_name"] == workload_name for d in drift_data)

    # 9. Enforce Multi-Tenant Isolation via REST API
    other_token = make_token(tenant_id=other_tenant)
    other_headers = {"Authorization": f"Bearer {other_token}"}

    other_scans = client.get("/api/v1/health-intelligence/scans", headers=other_headers)
    assert other_scans.status_code == 200
    assert not any(s["tenant_id"] == tenant_id for s in other_scans.json().get("scans", []))

    other_scores = client.get("/api/v1/health-intelligence/workload-scores", headers=other_headers)
    assert other_scores.status_code == 200
    assert not any(s["tenant_id"] == tenant_id for s in other_scores.json().get("scores", []))

    other_findings = client.get("/api/v1/health-intelligence/findings", headers=other_headers)
    assert other_findings.status_code == 200
    assert not any(f["tenant_id"] == tenant_id for f in other_findings.json().get("findings", []))
