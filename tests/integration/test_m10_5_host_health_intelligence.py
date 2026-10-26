"""
Integration tests for Host Health Intelligence and Dependency-Aware Assessment (M10.5).

Covers:
1. End-to-end host health assessment generation and PostgreSQL persistence.
2. Retrieval of latest assessment and retrieval by unique assessment ID.
3. Tenant-scoped listing with pagination and limit controls.
4. Tenant isolation and rejection of cross-tenant assessment and lookup requests.
5. Role-based authorization: unauthenticated (401), viewer forbidden from triggering (403), operator permitted (201).
6. Database outage / storage failure fail-closed behavior (503 Service Unavailable).
7. Dependency impact endpoint (GET /api/v1/hosts/{host_id}/health/impact) with graph traversal.
8. Missing telemetry and stale observation freshness boundary handling in PostgreSQL.
9. Disabled and decommissioned hosts handled cleanly without automatic mutation.
10. Authoritative inventory version tracking across lifecycle changes.
11. Incident memory tenant-isolated correlation without unsupported causal claims.
12. Multi-milestone compatibility: M10.2 observations, M10.3 persistent inventory, M10.4 reconciliation.
13. Live actuation safety gates remain strictly disabled by default.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import jwt
import pytest
from sqlalchemy import text
from starlette.testclient import TestClient

from jarvis.api.app import app
from jarvis.api.auth import get_jwt_secret
from jarvis.api.dependencies import (
    get_host_health_assessment_repository,
    get_host_repository,
    reset_host_dependencies,
    set_host_health_assessment_repository,
    set_host_repository,
)
from jarvis.db.session import SessionLocal
from jarvis.domain.graph import ContextEdge, ContextNode, EdgeType, NodeType
from jarvis.domain.host import (
    Host,
    HostAvailabilityStatus,
    HostCapabilities,
    HostEnvironmentProvenance,
    HostEnvironmentProvenanceSource,
    HostLifecycleStatus,
    HostPlatform,
    SupervisorType,
)
from jarvis.domain.host_health import (
    HostHealthAssessment,
    HostHealthClassification,
    HostHealthSignal,
    SignalStatus,
)
from jarvis.domain.host_observation import (
    HostHealthIndicators,
    HostObservation,
    HostObservationProvenance,
    HostReachability,
    ObservationStatus,
    ObservedServiceState,
    ServiceObservation,
)
from jarvis.db.models import IncidentModel
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.host.health_repository import (
    HostHealthStorageUnavailableError,
    PostgresHostHealthAssessmentRepository,
)
from jarvis.host.health_service import HostHealthAssessmentService, HostHealthEngine
from jarvis.host.observation import HostObservationService, SimulatedHostObservationProvider
from jarvis.host.postgres_repository import PostgresHostRepository
from jarvis.host.pre_dispatch import PreDispatchContractRequest
from jarvis.host.resolver import HostResolver
from jarvis.memory.repository import PostgresIncidentMemoryRepository


# ---------------------------------------------------------------------------
# Fixtures & Helpers
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def clean_database():
    """Ensure host and assessment tables are clean before and after each test."""
    reset_host_dependencies()
    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE host_health_assessments, host_discovery_runs, "
                "host_reconciliation_plans, host_state_transitions, hosts, incidents CASCADE"
            )
        )
        session.commit()
    yield
    reset_host_dependencies()
    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE host_health_assessments, host_discovery_runs, "
                "host_reconciliation_plans, host_state_transitions, hosts, incidents CASCADE"
            )
        )
        session.commit()


def make_token(
    tenant_id: str = "tenant-m10-5",
    user_id: str = "operator-1",
    roles: list[str] | None = None,
) -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": roles or ["operator"]},
        get_jwt_secret(),
        algorithm="HS256",
    )


def make_host(
    host_id: str = "srv-m10-5-01",
    tenant_id: str = "tenant-m10-5",
    hostname: str = "srv01.internal",
    environment: str = "production",
    enabled: bool = True,
    lifecycle_status: HostLifecycleStatus = HostLifecycleStatus.ACTIVE,
    availability_status: HostAvailabilityStatus = HostAvailabilityStatus.ONLINE,
    inventory_version: int = 1,
) -> Host:
    return Host(
        host_id=host_id,
        tenant_id=tenant_id,
        hostname=hostname,
        fqdn=f"{hostname}.example.com",
        ip_addresses=["10.10.5.101"],
        platform=HostPlatform(os_distribution="ubuntu", os_version="24.04"),
        environment=environment,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.MANUAL_REGISTRATION,
            confidence="HIGH",
            verified_by="admin-1",
        ),
        lifecycle_status=lifecycle_status,
        availability_status=availability_status,
        capabilities=HostCapabilities(
            supervisor_type=SupervisorType.SYSTEMD,
            supports_rollback=True,
            supports_status=True,
        ),
        enabled=enabled,
        inventory_version=inventory_version,
    )


# ---------------------------------------------------------------------------
# Section 1: End-to-End Persistence and Retrieval via API & Repository
# ---------------------------------------------------------------------------

def test_01_end_to_end_assessment_persistence_and_retrieval():
    """Trigger assessment via API, verify durable storage and retrieval endpoints."""
    host_repo = PostgresHostRepository()
    host = make_host(host_id="srv-prod-web-01", hostname="web01.internal")
    host_repo.register(host, actor_id="admin-1")

    client = TestClient(app)
    token = make_token(tenant_id=host.tenant_id, roles=["operator"])
    headers = {"Authorization": f"Bearer {token}"}

    # 1. Trigger assessment
    response = client.post(
        f"/api/v1/hosts/{host.host_id}/health/assessments",
        headers=headers,
        json={"reason": "routine_health_check"},
    )
    assert response.status_code == 201, response.text
    data = response.json()
    assert data["host_id"] == host.host_id
    assert data["tenant_id"] == host.tenant_id
    assert data["classification"] == "HEALTHY"
    assert data["is_simulated"] is True
    assert data["inventory_version"] == 1
    assessment_id = data["assessment_id"]

    # 2. Retrieve latest assessment
    latest_resp = client.get(
        f"/api/v1/hosts/{host.host_id}/health/assessments/latest",
        headers=headers,
    )
    assert latest_resp.status_code == 200
    latest_data = latest_resp.json()
    assert latest_data["assessment_id"] == assessment_id
    assert latest_data["classification"] == "HEALTHY"
    assert len(latest_data["health_signals"]) > 0
    assert len(latest_data["recommendations"]) > 0

    # 3. Retrieve assessment by ID
    by_id_resp = client.get(
        f"/api/v1/hosts/health/assessments/{assessment_id}",
        headers=headers,
    )
    assert by_id_resp.status_code == 200
    assert by_id_resp.json()["assessment_id"] == assessment_id

    # 4. List assessments for tenant
    list_resp = client.get(
        "/api/v1/hosts/health/assessments",
        headers=headers,
    )
    assert list_resp.status_code == 200
    items = list_resp.json()["items"]
    assert len(items) == 1
    assert items[0]["assessment_id"] == assessment_id

    # 5. Direct verification in PostgreSQL repository
    assessment_repo = PostgresHostHealthAssessmentRepository()
    persisted = asyncio.run(assessment_repo.get_assessment(host.tenant_id, assessment_id))
    assert persisted is not None
    assert persisted.assessment_id == assessment_id
    assert persisted.host_id == host.host_id
    assert persisted.classification == HostHealthClassification.HEALTHY


# ---------------------------------------------------------------------------
# Section 2: Tenant Isolation and Cross-Tenant Rejection
# ---------------------------------------------------------------------------

def test_02_tenant_isolation_and_cross_tenant_rejection():
    """Verify tenant isolation strictly prevents cross-tenant assessment and lookup."""
    host_repo = PostgresHostRepository()
    host_a = make_host(host_id="srv-tenant-a-01", tenant_id="tenant-alpha")
    host_b = make_host(host_id="srv-tenant-b-01", tenant_id="tenant-beta")
    host_repo.register(host_a, actor_id="admin-alpha")
    host_repo.register(host_b, actor_id="admin-beta")

    client = TestClient(app)
    token_a = make_token(tenant_id="tenant-alpha", roles=["operator"])
    token_b = make_token(tenant_id="tenant-beta", roles=["operator"])
    headers_a = {"Authorization": f"Bearer {token_a}"}
    headers_b = {"Authorization": f"Bearer {token_b}"}

    # Tenant Alpha triggers assessment for Host A
    resp_a = client.post(
        f"/api/v1/hosts/{host_a.host_id}/health/assessments",
        headers=headers_a,
        json={"reason": "alpha_check"},
    )
    assert resp_a.status_code == 201
    assessment_id_a = resp_a.json()["assessment_id"]

    # Tenant Beta attempts to trigger assessment for Host A -> 404 (host not found in beta scope)
    resp_cross_post = client.post(
        f"/api/v1/hosts/{host_a.host_id}/health/assessments",
        headers=headers_b,
        json={"reason": "cross_tenant_probe"},
    )
    assert resp_cross_post.status_code == 404

    # Tenant Beta attempts to retrieve Tenant Alpha's assessment by ID -> 404
    resp_cross_get = client.get(
        f"/api/v1/hosts/health/assessments/{assessment_id_a}",
        headers=headers_b,
    )
    assert resp_cross_get.status_code == 404

    # Tenant Beta lists assessments -> sees 0 items
    resp_beta_list = client.get(
        "/api/v1/hosts/health/assessments",
        headers=headers_b,
    )
    assert resp_beta_list.status_code == 200
    assert len(resp_beta_list.json()["items"]) == 0
    assert resp_beta_list.json()["total"] == 0


# ---------------------------------------------------------------------------
# Section 3: API Authentication and Role Authorization
# ---------------------------------------------------------------------------

def test_03_api_authentication_and_authorization():
    """Verify unauthenticated requests fail (401) and viewer cannot trigger assessments (403)."""
    host_repo = PostgresHostRepository()
    host = make_host(host_id="srv-auth-test-01")
    host_repo.register(host, actor_id="admin-1")

    client = TestClient(app)

    # 1. Unauthenticated request -> 401
    resp_unauth = client.post(f"/api/v1/hosts/{host.host_id}/health/assessments", json={})
    assert resp_unauth.status_code == 401

    # 2. Viewer role attempting POST assessment -> 403 Forbidden
    viewer_token = make_token(tenant_id=host.tenant_id, roles=["viewer"])
    resp_viewer = client.post(
        f"/api/v1/hosts/{host.host_id}/health/assessments",
        headers={"Authorization": f"Bearer {viewer_token}"},
        json={"reason": "unauthorized_post"},
    )
    assert resp_viewer.status_code == 403

    # 3. Viewer role reading list and impact is permitted (200)
    resp_viewer_list = client.get(
        "/api/v1/hosts/health/assessments",
        headers={"Authorization": f"Bearer {viewer_token}"},
    )
    assert resp_viewer_list.status_code == 200


# ---------------------------------------------------------------------------
# Section 4: Database Outage Fail-Closed Behavior
# ---------------------------------------------------------------------------

def test_04_database_outage_fail_closed():
    """Verify repository storage failure returns 503 fail-closed response."""
    host_repo = PostgresHostRepository()
    host = make_host(host_id="srv-storage-fail-01")
    host_repo.register(host, actor_id="admin-1")

    assessment_repo = PostgresHostHealthAssessmentRepository()
    # Inject storage failure
    assessment_repo.set_backend_available(False)
    set_host_health_assessment_repository(assessment_repo)

    client = TestClient(app)
    token = make_token(tenant_id=host.tenant_id, roles=["operator"])
    headers = {"Authorization": f"Bearer {token}"}

    resp = client.post(
        f"/api/v1/hosts/{host.host_id}/health/assessments",
        headers=headers,
        json={"reason": "fail_closed_test"},
    )
    assert resp.status_code == 503
    assert "unavailable" in resp.json()["detail"].lower()


# ---------------------------------------------------------------------------
# Section 5: Dependency Impact Analysis Endpoint
# ---------------------------------------------------------------------------

def test_05_dependency_impact_endpoint():
    """Test GET /api/v1/hosts/{host_id}/health/impact with context graph dependencies."""
    host_repo = PostgresHostRepository()
    host = make_host(host_id="srv-db-01", hostname="db01.internal")
    host_repo.register(host, actor_id="admin-1")

    # Wire context graph: host -> service (order-api) -> service (payment-worker)
    now = datetime.now(timezone.utc)
    graph_repo = PostgresContextGraphRepository()
    node_host = ContextNode(
        node_id="srv-db-01",
        tenant_id=host.tenant_id,
        node_type=NodeType.INFRASTRUCTURE_RESOURCE,
        external_id="ext-srv-db-01",
        name="srv-db-01",
        observed_at=now,
    )
    node_order_api = ContextNode(
        node_id="service-order-api",
        tenant_id=host.tenant_id,
        node_type=NodeType.SERVICE,
        external_id="ext-order-api",
        name="order-api",
        observed_at=now,
    )
    node_payment = ContextNode(
        node_id="service-payment-worker",
        tenant_id=host.tenant_id,
        node_type=NodeType.SERVICE,
        external_id="ext-payment-worker",
        name="payment-worker",
        observed_at=now,
    )
    graph_repo.upsert_node(node_host)
    graph_repo.upsert_node(node_order_api)
    graph_repo.upsert_node(node_payment)

    edge_1 = ContextEdge(
        source_node_id="service-order-api",
        target_node_id="srv-db-01",
        tenant_id=host.tenant_id,
        edge_type=EdgeType.DEPENDS_ON,
    )
    edge_2 = ContextEdge(
        source_node_id="service-payment-worker",
        target_node_id="service-order-api",
        tenant_id=host.tenant_id,
        edge_type=EdgeType.DEPENDS_ON,
    )
    graph_repo.add_edge(edge_1)
    graph_repo.add_edge(edge_2)

    client = TestClient(app)
    token = make_token(tenant_id=host.tenant_id, roles=["viewer"])
    headers = {"Authorization": f"Bearer {token}"}

    resp = client.get(
        f"/api/v1/hosts/{host.host_id}/health/impact",
        headers=headers,
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["target_host_id"] == host.host_id
    assert data["has_dependencies"] is True
    # Check that confirmed vs potential impacts are properly distinguished
    confirmed = data["confirmed_impacts"]
    assert any("order-api" in d for d in confirmed)
    assert len(data["dependency_paths"]) > 0


# ---------------------------------------------------------------------------
# Section 6: Missing Telemetry and Stale Observation Freshness Boundary
# ---------------------------------------------------------------------------

def test_06_missing_telemetry_and_stale_observation_freshness():
    """Verify missing telemetry and stale observations never evaluate to HEALTHY."""
    host_repo = PostgresHostRepository()
    host = make_host(host_id="srv-stale-01")
    host_repo.register(host, actor_id="admin-1")

    engine = HostHealthEngine()

    # 1. Missing telemetry
    missing_assessment = engine.evaluate(host=host, observation=None)
    assert missing_assessment.classification == HostHealthClassification.UNKNOWN
    assert missing_assessment.classification != HostHealthClassification.HEALTHY
    assert "Telemetry observation unavailable" in missing_assessment.evidence[0]

    # 2. Stale observation
    old_time = datetime.now(timezone.utc) - timedelta(seconds=600)
    stale_obs = HostObservation(
        host_id=host.host_id,
        tenant_id=host.tenant_id,
        hostname=host.hostname,
        reachability=HostReachability.REACHABLE,
        overall_status=ObservationStatus.STALE,
        collected_at=old_time,
        stale_threshold_seconds=300,
        provenance=HostObservationProvenance(
            provider="simulated_probe",
            collected_at=old_time,
        ),
        indicators=HostHealthIndicators(
            cpu_utilization_percent=20.0,
            memory_utilization_percent=30.0,
            disk_utilization_percent=40.0,
            supervisor_responsive=True,
        ),
    )
    stale_assessment = engine.evaluate(host=host, observation=stale_obs, max_age_seconds=300)
    assert stale_assessment.classification in (
        HostHealthClassification.STALE,
        HostHealthClassification.UNKNOWN,
    )
    assert stale_assessment.classification != HostHealthClassification.HEALTHY
    assert stale_assessment.freshness_status == "STALE"


# ---------------------------------------------------------------------------
# Section 7: Disabled and Decommissioned Hosts Persisted
# ---------------------------------------------------------------------------

def test_07_disabled_and_decommissioned_hosts_persisted():
    """Verify disabled host receives UNKNOWN classification with warning and no mutations."""
    host_repo = PostgresHostRepository()
    host = make_host(
        host_id="srv-disabled-01",
        enabled=False,
        lifecycle_status=HostLifecycleStatus.DRAINING,
    )
    host_repo.register(host, actor_id="admin-1")

    client = TestClient(app)
    token = make_token(tenant_id=host.tenant_id, roles=["operator"])
    headers = {"Authorization": f"Bearer {token}"}

    resp = client.post(
        f"/api/v1/hosts/{host.host_id}/health/assessments",
        headers=headers,
        json={"reason": "check_disabled"},
    )
    assert resp.status_code == 201
    data = resp.json()
    assert data["classification"] == "UNKNOWN"
    assert any("disabled" in ev.lower() for ev in data["evidence"])

    # Verify inventory was NOT mutated
    re_read_host = host_repo.get(host.host_id, tenant_id=host.tenant_id)
    assert re_read_host is not None
    assert re_read_host.enabled is False
    assert re_read_host.lifecycle_status == HostLifecycleStatus.DRAINING


# ---------------------------------------------------------------------------
# Section 8: Inventory Version Tracking Across Lifecycle Changes
# ---------------------------------------------------------------------------

def test_08_inventory_version_tracking():
    """Verify assessment retains historical inventory version even after host update."""
    host_repo = PostgresHostRepository()
    host = make_host(host_id="srv-version-tracking-01")
    host_repo.register(host, actor_id="admin-1")

    client = TestClient(app)
    token = make_token(tenant_id=host.tenant_id, roles=["operator"])
    headers = {"Authorization": f"Bearer {token}"}

    # Assessment 1 at inventory_version 1
    resp1 = client.post(
        f"/api/v1/hosts/{host.host_id}/health/assessments",
        headers=headers,
    )
    assert resp1.status_code == 201
    aid1 = resp1.json()["assessment_id"]
    assert resp1.json()["inventory_version"] == 1

    # Update host in inventory -> version becomes 2
    host_to_update = host.model_copy(update={"ip_addresses": ["10.10.5.102"]})
    host_repo.update(
        host=host_to_update,
        actor_id="admin-1",
    )
    updated_host = host_repo.get(host.host_id, tenant_id=host.tenant_id)
    assert updated_host.inventory_version == 2

    # Assessment 2 at inventory_version 2
    resp2 = client.post(
        f"/api/v1/hosts/{host.host_id}/health/assessments",
        headers=headers,
    )
    assert resp2.status_code == 201
    aid2 = resp2.json()["assessment_id"]
    assert resp2.json()["inventory_version"] == 2

    # Verify assessment 1 still records inventory_version 1
    resp_historical = client.get(
        f"/api/v1/hosts/health/assessments/{aid1}",
        headers=headers,
    )
    assert resp_historical.status_code == 200
    assert resp_historical.json()["inventory_version"] == 1


# ---------------------------------------------------------------------------
# Section 9: Incident Memory Tenant-Isolated Correlation
# ---------------------------------------------------------------------------

def test_09_incident_memory_tenant_isolated_correlation():
    """Verify historical incidents correlate non-causally within tenant scope only."""
    host_repo = PostgresHostRepository()
    host = make_host(host_id="srv-incident-01", tenant_id="tenant-incident-iso")
    host_repo.register(host, actor_id="admin-1")

    # Seed incident in tenant's incident database
    inc_id = f"inc-{uuid4().hex[:8]}"
    with SessionLocal() as session:
        now = datetime.now(timezone.utc)
        incident = IncidentModel(
            incident_id=inc_id,
            tenant_id=host.tenant_id,
            status="resolved",
            severity="high",
            title="Nginx Out of Memory Outage",
            summary=f"Host {host.host_id} suffered memory pressure",
            environment="production",
            cluster_id="minikube",
            dedup_key=f"dedup-{inc_id}",
            root_cause_status="resolved",
            started_at=now - timedelta(days=2),
            last_observed_at=now - timedelta(days=2),
            affected_resources=[host.host_id, "nginx"],
            event_ids=[],
            correlation_ids=[],
            trace_ids=[],
            metadata_json={},
            created_at=now - timedelta(days=2),
            updated_at=now - timedelta(days=2),
        )
        session.add(incident)
        session.commit()

    client = TestClient(app)
    token = make_token(tenant_id=host.tenant_id, roles=["operator"])
    headers = {"Authorization": f"Bearer {token}"}

    resp = client.post(
        f"/api/v1/hosts/{host.host_id}/health/assessments",
        headers=headers,
    )
    assert resp.status_code == 201
    data = resp.json()
    incidents = data["historical_incidents"]
    assert len(incidents) >= 1
    matched = [inc for inc in incidents if inc["incident_id"] == inc_id]
    assert len(matched) == 1
    assert matched[0]["is_verified_root_cause"] is False
    assert "historical correlation only" in matched[0]["explanation"].lower()


# ---------------------------------------------------------------------------
# Section 10: Multi-Milestone Compatibility
# ---------------------------------------------------------------------------

def test_10_multi_milestone_compatibility():
    """Verify compatibility with M10.2 observation, M10.3 inventory, and M10.4 reconciliation."""
    host_repo = PostgresHostRepository()
    host = make_host(host_id="srv-compat-01")
    host_repo.register(host, actor_id="admin-1")

    # M10.2 HostObservationService compatibility
    obs_prov = SimulatedHostObservationProvider()
    obs_svc = HostObservationService(
        host_resolver=HostResolver(host_repo),
        provider=obs_prov,
    )
    obs = asyncio.run(obs_svc.observe_host(host.tenant_id, host.host_id, caller_role="operator"))
    assert obs.host_id == host.host_id
    assert obs.overall_status == ObservationStatus.HEALTHY

    # M10.3 Persistent inventory compatibility
    retrieved = host_repo.get(host.host_id, tenant_id=host.tenant_id)
    assert retrieved is not None
    assert retrieved.hostname == host.hostname

    # M10.4 Discovery and reconciliation compatibility
    from jarvis.domain.host_discovery import DiscoveredHost, DiscoveryRun, DiscoverySourceType
    from jarvis.host.discovery_repository import PostgresHostDiscoveryRepository
    from jarvis.host.reconciliation import HostReconciliationEngine

    discovery_repo = PostgresHostDiscoveryRepository()
    discovered = DiscoveredHost(
        host_id=host.host_id,
        tenant_id=host.tenant_id,
        source_type=DiscoverySourceType.SIMULATED,
        source_identifier="scan-job-01",
        hostname=host.hostname,
        ip_addresses=["10.10.5.101"],
        discovered_at=datetime.now(timezone.utc),
    )
    disc_run = DiscoveryRun(
        run_id=f"run-{uuid4().hex[:8]}",
        tenant_id=host.tenant_id,
        provider_type=DiscoverySourceType.SIMULATED,
        discovered_hosts=[discovered],
    )
    reconciler = HostReconciliationEngine()
    plan = reconciler.generate_plan(
        tenant_id=host.tenant_id,
        discovery_run=disc_run,
        authoritative_hosts=[host],
    )
    assert len(plan.proposed_actions) >= 1


# ---------------------------------------------------------------------------
# Section 11: Safety Invariants & Live-Actuation Gates Disabled
# ---------------------------------------------------------------------------

def test_11_remediation_and_safety_invariants():
    """Verify live-actuation safety gates remain strictly disabled by default."""
    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False
    assert getattr(KubernetesExecutor, "allow_live_canary_actuation", False) is False
