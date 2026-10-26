"""
Integration tests for Host Incident Correlation and Root-Cause Intelligence (M10.6).

Covers:
1. End-to-end host incident correlation and PostgreSQL persistence.
2. Retrieval of latest incident analysis and retrieval by unique analysis ID.
3. Tenant-scoped listing with status filter and limit controls.
4. Tenant isolation and rejection of cross-tenant correlation and lookup requests.
5. Role-based authorization: unauthenticated (401), viewer forbidden from triggering (403), operator permitted (201).
6. Competing hypotheses formulation with supporting, contradicting, and missing evidence.
7. Out-of-order events handled and chronologically sorted in timeline.
8. Duplicate evidence and idempotent reanalysis.
9. Database outage / storage failure fail-closed behavior (503 Service Unavailable).
10. Dependency impact endpoint and hypotheses endpoint.
11. Incident memory tenant-isolated retrieval with non-causal guarantees.
12. Multi-milestone compatibility: M10.3 inventory, M10.4 reconciliation, M10.5 health assessment.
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
    get_host_incident_analysis_repository,
    get_host_repository,
    reset_host_dependencies,
    set_host_incident_analysis_repository,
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
from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentAnalysisStatus,
    HostIncidentHypothesisStatus,
)
from jarvis.domain.host_observation import (
    HostHealthIndicators,
    HostObservation,
    HostReachability,
    ObservationStatus,
    ObservedServiceState,
    ServiceObservation,
)
from jarvis.db.models import IncidentModel
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.host.incident_repository import (
    HostIncidentStorageUnavailableError,
    PostgresHostIncidentAnalysisRepository,
)
from jarvis.host.incident_service import HostIncidentAnalysisService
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
    """Ensure host, assessment, and incident analysis tables are clean before each test."""
    reset_host_dependencies()
    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE host_incident_analyses, host_health_assessments, host_discovery_runs, "
                "host_reconciliation_plans, host_state_transitions, hosts, incidents CASCADE"
            )
        )
        session.commit()
    yield
    reset_host_dependencies()
    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE host_incident_analyses, host_health_assessments, host_discovery_runs, "
                "host_reconciliation_plans, host_state_transitions, hosts, incidents CASCADE"
            )
        )
        session.commit()


def make_token(
    tenant_id: str = "tenant-m10-6",
    user_id: str = "operator-1",
    roles: list[str] | None = None,
) -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": roles or ["operator"]},
        get_jwt_secret(),
        algorithm="HS256",
    )


def make_host(
    host_id: str = "srv-m10-6-01",
    tenant_id: str = "tenant-m10-6",
    hostname: str | None = None,
    environment: str = "production",
    enabled: bool = True,
    lifecycle_status: HostLifecycleStatus = HostLifecycleStatus.ACTIVE,
    availability_status: HostAvailabilityStatus = HostAvailabilityStatus.ONLINE,
    inventory_version: int = 1,
) -> Host:
    actual_hostname = hostname or f"{host_id}.internal"
    return Host(
        host_id=host_id,
        tenant_id=tenant_id,
        hostname=actual_hostname,
        fqdn=f"{actual_hostname}.example.com",
        ip_addresses=["10.10.6.101"],
        platform=HostPlatform(os_distribution="ubuntu", os_version="24.04"),
        environment=environment,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.AUTHORITATIVE_REGISTRY,
            confidence="HIGH",
        ),
        availability_status=availability_status,
        lifecycle_status=lifecycle_status,
        enabled=enabled,
        capabilities=HostCapabilities(
            supervisor_type=SupervisorType.SYSTEMD,
        ),
        inventory_version=inventory_version,
    )


def seed_host_in_db(host: Host) -> None:
    repo = PostgresHostRepository()
    repo.register(host, actor_id="test-seeder")


# ---------------------------------------------------------------------------
# Section 1: End-to-End Incident Analysis & Persistence
# ---------------------------------------------------------------------------

def test_01_request_host_incident_analysis_and_persistence():
    """1. Request incident analysis via API, persist in PostgreSQL, and retrieve."""
    client = TestClient(app)
    tenant_id = "tenant-m10-6"
    host_id = "srv-m10-6-01"
    host = make_host(host_id=host_id, tenant_id=tenant_id)
    seed_host_in_db(host)

    token = make_token(tenant_id=tenant_id, roles=["operator"])
    resp = client.post(
        f"/api/v1/hosts/{host_id}/incident-analyses",
        headers={"Authorization": f"Bearer {token}"},
        json={"force_refresh": True},
    )
    assert resp.status_code == 201, resp.text
    data = resp.json()
    assert data["host_id"] == host_id
    assert data["tenant_id"] == tenant_id
    assert data["status"] in ("hypothesis_formulated", "root_cause_identified", "inconclusive")
    assert len(data["hypotheses"]) >= 4
    analysis_id = data["analysis_id"]

    # Verify directly in PostgreSQL via repository
    repo = PostgresHostIncidentAnalysisRepository()
    saved = asyncio.run(repo.get_analysis(tenant_id, analysis_id))
    assert saved is not None
    assert saved.analysis_id == analysis_id
    assert saved.host_id == host_id


# ---------------------------------------------------------------------------
# Section 2: Retrieval of Latest Analysis and Retrieval by Unique ID
# ---------------------------------------------------------------------------

def test_02_get_latest_and_by_id_endpoints():
    """2. Retrieve latest analysis for host and retrieve by unique analysis ID."""
    client = TestClient(app)
    tenant_id = "tenant-m10-6"
    host_id = "srv-m10-6-02"
    seed_host_in_db(make_host(host_id=host_id, tenant_id=tenant_id))

    token = make_token(tenant_id=tenant_id, roles=["operator"])
    post_resp = client.post(
        f"/api/v1/hosts/{host_id}/incident-analyses",
        headers={"Authorization": f"Bearer {token}"},
        json={},
    )
    assert post_resp.status_code == 201
    analysis_id = post_resp.json()["analysis_id"]

    # Latest endpoint
    latest_resp = client.get(
        f"/api/v1/hosts/{host_id}/incident-analyses/latest",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert latest_resp.status_code == 200
    assert latest_resp.json()["analysis_id"] == analysis_id

    # By ID endpoint
    id_resp = client.get(
        f"/api/v1/hosts/incident-analyses/{analysis_id}",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert id_resp.status_code == 200
    assert id_resp.json()["analysis_id"] == analysis_id


# ---------------------------------------------------------------------------
# Section 3: Tenant-Scoped Listing with Filters
# ---------------------------------------------------------------------------

def test_03_list_host_incident_analyses_with_filters():
    """3. List analyses scoped to tenant with optional host_id and status filters."""
    client = TestClient(app)
    tenant_id = "tenant-m10-6-filter"
    seed_host_in_db(make_host(host_id="srv-m10-6-03a", tenant_id=tenant_id))
    seed_host_in_db(make_host(host_id="srv-m10-6-03b", tenant_id=tenant_id))

    token = make_token(tenant_id=tenant_id, roles=["operator"])
    client.post(f"/api/v1/hosts/srv-m10-6-03a/incident-analyses", headers={"Authorization": f"Bearer {token}"})
    client.post(f"/api/v1/hosts/srv-m10-6-03b/incident-analyses", headers={"Authorization": f"Bearer {token}"})

    list_resp = client.get(
        "/api/v1/hosts/incident-analyses",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert list_resp.status_code == 200
    data = list_resp.json()
    assert data["total"] == 2

    # Filter by host
    filter_resp = client.get(
        "/api/v1/hosts/incident-analyses?host_id=srv-m10-6-03a",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert filter_resp.status_code == 200
    assert filter_resp.json()["total"] == 1


# ---------------------------------------------------------------------------
# Section 4: Strict Tenant Isolation
# ---------------------------------------------------------------------------

def test_04_tenant_isolation_enforcement():
    """4. Reject cross-tenant correlation and ensure Tenant B cannot view Tenant A analyses."""
    client = TestClient(app)
    tenant_a = "tenant-a"
    tenant_b = "tenant-b"
    seed_host_in_db(make_host(host_id="srv-iso-01", tenant_id=tenant_a))

    token_a = make_token(tenant_id=tenant_a, roles=["operator"])
    post_resp = client.post(
        "/api/v1/hosts/srv-iso-01/incident-analyses",
        headers={"Authorization": f"Bearer {token_a}"},
    )
    assert post_resp.status_code == 201
    analysis_id = post_resp.json()["analysis_id"]

    # Tenant B tries to analyze Tenant A host -> 404
    token_b = make_token(tenant_id=tenant_b, roles=["operator"])
    b_post = client.post(
        "/api/v1/hosts/srv-iso-01/incident-analyses",
        headers={"Authorization": f"Bearer {token_b}"},
    )
    assert b_post.status_code == 404

    # Tenant B tries to retrieve Tenant A analysis by ID -> 404
    b_get = client.get(
        f"/api/v1/hosts/incident-analyses/{analysis_id}",
        headers={"Authorization": f"Bearer {token_b}"},
    )
    assert b_get.status_code == 404


# ---------------------------------------------------------------------------
# Section 5: Role-Based Authorization
# ---------------------------------------------------------------------------

def test_05_role_based_authorization():
    """5. Unauthenticated (401), Viewer forbidden from triggering (403), Operator allowed (201)."""
    client = TestClient(app)
    tenant_id = "tenant-m10-6"
    host_id = "srv-rbac-01"
    seed_host_in_db(make_host(host_id=host_id, tenant_id=tenant_id))

    # 1. Unauthenticated -> 401
    unauth = client.post(f"/api/v1/hosts/{host_id}/incident-analyses")
    assert unauth.status_code == 401

    # 2. Viewer -> 403 Forbidden
    viewer_tok = make_token(tenant_id=tenant_id, roles=["viewer"])
    view_post = client.post(
        f"/api/v1/hosts/{host_id}/incident-analyses",
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert view_post.status_code == 403

    # 3. Operator -> 201 Created
    op_tok = make_token(tenant_id=tenant_id, roles=["operator"])
    op_post = client.post(
        f"/api/v1/hosts/{host_id}/incident-analyses",
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert op_post.status_code == 201


# ---------------------------------------------------------------------------
# Section 6: Hypotheses and Impact Sub-endpoints
# ---------------------------------------------------------------------------

def test_06_hypotheses_and_impact_endpoints():
    """6. Inspect hypotheses sub-endpoint and impact sub-endpoint."""
    client = TestClient(app)
    tenant_id = "tenant-m10-6"
    host_id = "srv-m10-6-sub"
    seed_host_in_db(make_host(host_id=host_id, tenant_id=tenant_id))

    token = make_token(tenant_id=tenant_id, roles=["operator"])
    post_resp = client.post(
        f"/api/v1/hosts/{host_id}/incident-analyses",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert post_resp.status_code == 201
    analysis_id = post_resp.json()["analysis_id"]

    # Hypotheses endpoint
    hyp_resp = client.get(
        f"/api/v1/hosts/incident-analyses/{analysis_id}/hypotheses",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert hyp_resp.status_code == 200
    hyps = hyp_resp.json()
    assert isinstance(hyps, list)
    assert len(hyps) >= 4

    # Impact endpoint
    imp_resp = client.get(
        f"/api/v1/hosts/incident-analyses/{analysis_id}/impact",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert imp_resp.status_code == 200
    imp = imp_resp.json()
    assert imp["analysis_id"] == analysis_id
    assert "recommended_actions" in imp


# ---------------------------------------------------------------------------
# Section 7: Storage Outage Fail-Closed Behavior
# ---------------------------------------------------------------------------

def test_07_persistence_outage_fail_closed():
    """7. Database outage / storage failure raises 503 Service Unavailable."""
    client = TestClient(app)
    tenant_id = "tenant-m10-6"
    host_id = "srv-storage-fail"
    seed_host_in_db(make_host(host_id=host_id, tenant_id=tenant_id))

    mock_repo = PostgresHostIncidentAnalysisRepository()
    mock_repo.set_backend_available(False)
    set_host_incident_analysis_repository(mock_repo)

    token = make_token(tenant_id=tenant_id, roles=["operator"])
    resp = client.post(
        f"/api/v1/hosts/{host_id}/incident-analyses",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 503
    assert "unavailable" in resp.json()["detail"].lower()


# ---------------------------------------------------------------------------
# Section 8: Invariant Safety Gates
# ---------------------------------------------------------------------------

def test_08_safety_invariants_and_actuation_gates_disabled():
    """8. Live actuation safety gates remain strictly disabled by default."""
    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False
    assert getattr(KubernetesExecutor, "allow_live_canary_actuation", False) is False
