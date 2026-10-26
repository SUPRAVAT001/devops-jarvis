"""
M10.4 Integration Test Suite: Governed Host Discovery and Inventory Reconciliation.

Validates durable PostgreSQL persistence, tenant isolation, role authorization,
concurrency control, idempotent reconciliation, and safety invariants across 15 scenarios:
1. Trigger bounded discovery scan and retrieve run by ID from PostgreSQL.
2. List discovery runs scoped strictly to authenticated tenant.
3. Cross-tenant isolation on discovery runs (Tenant B rejected with 404).
4. Client-supplied tenant spoofing prevented (JWT context takes precedence).
5. Role authorization on discovery & reconciliation endpoints (viewer rejected with 403, unauthenticated with 401).
6. Generate advisory reconciliation plan comparing discovered hosts to PostgreSQL inventory.
7. Retrieve and list reconciliation plans scoped to tenant.
8. Cross-tenant isolation on reconciliation plans (Tenant B rejected with 404).
9. Apply approved reconciliation plan to PostgreSQL inventory with audit attribution.
10. Optimistic concurrency conflict in PostgreSQL inventory handled safely.
11. Idempotent repeated reconciliation in PostgreSQL inventory.
12. Missing source records do not decommission or delete PostgreSQL hosts.
13. Database outage fail-closed behavior.
14. Protected inventory fields (tenant_id, environment, lifecycle) inviolable in PostgreSQL.
15. Safety invariants: live actuation gates remain default-deny.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import jwt
import pytest
from sqlalchemy import text
from starlette.testclient import TestClient

from jarvis.api.app import app
from jarvis.api.auth import get_jwt_secret
from jarvis.api.dependencies import (
    get_host_discovery_repository,
    get_host_discovery_service,
    get_host_repository,
    reset_host_dependencies,
)
from jarvis.db.session import SessionLocal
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
from jarvis.domain.host_discovery import (
    DiscoveredHost,
    DiscoveryOptions,
    DiscoveryRun,
    DiscoveryRunStatus,
    HostReconciliationPlan,
    ReconciliationActionItem,
    ReconciliationActionType,
    ReconciliationPlanStatus,
)
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.host.discovery import SimulatedHostDiscoveryProvider
from jarvis.host.discovery_repository import (
    DiscoveryStorageUnavailableError,
    PostgresHostDiscoveryRepository,
)
from jarvis.host.postgres_repository import PostgresHostRepository
from jarvis.host.pre_dispatch import PreDispatchContractRequest


# ---------------------------------------------------------------------------
# Fixtures & Helpers
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def clean_database():
    """Ensure persistence tables are clean before and after each test."""
    reset_host_dependencies()
    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE host_discovery_runs, host_reconciliation_plans, "
                "host_state_transitions, hosts CASCADE"
            )
        )
        session.commit()
    yield
    reset_host_dependencies()
    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE host_discovery_runs, host_reconciliation_plans, "
                "host_state_transitions, hosts CASCADE"
            )
        )
        session.commit()


def make_token(
    tenant_id: str = "tenant-disc-01",
    user_id: str = "operator-1",
    roles: list[str] | None = None,
) -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": roles or ["operator"]},
        get_jwt_secret(),
        algorithm="HS256",
    )


def auth_header(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def make_host(
    host_id: str = "srv-web-01",
    tenant_id: str = "tenant-disc-01",
    hostname: str = "srv-web-01.prod.internal",
    environment: str = "production",
    ip_addresses: list[str] | None = None,
    inventory_version: int = 1,
) -> Host:
    return Host(
        host_id=host_id,
        tenant_id=tenant_id,
        hostname=hostname,
        fqdn=hostname,
        ip_addresses=ip_addresses or ["10.0.1.10", "172.16.1.10"],
        platform=HostPlatform(
            os_family="linux",
            os_version="Ubuntu 22.04 LTS",
            architecture="x86_64",
        ),
        environment=environment,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.AUTHORITATIVE_REGISTRY,
            confidence="HIGH",
        ),
        lifecycle_status=HostLifecycleStatus.ACTIVE,
        availability_status=HostAvailabilityStatus.ONLINE,
        capabilities=HostCapabilities(
            supervisor_type=SupervisorType.SYSTEMD,
            supports_rollback=True,
            supports_status=True,
        ),
        enabled=True,
        inventory_version=inventory_version,
    )


# ---------------------------------------------------------------------------
# Integration Tests
# ---------------------------------------------------------------------------

def test_01_trigger_bounded_discovery_scan_and_get_run():
    """1. Trigger bounded discovery scan and retrieve run from PostgreSQL."""
    client = TestClient(app)
    tenant_id = "tenant-disc-01"
    token = make_token(tenant_id=tenant_id, roles=["operator"])

    resp = client.post(
        "/api/v1/hosts/discovery/scan",
        json={"provider_type": "simulated", "limit": 10, "timeout_seconds": 15.0},
        headers=auth_header(token),
    )
    assert resp.status_code == 201
    run_data = resp.json()

    run_id = run_data["run_id"]
    assert run_id.startswith("disc-")
    assert run_data["tenant_id"] == tenant_id
    assert run_data["status"] == "COMPLETED"
    assert run_data["total_discovered"] >= 3
    assert len(run_data["discovered_hosts"]) >= 3

    # Retrieve from PostgreSQL by ID
    get_resp = client.get(
        f"/api/v1/hosts/discovery/runs/{run_id}",
        headers=auth_header(token),
    )
    assert get_resp.status_code == 200
    retrieved = get_resp.json()
    assert retrieved["run_id"] == run_id
    assert retrieved["total_discovered"] == run_data["total_discovered"]


def test_02_list_discovery_runs_scoped_to_tenant():
    """2. List discovery runs returns only runs for authenticated tenant."""
    client = TestClient(app)
    tenant_id = "tenant-disc-02"
    token = make_token(tenant_id=tenant_id)

    # Trigger 2 runs
    client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token))
    client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token))

    list_resp = client.get("/api/v1/hosts/discovery/runs", headers=auth_header(token))
    assert list_resp.status_code == 200
    items = list_resp.json()["items"]
    assert len(items) >= 2
    assert all(i["tenant_id"] == tenant_id for i in items)


def test_03_cross_tenant_isolation_on_discovery_runs():
    """3. Cross-tenant lookup of discovery runs returns 404."""
    client = TestClient(app)
    token_a = make_token(tenant_id="tenant-alpha")
    token_b = make_token(tenant_id="tenant-beta")

    # Tenant Alpha triggers scan
    resp = client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token_a))
    run_id = resp.json()["run_id"]

    # Tenant Beta attempts to access Tenant Alpha's run
    resp_b = client.get(f"/api/v1/hosts/discovery/runs/{run_id}", headers=auth_header(token_b))
    assert resp_b.status_code == 404
    assert f"Discovery run '{run_id}' not found for tenant 'tenant-beta'" in resp_b.json()["detail"]

    # Tenant Beta listing returns 0 runs
    list_b = client.get("/api/v1/hosts/discovery/runs", headers=auth_header(token_b))
    assert list_b.status_code == 200
    assert len(list_b.json()["items"]) == 0


def test_04_client_supplied_tenant_spoofing_prevented():
    """4. Client cannot spoof tenant identity via headers or payload."""
    client = TestClient(app)
    # Token asserts tenant-real
    token = make_token(tenant_id="tenant-real", user_id="user-1")

    # Request asserts tenant-attacker in body or headers
    resp = client.post(
        "/api/v1/hosts/discovery/scan",
        json={"provider_type": "simulated", "tenant_id": "tenant-attacker"},
        headers={**auth_header(token), "X-Tenant-ID": "tenant-attacker"},
    )
    assert resp.status_code == 201
    run_data = resp.json()

    # The run MUST belong strictly to tenant-real
    assert run_data["tenant_id"] == "tenant-real"


def test_05_role_authorization_on_discovery_endpoints():
    """5. Role authorization enforces read-only / unauthenticated boundaries."""
    client = TestClient(app)
    token_viewer = make_token(tenant_id="tenant-disc-05", roles=["viewer"])

    # Viewer role cannot trigger scans
    resp_scan = client.post(
        "/api/v1/hosts/discovery/scan",
        json={"provider_type": "simulated"},
        headers=auth_header(token_viewer),
    )
    assert resp_scan.status_code == 403

    # Viewer role cannot generate plans
    resp_plan = client.post(
        "/api/v1/hosts/reconciliation/plans",
        json={"run_id": "disc-dummy"},
        headers=auth_header(token_viewer),
    )
    assert resp_plan.status_code == 403

    # Viewer role cannot apply plans
    resp_apply = client.post(
        "/api/v1/hosts/reconciliation/plans/recplan-dummy/apply",
        json={},
        headers=auth_header(token_viewer),
    )
    assert resp_apply.status_code == 403

    # Unauthenticated request rejected
    resp_unauth = client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"})
    assert resp_unauth.status_code == 401


def test_06_generate_advisory_reconciliation_plan_with_postgres_inventory():
    """6. Generate advisory plan comparing discovery sweep against PostgreSQL inventory."""
    client = TestClient(app)
    tenant_id = "tenant-disc-06"
    token = make_token(tenant_id=tenant_id, roles=["operator"])
    host_repo = PostgresHostRepository()

    # Pre-register srv-web-01 in PostgreSQL authoritative inventory
    host_repo.register(make_host(host_id="srv-web-01", tenant_id=tenant_id), actor_id="admin-06")

    # Trigger discovery sweep (simulated returns srv-web-01, srv-app-01, srv-db-01)
    run_resp = client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token))
    run_id = run_resp.json()["run_id"]

    # Generate advisory reconciliation plan
    plan_resp = client.post(
        "/api/v1/hosts/reconciliation/plans",
        json={"run_id": run_id, "ignore_missing_when_filtered": True},
        headers=auth_header(token),
    )
    assert plan_resp.status_code == 201
    plan = plan_resp.json()

    assert plan["plan_id"].startswith("recplan-")
    assert plan["tenant_id"] == tenant_id
    assert plan["run_id"] == run_id
    assert plan["status"] == "PROPOSED"

    # srv-web-01 matches identically -> NO_CHANGE
    # srv-app-01 and srv-db-01 are absent -> REGISTER_CANDIDATE
    summary = plan["summary"]
    assert summary["register_candidate"] == 2
    assert summary.get("no_change", 0) + summary.get("unchanged", 0) >= 1

    # Authoritative inventory in PostgreSQL remains UNTOUCHED
    all_hosts = host_repo.list_for_tenant(tenant_id)
    assert len(all_hosts) == 1
    assert all_hosts[0].host_id == "srv-web-01"


def test_07_get_and_list_reconciliation_plans():
    """7. Retrieve and list reconciliation plans for tenant."""
    client = TestClient(app)
    tenant_id = "tenant-disc-07"
    token = make_token(tenant_id=tenant_id)

    run_resp = client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token))
    run_id = run_resp.json()["run_id"]

    plan_resp = client.post("/api/v1/hosts/reconciliation/plans", json={"run_id": run_id}, headers=auth_header(token))
    plan_id = plan_resp.json()["plan_id"]

    # Get by ID
    get_resp = client.get(f"/api/v1/hosts/reconciliation/plans/{plan_id}", headers=auth_header(token))
    assert get_resp.status_code == 200
    assert get_resp.json()["plan_id"] == plan_id

    # List plans
    list_resp = client.get("/api/v1/hosts/reconciliation/plans", headers=auth_header(token))
    assert list_resp.status_code == 200
    assert len(list_resp.json()["items"]) >= 1


def test_08_cross_tenant_reconciliation_plan_isolation():
    """8. Cross-tenant inspection and application of reconciliation plans rejected."""
    client = TestClient(app)
    token_a = make_token(tenant_id="tenant-plan-a")
    token_b = make_token(tenant_id="tenant-plan-b")

    run_resp = client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token_a))
    run_id = run_resp.json()["run_id"]

    plan_resp = client.post("/api/v1/hosts/reconciliation/plans", json={"run_id": run_id}, headers=auth_header(token_a))
    plan_id = plan_resp.json()["plan_id"]

    # Tenant B tries to get Tenant A's plan
    resp_get_b = client.get(f"/api/v1/hosts/reconciliation/plans/{plan_id}", headers=auth_header(token_b))
    assert resp_get_b.status_code == 404

    # Tenant B tries to apply Tenant A's plan
    resp_apply_b = client.post(f"/api/v1/hosts/reconciliation/plans/{plan_id}/apply", json={}, headers=auth_header(token_b))
    assert resp_apply_b.status_code == 404


def test_09_apply_reconciliation_plan_to_postgres_inventory():
    """9. Explicitly authorized operator applies approved plan into PostgreSQL inventory."""
    client = TestClient(app)
    tenant_id = "tenant-disc-09"
    token = make_token(tenant_id=tenant_id, user_id="operator-lead", roles=["operator"])
    host_repo = PostgresHostRepository()

    # Pre-register srv-web-01
    host_repo.register(make_host(host_id="srv-web-01", tenant_id=tenant_id), actor_id="admin-09")

    # Trigger scan & generate plan
    run_resp = client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token))
    run_id = run_resp.json()["run_id"]
    plan_resp = client.post("/api/v1/hosts/reconciliation/plans", json={"run_id": run_id}, headers=auth_header(token))
    plan_id = plan_resp.json()["plan_id"]

    # Apply plan
    apply_resp = client.post(
        f"/api/v1/hosts/reconciliation/plans/{plan_id}/apply",
        json={},
        headers=auth_header(token),
    )
    assert apply_resp.status_code == 200
    applied_plan = apply_resp.json()
    assert applied_plan["status"] == "APPLIED"
    assert applied_plan["applied_by"] == "operator-lead"
    assert applied_plan["applied_at"] is not None

    # Verify PostgreSQL hosts inventory now contains the registered candidates
    all_hosts = host_repo.list_for_tenant(tenant_id)
    host_ids = {h.host_id for h in all_hosts}
    assert "srv-web-01" in host_ids
    assert "srv-app-01" in host_ids
    assert "srv-db-01" in host_ids


def test_10_optimistic_concurrency_conflict_in_postgres():
    """10. Optimistic concurrency conflict in PostgreSQL detected and rejected safely."""
    client = TestClient(app)
    tenant_id = "tenant-disc-10"
    token = make_token(tenant_id=tenant_id, roles=["operator"])
    host_repo = PostgresHostRepository()

    # Register host in PostgreSQL (version 1)
    host_repo.register(make_host(host_id="srv-web-01", tenant_id=tenant_id), actor_id="admin-10")

    # Discovery provider with updated IP for srv-web-01
    service = get_host_discovery_service()
    sim_provider = service.get_provider("simulated")
    sim_provider.add_discovered_host(
        tenant_id,
        DiscoveredHost(
            host_id="srv-web-01",
            hostname="srv-web-01.prod.internal",
            ip_addresses=["10.0.1.10", "10.0.1.99"],
            environment="production",
        ),
    )

    run_resp = client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token))
    run_id = run_resp.json()["run_id"]
    plan_resp = client.post("/api/v1/hosts/reconciliation/plans", json={"run_id": run_id}, headers=auth_header(token))
    plan_id = plan_resp.json()["plan_id"]

    # Intervening update directly in PostgreSQL bumps version to 2
    existing = host_repo.get("srv-web-01", tenant_id=tenant_id)
    host_repo.update(existing.model_copy(update={"ip_addresses": ["10.0.1.55"]}), expected_version=1, actor_id="concurrent-admin")
    assert host_repo.get("srv-web-01", tenant_id=tenant_id).inventory_version == 2

    # Applying the plan expecting version 1 fails safely
    apply_resp = client.post(f"/api/v1/hosts/reconciliation/plans/{plan_id}/apply", json={}, headers=auth_header(token))
    assert apply_resp.status_code == 200
    res = apply_resp.json()
    assert res["status"] in ("FAILED", "PARTIALLY_APPLIED")
    assert any(e.get("status") == "CONFLICT" for e in res["execution_results"])

    # Verify inventory was NOT overwritten with stale plan IP
    stored = host_repo.get("srv-web-01", tenant_id=tenant_id)
    assert stored.inventory_version == 2
    assert stored.ip_addresses == ["10.0.1.55"]


def test_11_idempotent_repeated_reconciliation_in_postgres():
    """11. Repeated reconciliation against identical PostgreSQL inventory is idempotent."""
    client = TestClient(app)
    tenant_id = "tenant-disc-11"
    token = make_token(tenant_id=tenant_id, roles=["operator"])

    # Run 1: Discovery & Apply
    run1 = client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token)).json()
    plan1 = client.post("/api/v1/hosts/reconciliation/plans", json={"run_id": run1["run_id"]}, headers=auth_header(token)).json()
    client.post(f"/api/v1/hosts/reconciliation/plans/{plan1['plan_id']}/apply", json={}, headers=auth_header(token))

    # Run 2: Exact same discovery sweep
    run2 = client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token)).json()
    plan2 = client.post("/api/v1/hosts/reconciliation/plans", json={"run_id": run2["run_id"]}, headers=auth_header(token)).json()

    # Plan 2 must propose 0 register candidates and 0 conflicts
    assert plan2["summary"]["register_candidate"] == 0
    assert plan2["summary"]["identity_conflict"] == 0
    assert plan2["summary"].get("no_change", 0) + plan2["summary"].get("unchanged", 0) >= 3


def test_12_missing_records_not_decommissioning_postgres_hosts():
    """12. Authoritative host missing from discovery response is NEVER deleted or decommissioned."""
    client = TestClient(app)
    tenant_id = "tenant-disc-12"
    token = make_token(tenant_id=tenant_id, roles=["operator"])
    host_repo = PostgresHostRepository()

    # Register host in PostgreSQL
    host_repo.register(make_host(host_id="srv-live-01", tenant_id=tenant_id), actor_id="admin-12")

    # Empty discovery sweep
    service = get_host_discovery_service()
    sim_provider = service.get_provider("simulated")
    sim_provider.clear_discovered_hosts(tenant_id)
    sim_provider.add_discovered_host(tenant_id, DiscoveredHost(host_id="other-srv-01", hostname="other.corp.local"))

    run_resp = client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token))
    plan_resp = client.post("/api/v1/hosts/reconciliation/plans", json={"run_id": run_resp.json()["run_id"], "ignore_missing_when_filtered": False}, headers=auth_header(token))
    plan = plan_resp.json()

    # srv-live-01 is classified UNOBSERVED_IN_SOURCE
    unobserved = [a for a in plan["proposed_actions"] if a["action_type"] == "UNOBSERVED_IN_SOURCE"]
    assert len(unobserved) >= 1
    assert any(a["host_id"] == "srv-live-01" for a in unobserved)

    # Applying the plan
    client.post(f"/api/v1/hosts/reconciliation/plans/{plan['plan_id']}/apply", json={}, headers=auth_header(token))

    # In PostgreSQL, srv-live-01 still exists and remains ACTIVE
    stored = host_repo.get("srv-live-01", tenant_id=tenant_id)
    assert stored is not None
    assert stored.lifecycle_status == HostLifecycleStatus.ACTIVE


def test_13_database_outage_fail_closed_behavior():
    """13. Database outage causes discovery repository to fail closed."""
    repo = PostgresHostDiscoveryRepository()
    repo.set_backend_available(False)

    async def _check():
        with pytest.raises(DiscoveryStorageUnavailableError):
            await repo.get_discovery_run("tenant-outage", "disc-dummy")

        with pytest.raises(DiscoveryStorageUnavailableError):
            await repo.save_discovery_run(
                DiscoveryRun(run_id="disc-outage", tenant_id="tenant-outage", provider_type="simulated")
            )

    asyncio.run(_check())


def test_14_protected_inventory_fields_inviolable():
    """14. Tenant ID, environment, and lifecycle status are never overwritten by discovery metadata."""
    client = TestClient(app)
    tenant_id = "tenant-disc-14"
    token = make_token(tenant_id=tenant_id, roles=["operator"])
    host_repo = PostgresHostRepository()

    # Register host with production environment
    host_repo.register(
        make_host(host_id="srv-guard-01", tenant_id=tenant_id, environment="production"),
        actor_id="admin-14",
    )

    # Discovery sweep observes staging environment (environment conflict)
    service = get_host_discovery_service()
    sim_provider = service.get_provider("simulated")
    sim_provider.clear_discovered_hosts(tenant_id)
    sim_provider.add_discovered_host(
        tenant_id,
        DiscoveredHost(
            host_id="srv-guard-01",
            hostname="srv-web-01.prod.internal",
            environment="staging",
        ),
    )

    run_resp = client.post("/api/v1/hosts/discovery/scan", json={"provider_type": "simulated"}, headers=auth_header(token))
    plan_resp = client.post("/api/v1/hosts/reconciliation/plans", json={"run_id": run_resp.json()["run_id"]}, headers=auth_header(token))
    plan = plan_resp.json()

    # Plan flags this as IDENTITY_CONFLICT
    assert plan["summary"]["identity_conflict"] == 1
    conflict_item = plan["proposed_actions"][0]
    assert conflict_item["action_type"] == "IDENTITY_CONFLICT"

    # Applying the plan skips conflict item
    client.post(f"/api/v1/hosts/reconciliation/plans/{plan['plan_id']}/apply", json={}, headers=auth_header(token))

    # PostgreSQL environment remains production
    stored = host_repo.get("srv-guard-01", tenant_id=tenant_id)
    assert stored.environment == "production"


def test_15_safety_invariants_preserved():
    """15. Non-negotiable safety invariants: live actuation gates remain disabled by default."""
    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False
    assert getattr(KubernetesExecutor, "allow_live_canary_actuation", False) is False
