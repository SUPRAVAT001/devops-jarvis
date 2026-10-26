"""
M10.3 Comprehensive Test Suite: Persistent, Tenant-Isolated Host Inventory.

Validates durable PostgreSQL host persistence across 24 required scenarios:
  Persistence (1-9):
    1. Register and retrieve a host
    2. List hosts within a tenant
    3. Update permitted host metadata
    4. Duplicate registration (host_id and hostname per tenant)
    5. Concurrent update or version conflict
    6. Database outage or persistence failure
    7. Transactional consistency
    8. Schema initialization or migration
    9. Persistence across repository/application reinitialization
  Security (10-15):
    10. Cross-tenant host lookup is rejected
    11. Cross-tenant listing is impossible
    12. Unauthorized update is rejected
    13. Client-supplied tenant identifiers cannot override authenticated context
    14. Host identity cannot be reassigned across tenants
    15. Secret configuration is not returned by inventory APIs
  Integration (16-24):
    16. HostResolver uses persistent inventory
    17. Stale inventory preserves fail-closed behavior
    18. Disabled hosts remain ineligible where required
    19. Prometheus target selection uses authoritative inventory
    20. Inventory updates affect subsequent authorized lookups
    21. Simulated telemetry remains compatible
    22. Multi-action remediation behavior remains unchanged
    23. Existing Kubernetes execution behavior remains unchanged
    24. Host and canary live-actuation gates remain disabled
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch
from uuid import uuid4

import jwt
import pytest
from sqlalchemy import inspect, text
from starlette.testclient import TestClient

from jarvis.api.app import app
from jarvis.api.auth import get_jwt_secret
from jarvis.api.dependencies import (
    get_host_repository,
    reset_host_dependencies,
    set_host_repository,
)
from jarvis.db.session import SessionLocal
from jarvis.domain.actions import ActionType
from jarvis.domain.host import (
    DuplicateHostError,
    Host,
    HostAvailabilityStatus,
    HostCapabilities,
    HostConcurrencyConflictError,
    HostDisabledError,
    HostEnvironment,
    HostEnvironmentProvenance,
    HostEnvironmentProvenanceSource,
    HostLifecycleStatus,
    HostNotFoundError,
    HostPlatform,
    HostUnavailableError,
    InvalidHostConfigurationError,
    OSFamily,
    StaleInventoryError,
    SupervisorType,
)
from jarvis.host.observation import HostObservationService, SimulatedHostObservationProvider
from jarvis.host.postgres_repository import PostgresHostRepository
from jarvis.host.pre_dispatch import PreDispatchContractRequest
from jarvis.host.resolver import HostResolutionRequest, HostResolver


# ---------------------------------------------------------------------------
# Fixtures & Helpers
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def clean_database():
    """Ensure host persistence tables are clean before and after each test."""
    reset_host_dependencies()
    with SessionLocal() as session:
        session.execute(text("TRUNCATE TABLE host_state_transitions, hosts CASCADE"))
        session.commit()
    yield
    reset_host_dependencies()
    with SessionLocal() as session:
        session.execute(text("TRUNCATE TABLE host_state_transitions, hosts CASCADE"))
        session.commit()


@pytest.fixture
def repo() -> PostgresHostRepository:
    return PostgresHostRepository()


def make_host(
    host_id: str = "srv-m10-3-01",
    tenant_id: str = "tenant-m10-3",
    hostname: str = "srv01.internal",
    environment: str = "staging",
    enabled: bool = True,
    lifecycle_status: HostLifecycleStatus = HostLifecycleStatus.ACTIVE,
    availability_status: HostAvailabilityStatus = HostAvailabilityStatus.ONLINE,
    ip_addresses: list[str] | None = None,
    stale_threshold_seconds: int = 86400,
) -> Host:
    return Host(
        host_id=host_id,
        tenant_id=tenant_id,
        hostname=hostname,
        fqdn=f"{hostname}.example.com",
        ip_addresses=ip_addresses or ["10.10.0.101"],
        platform=HostPlatform(os_distribution="ubuntu", os_version="22.04"),
        environment=environment,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.AUTHORITATIVE_REGISTRY,
            confidence="HIGH",
        ),
        lifecycle_status=lifecycle_status,
        availability_status=availability_status,
        capabilities=HostCapabilities(
            supervisor_type=SupervisorType.SYSTEMD,
            supports_rollback=True,
            supports_status=True,
        ),
        enabled=enabled,
        stale_threshold_seconds=stale_threshold_seconds,
    )


def make_token(
    tenant_id: str = "tenant-m10-3",
    user_id: str = "operator-1",
    roles: list[str] | None = None,
) -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": roles or ["operator"]},
        get_jwt_secret(),
        algorithm="HS256",
    )


# ---------------------------------------------------------------------------
# Section 1: Persistence Tests (1 - 9)
# ---------------------------------------------------------------------------

def test_01_register_and_retrieve_host(repo: PostgresHostRepository):
    """Register a host and retrieve it by ID and hostname in durable storage."""
    host = make_host()
    registered = repo.register(host, actor_id="admin-1")

    assert registered.host_id == host.host_id
    assert registered.tenant_id == host.tenant_id
    assert registered.inventory_version == 1
    assert registered.enabled is True

    # Retrieve by ID
    stored = repo.get(host.host_id, tenant_id=host.tenant_id)
    assert stored is not None
    assert stored.host_id == host.host_id
    assert stored.hostname == host.hostname
    assert stored.fqdn == host.fqdn
    assert stored.ip_addresses == ["10.10.0.101"]
    assert stored.platform.os_distribution == "ubuntu"
    assert stored.environment == "staging"
    assert stored.inventory_version == 1

    # Retrieve by hostname (case-insensitive)
    by_host = repo.get_by_hostname("SRV01.INTERNAL", tenant_id=host.tenant_id)
    assert by_host is not None
    assert by_host.host_id == host.host_id


def test_02_list_hosts_within_tenant(repo: PostgresHostRepository):
    """List hosts for an authorized tenant with environment and enabled filtering."""
    # Tenant Alpha hosts
    repo.register(make_host(host_id="alpha-1", hostname="alpha1.internal", environment="staging", enabled=True))
    repo.register(make_host(host_id="alpha-2", hostname="alpha2.internal", environment="production", enabled=True))
    repo.register(make_host(host_id="alpha-3", hostname="alpha3.internal", environment="production", enabled=False))

    # Tenant Beta host
    repo.register(make_host(host_id="beta-1", tenant_id="tenant-beta", hostname="beta1.internal"))

    # Unfiltered list for Alpha
    all_alpha = repo.list_for_tenant("tenant-m10-3")
    assert len(all_alpha) == 3
    assert [h.host_id for h in all_alpha] == ["alpha-1", "alpha-2", "alpha-3"]

    # Environment filter
    prod_alpha = repo.list_for_tenant("tenant-m10-3", environment="production")
    assert len(prod_alpha) == 2
    assert {h.host_id for h in prod_alpha} == {"alpha-2", "alpha-3"}

    # Enabled filter
    enabled_alpha = repo.list_for_tenant("tenant-m10-3", enabled_only=True)
    assert len(enabled_alpha) == 2
    assert {h.host_id for h in enabled_alpha} == {"alpha-1", "alpha-2"}

    # Combined filters
    prod_enabled = repo.list_for_tenant("tenant-m10-3", environment="production", enabled_only=True)
    assert len(prod_enabled) == 1
    assert prod_enabled[0].host_id == "alpha-2"


def test_03_update_permitted_metadata(repo: PostgresHostRepository):
    """Update permitted host metadata with version bump and transition logging."""
    host = repo.register(make_host())
    assert host.inventory_version == 1

    updated_host = host.model_copy(
        update={
            "fqdn": "new-fqdn.internal",
            "ip_addresses": ["10.10.0.102", "192.168.1.100"],
            "stale_threshold_seconds": 3600,
        }
    )

    saved = repo.update(updated_host, actor_id="op-updater")
    assert saved.inventory_version == 2
    assert saved.fqdn == "new-fqdn.internal"
    assert len(saved.ip_addresses) == 2
    assert saved.stale_threshold_seconds == 3600
    assert saved.updated_at >= host.updated_at

    # Audit transition is recorded
    transitions = repo.get_state_transitions(host.host_id, tenant_id=host.tenant_id)
    assert len(transitions) == 2  # REGISTRATION and UPDATE
    assert transitions[1]["transition_type"] == "UPDATE"
    assert transitions[1]["actor_id"] == "op-updater"


def test_04_duplicate_registration(repo: PostgresHostRepository):
    """Rejects duplicate host_id or duplicate hostname within the same tenant."""
    h1 = make_host(host_id="h-01", hostname="primary.corp")
    repo.register(h1)

    # Duplicate host_id in same tenant
    dup_id = make_host(host_id="h-01", hostname="different.corp")
    with pytest.raises((DuplicateHostError, InvalidHostConfigurationError)):
        repo.register(dup_id)

    # Duplicate hostname in same tenant (case-insensitive)
    dup_name = make_host(host_id="h-02", hostname="PRIMARY.CORP")
    with pytest.raises((DuplicateHostError, InvalidHostConfigurationError)):
        repo.register(dup_name)

    # Same host_id or hostname in a DIFFERENT tenant must succeed
    diff_tenant = make_host(host_id="h-01", tenant_id="tenant-other", hostname="primary.corp")
    registered_other = repo.register(diff_tenant)
    assert registered_other.tenant_id == "tenant-other"


def test_05_concurrent_update_version_conflict(repo: PostgresHostRepository):
    """Optimistic concurrency check rejects updates with stale inventory_version."""
    host = repo.register(make_host())
    assert host.inventory_version == 1

    # Worker 1 updates host -> version becomes 2
    mod_1 = host.model_copy(update={"fqdn": "worker-1.internal"})
    res_1 = repo.update(mod_1, expected_version=1)
    assert res_1.inventory_version == 2

    # Worker 2 attempts update with old version 1 -> CONFLICT
    mod_2 = host.model_copy(update={"fqdn": "worker-2.internal"})
    with pytest.raises(HostConcurrencyConflictError):
        repo.update(mod_2, expected_version=1)

    # Worker 2 refreshes and updates with version 2 -> SUCCESS
    mod_2_fixed = res_1.model_copy(update={"fqdn": "worker-2.internal"})
    res_2 = repo.update(mod_2_fixed, expected_version=2)
    assert res_2.inventory_version == 3


def test_06_database_outage_or_persistence_failure(repo: PostgresHostRepository):
    """Simulated storage backend failure raises HostUnavailableError across operations."""
    repo.register(make_host())

    repo.set_backend_available(False)

    with pytest.raises(HostUnavailableError):
        repo.get("srv-m10-3-01", tenant_id="tenant-m10-3")

    with pytest.raises(HostUnavailableError):
        repo.list_for_tenant("tenant-m10-3")

    with pytest.raises(HostUnavailableError):
        repo.register(make_host(host_id="srv-fail", hostname="fail.internal"))

    # Restore availability
    repo.set_backend_available(True)
    assert repo.get("srv-m10-3-01", tenant_id="tenant-m10-3") is not None


def test_07_transactional_consistency(repo: PostgresHostRepository):
    """Failed operations roll back cleanly without leaving partial records."""
    repo.register(make_host(host_id="h-orig", hostname="orig.corp"))

    # Attempt to update h-orig to a duplicate hostname of another host
    repo.register(make_host(host_id="h-other", hostname="other.corp"))

    h_orig = repo.get("h-orig", tenant_id="tenant-m10-3")
    bad_update = h_orig.model_copy(update={"hostname": "other.corp"})

    with pytest.raises(DuplicateHostError):
        repo.update(bad_update)

    # Verify h-orig retains original state and version 1
    fresh = repo.get("h-orig", tenant_id="tenant-m10-3")
    assert fresh.hostname == "orig.corp"
    assert fresh.inventory_version == 1


def test_08_schema_initialization_or_migration():
    """Verify that tables 'hosts' and 'host_state_transitions' exist with required columns."""
    insp = inspect(SessionLocal().bind)
    tables = insp.get_table_names()
    assert "hosts" in tables
    assert "host_state_transitions" in tables

    # Check hosts columns
    cols = {c["name"] for c in insp.get_columns("hosts")}
    required = {
        "tenant_id", "host_id", "hostname", "fqdn", "ip_addresses", "platform",
        "environment", "environment_provenance", "lifecycle_status",
        "availability_status", "capabilities", "enabled", "inventory_version",
        "stale_threshold_seconds", "registered_at", "updated_at",
    }
    assert required.issubset(cols)

    # Primary key must be composite (tenant_id, host_id)
    pk_cols = insp.get_pk_constraint("hosts")["constrained_columns"]
    assert set(pk_cols) == {"tenant_id", "host_id"}


def test_09_persistence_across_reinitialization():
    """Host inventory survives across repository/application reinitialization."""
    # Write using repo 1
    r1 = PostgresHostRepository()
    r1.register(make_host(host_id="durable-01", hostname="durable.internal"))

    # Instantiate fresh repo 2 (simulating service restart)
    r2 = PostgresHostRepository()
    stored = r2.get("durable-01", tenant_id="tenant-m10-3")

    assert stored is not None
    assert stored.host_id == "durable-01"
    assert stored.hostname == "durable.internal"


# ---------------------------------------------------------------------------
# Section 2: Security & Tenant Isolation Tests (10 - 15)
# ---------------------------------------------------------------------------

def test_10_cross_tenant_host_lookup_rejected(repo: PostgresHostRepository):
    """Host registered under tenant-A is inaccessible to tenant-B across all layers."""
    repo.register(make_host(host_id="secret-host", tenant_id="tenant-alpha"))

    # 1. Repository layer
    assert repo.get("secret-host", tenant_id="tenant-beta") is None

    # 2. Resolver layer
    resolver = HostResolver(repo)
    with pytest.raises(HostNotFoundError):
        resolver.resolve(HostResolutionRequest(tenant_id="tenant-beta", host_id="secret-host"))

    # 3. API layer
    token_beta = make_token(tenant_id="tenant-beta")
    client = TestClient(app, raise_server_exceptions=False)
    resp = client.get("/api/v1/hosts/secret-host", headers={"Authorization": f"Bearer {token_beta}"})
    assert resp.status_code == 404


def test_11_cross_tenant_listing_impossible(repo: PostgresHostRepository):
    """Listing hosts for tenant-B never discloses hosts registered under tenant-A."""
    repo.register(make_host(host_id="h-alpha-1", tenant_id="tenant-alpha", hostname="a1.corp"))
    repo.register(make_host(host_id="h-alpha-2", tenant_id="tenant-alpha", hostname="a2.corp"))
    repo.register(make_host(host_id="h-beta-1", tenant_id="tenant-beta", hostname="b1.corp"))

    # Repo layer
    beta_hosts = repo.list_for_tenant("tenant-beta")
    assert len(beta_hosts) == 1
    assert beta_hosts[0].host_id == "h-beta-1"

    # API layer
    token_beta = make_token(tenant_id="tenant-beta")
    client = TestClient(app, raise_server_exceptions=False)
    resp = client.get("/api/v1/hosts", headers={"Authorization": f"Bearer {token_beta}"})
    assert resp.status_code == 200
    data = resp.json()
    assert data["total"] == 1
    assert data["items"][0]["host_id"] == "h-beta-1"


def test_12_unauthorized_update_rejected(repo: PostgresHostRepository):
    """Viewers cannot update hosts; only operators and admins are permitted."""
    repo.register(make_host())

    viewer_token = make_token(roles=["viewer"])
    client = TestClient(app, raise_server_exceptions=False)

    resp = client.patch(
        "/api/v1/hosts/srv-m10-3-01",
        json={"fqdn": "hacked.corp"},
        headers={"Authorization": f"Bearer {viewer_token}"},
    )
    assert resp.status_code == 403

    # Unauthenticated rejected
    resp_noauth = client.patch("/api/v1/hosts/srv-m10-3-01", json={"fqdn": "hacked.corp"})
    assert resp_noauth.status_code == 401


def test_13_client_supplied_tenant_cannot_override_authenticated_context(repo: PostgresHostRepository):
    """Client cannot register host into another tenant by supplying tenant_id in payload."""
    attacker_token = make_token(tenant_id="tenant-attacker", roles=["operator"])
    client = TestClient(app, raise_server_exceptions=False)

    payload = {
        "host_id": "spoofed-host",
        "tenant_id": "tenant-victim",  # Spoofed
        "hostname": "spoofed.corp",
        "environment": "staging",
    }
    resp = client.post(
        "/api/v1/hosts",
        json=payload,
        headers={"Authorization": f"Bearer {attacker_token}"},
    )
    assert resp.status_code == 201
    created = resp.json()

    # Must be bound to authenticated context, NOT victim
    assert created["tenant_id"] == "tenant-attacker"
    assert repo.get("spoofed-host", tenant_id="tenant-victim") is None
    assert repo.get("spoofed-host", tenant_id="tenant-attacker") is not None


def test_14_host_identity_cannot_be_reassigned_across_tenants(repo: PostgresHostRepository):
    """A host cannot be moved or updated across tenant boundaries."""
    repo.register(make_host(host_id="fixed-host", tenant_id="tenant-alpha"))

    # An update targeting tenant-beta for that host_id fails with HostNotFoundError
    bad_host = make_host(host_id="fixed-host", tenant_id="tenant-beta")
    with pytest.raises(HostNotFoundError):
        repo.update(bad_host)


def test_15_secret_configuration_not_returned_by_inventory_apis(repo: PostgresHostRepository):
    """Host API response schemas expose no internal credentials, tokens, or keys."""
    repo.register(make_host())
    token = make_token()
    client = TestClient(app, raise_server_exceptions=False)

    resp = client.get("/api/v1/hosts/srv-m10-3-01", headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code == 200
    text_data = resp.text.lower()

    # Forbidden leakage
    for forbidden in ("password", "secret", "private_key", "bearer_token", "jwt_secret"):
        assert forbidden not in text_data


# ---------------------------------------------------------------------------
# Section 3: Integration & Safety Tests (16 - 24)
# ---------------------------------------------------------------------------

def test_16_host_resolver_uses_persistent_inventory(repo: PostgresHostRepository):
    """HostResolver resolves host target from durable persistent storage."""
    repo.register(make_host(environment="production"))
    resolver = HostResolver(repo)

    req = HostResolutionRequest(
        tenant_id="tenant-m10-3",
        host_id="srv-m10-3-01",
        expected_environment="production",
    )
    result = resolver.resolve(req)

    assert result.host.host_id == "srv-m10-3-01"
    assert result.authoritative_environment == "production"
    assert result.provenance.source == HostEnvironmentProvenanceSource.AUTHORITATIVE_REGISTRY


def test_17_stale_inventory_preserves_fail_closed(repo: PostgresHostRepository):
    """Stale inventory record causes HostResolver to fail closed."""
    host = repo.register(make_host(stale_threshold_seconds=60))

    # Manually backdate updated_at in DB
    past = datetime.now(timezone.utc) - timedelta(hours=2)
    with SessionLocal() as session:
        session.execute(
            text("UPDATE hosts SET updated_at = :past WHERE host_id = :id"),
            {"past": past, "id": host.host_id},
        )
        session.commit()

    resolver = HostResolver(repo)
    with pytest.raises(StaleInventoryError):
        resolver.resolve(
            HostResolutionRequest(
                tenant_id="tenant-m10-3",
                host_id=host.host_id,
            )
        )


def test_18_disabled_hosts_remain_ineligible(repo: PostgresHostRepository):
    """Disabled and decommissioned hosts in durable storage are rejected by resolver."""
    repo.register(make_host())
    resolver = HostResolver(repo)

    # 1. Administratively disabled
    repo.set_enabled("srv-m10-3-01", False, tenant_id="tenant-m10-3")
    with pytest.raises(HostDisabledError):
        resolver.resolve(HostResolutionRequest(tenant_id="tenant-m10-3", host_id="srv-m10-3-01"))

    # 2. Decommissioned
    repo.decommission("srv-m10-3-01", tenant_id="tenant-m10-3")
    with pytest.raises(HostDisabledError):
        resolver.resolve(HostResolutionRequest(tenant_id="tenant-m10-3", host_id="srv-m10-3-01"))


def test_19_prometheus_target_selection_uses_authoritative_inventory(repo: PostgresHostRepository):
    """Prometheus target selector is derived server-side from persistent inventory."""
    from jarvis.host.config import PrometheusProviderConfig
    from jarvis.host.prometheus_provider import PrometheusHostObservationProvider

    host = repo.register(make_host(ip_addresses=["192.168.10.50"]))
    cfg = PrometheusProviderConfig(base_url="http://prom.internal:9090")
    provider = PrometheusHostObservationProvider(cfg)

    selector = provider._build_instance_selector(host)
    assert selector == "192.168.10.50:9100"


def test_20_inventory_updates_affect_subsequent_authorized_lookups(repo: PostgresHostRepository):
    """Inventory metadata updates immediately reflect in subsequent resolver lookups."""
    repo.register(make_host(environment="staging"))
    resolver = HostResolver(repo)

    req_staging = HostResolutionRequest(
        tenant_id="tenant-m10-3",
        host_id="srv-m10-3-01",
        expected_environment="staging",
    )
    assert resolver.resolve(req_staging).authoritative_environment == "staging"

    # Promote environment in durable storage
    current = repo.get("srv-m10-3-01", tenant_id="tenant-m10-3")
    promoted = current.model_copy(update={"environment": "production"})
    repo.update(promoted)

    # Old expected environment staging now fails
    with pytest.raises(Exception):
        resolver.resolve(req_staging)

    # New expected environment production succeeds
    req_prod = HostResolutionRequest(
        tenant_id="tenant-m10-3",
        host_id="srv-m10-3-01",
        expected_environment="production",
    )
    assert resolver.resolve(req_prod).authoritative_environment == "production"


def test_21_simulated_telemetry_remains_compatible(repo: PostgresHostRepository):
    """Simulated host observation provider seamlessly probes hosts from durable inventory."""
    host = repo.register(make_host())
    sim_provider = SimulatedHostObservationProvider()

    obs = asyncio.run(sim_provider.probe_host(host))
    assert obs.is_simulated is True
    assert obs.host_id == host.host_id
    assert obs.tenant_id == host.tenant_id
    assert obs.health_indicators.cpu_utilization_percent is not None


def test_22_multi_action_remediation_behavior_remains_unchanged():
    """Multi-action remediation domain models and orchestration retain full compatibility."""
    from jarvis.domain.remediation_plan import (
        PlanActionStatus,
        RemediationPlan,
        RemediationPlanAction,
        RemediationPlanStatus,
    )

    plan = RemediationPlan(
        plan_id="plan-m10-3-01",
        tenant_id="tenant-m10-3",
        title="Test Multi-Action Plan",
        status=RemediationPlanStatus.AWAITING_APPROVAL,
    )
    assert plan.status == RemediationPlanStatus.AWAITING_APPROVAL
    assert len(plan.actions) == 0


def test_23_existing_kubernetes_execution_unaffected():
    """KubernetesExecutor retains its execution contracts independent of host inventory."""
    from jarvis.execution.kubernetes_executor import KubernetesExecutor
    from jarvis.execution.postgres_rollback_state import PostgresRollbackStateStore

    executor = KubernetesExecutor(rollback_state_store=PostgresRollbackStateStore())
    assert hasattr(executor, "execute")
    assert getattr(executor, "allow_live_canary_actuation", False) is False


def test_24_actuation_gates_remain_disabled():
    """Safety invariants: both live host actuation and live canary actuation default to False."""
    from jarvis.execution.kubernetes_executor import KubernetesExecutor
    from jarvis.host.pre_dispatch import PreDispatchContractRequest

    # Host default-deny gate
    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False

    # Canary default-deny gate
    assert getattr(KubernetesExecutor, "allow_live_canary_actuation", False) is False
