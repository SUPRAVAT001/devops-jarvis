"""
M10.4 Unit Test Suite: Governed Host Discovery and Inventory Reconciliation.

Tests:
1. Deterministic discovery output.
2. Provider timeout and failure handling.
3. Partial discovery results with structured diagnostics.
4. Provider credential safety and sensitive configuration hygiene.
5. Pagination bounds and limit constraints.
6. Duplicate host IDs and hostnames in discovery source.
7. Identity conflicts across discovery and inventory (dual collision, hostname mismatch, host ID mismatch, env conflict).
8. NO_CHANGE classification on matching metadata.
9. REGISTER_CANDIDATE classification on new hosts.
10. METADATA_UPDATE_CANDIDATE classification and non-authoritative update application.
11. Protected inventory fields (tenant_id, environment, lifecycle_status, enabled) not overwritten.
12. Missing source records not automatically decommissioning hosts.
13. Idempotent repeated reconciliation.
14. Optimistic concurrency conflict detection during plan application.
15. Identity conflicts skipped and never auto-mutated during plan application.
16. Invariant check: Live actuation gates remain disabled by default.
17. Invariant check: Discovery is strictly read-only with no execution path.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import pytest

from jarvis.domain.host import (
    Host,
    HostAvailabilityStatus,
    HostCapabilities,
    HostConcurrencyConflictError,
    HostEnvironmentProvenance,
    HostLifecycleStatus,
    HostPlatform,
    SupervisorType,
)
from jarvis.domain.host_discovery import (
    DiscoveredHost,
    DiscoveryDiagnostic,
    DiscoveryOptions,
    DiscoveryRun,
    DiscoveryRunStatus,
    DiscoverySourceType,
    HostDiscoveryOptions,
    HostReconciliationPlan,
    ReconciliationActionItem,
    ReconciliationActionType,
    ReconciliationPlanStatus,
)
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.host.discovery import (
    AgentBeaconHostDiscoveryProvider,
    SimulatedHostDiscoveryProvider,
)
from jarvis.host.discovery_repository import (
    DiscoveryStorageUnavailableError,
    InMemoryHostDiscoveryRepository,
)
from jarvis.host.discovery_service import (
    DiscoveryRunNotFoundError,
    HostDiscoveryService,
    ProviderNotFoundError,
)
from jarvis.host.pre_dispatch import PreDispatchContractRequest
from jarvis.host.reconciliation import (
    HostReconciliationEngine,
    ReconciliationExecutionError,
    ReconciliationPlanGenerationError,
)
from jarvis.host.repository import HostRepository


# ---------------------------------------------------------------------------
# In-Memory Mock Host Repository for Unit Testing
# ---------------------------------------------------------------------------

class MockHostRepository:
    """In-memory HostRepository implementation for unit tests."""

    def __init__(self) -> None:
        self.hosts: dict[tuple[str, str], Host] = {}

    def register(self, host: Host, *, actor_id: str | None = None) -> Host:
        key = (host.tenant_id, host.host_id)
        if key in self.hosts:
            from jarvis.domain.host import DuplicateHostError
            raise DuplicateHostError(f"Host '{host.host_id}' already registered for tenant '{host.tenant_id}'.")
        self.hosts[key] = host
        return host

    def get(self, host_id: str, *, tenant_id: str) -> Host | None:
        return self.hosts.get((tenant_id, host_id))

    def list_for_tenant(
        self,
        tenant_id: str,
        *,
        environment: str | None = None,
        enabled_only: bool = False,
        lifecycle_status: str | None = None,
    ) -> list[Host]:
        res = [h for (t, _), h in self.hosts.items() if t == tenant_id]
        if environment:
            res = [h for h in res if h.environment == environment]
        if enabled_only:
            res = [h for h in res if h.enabled]
        if lifecycle_status:
            res = [h for h in res if h.lifecycle_status == lifecycle_status]
        return res

    def update(
        self,
        host: Host,
        *,
        expected_version: int | None = None,
        actor_id: str | None = None,
    ) -> Host:
        key = (host.tenant_id, host.host_id)
        existing = self.hosts.get(key)
        if existing is None:
            from jarvis.domain.host import HostNotFoundError
            raise HostNotFoundError(f"Host '{host.host_id}' not found.")
        if expected_version is not None and existing.inventory_version != expected_version:
            raise HostConcurrencyConflictError(
                f"Version conflict: expected {expected_version}, found {existing.inventory_version}"
            )
        new_version = existing.inventory_version + 1
        updated = host.model_copy(update={"inventory_version": new_version})
        self.hosts[key] = updated
        return updated

    def set_availability_status(
        self,
        host_id: str,
        availability_status: HostAvailabilityStatus | str,
        *,
        tenant_id: str,
        actor_id: str | None = None,
    ) -> Host:
        key = (tenant_id, host_id)
        existing = self.hosts.get(key)
        if existing is None:
            from jarvis.domain.host import HostNotFoundError
            raise HostNotFoundError(f"Host '{host_id}' not found.")
        status_enum = (
            availability_status
            if isinstance(availability_status, HostAvailabilityStatus)
            else HostAvailabilityStatus(availability_status)
        )
        updated = existing.model_copy(
            update={
                "availability_status": status_enum,
                "inventory_version": existing.inventory_version + 1,
            }
        )
        self.hosts[key] = updated
        return updated


# ---------------------------------------------------------------------------
# Unit Test Scenarios
# ---------------------------------------------------------------------------

def test_01_deterministic_discovery_output():
    """1. Deterministic discovery sweep produces normalized DiscoveredHost records."""
    async def _run():
        provider = SimulatedHostDiscoveryProvider()
        tenant_id = "tenant-unit-01"

        run = await provider.discover(tenant_id, DiscoveryOptions(limit=10))

        assert run.tenant_id == tenant_id
        assert run.status == DiscoveryRunStatus.COMPLETED
        assert run.total_discovered >= 3
        assert len(run.discovered_hosts) >= 3

        # Validate normalized attributes
        first = run.discovered_hosts[0]
        assert first.host_id
        assert first.hostname
        assert len(first.ip_addresses) > 0
        assert first.platform.os_family == "linux"
        assert first.capabilities.supervisor_type == "systemd"
        assert first.environment == "production"
        assert first.source_provenance["source_type"] == "simulated"
        assert first.observed_at is not None

    asyncio.run(_run())


def test_02_provider_timeout_and_failure_handling():
    """2. Simulated provider timeout and fatal failure handling."""
    async def _run():
        provider = SimulatedHostDiscoveryProvider()
        tenant_id = "tenant-unit-02"

        # Simulated timeout
        provider.set_simulated_timeout(True)
        run_timeout = await provider.discover(tenant_id, DiscoveryOptions(timeout_seconds=5.0))
        assert run_timeout.status in (DiscoveryRunStatus.FAILED, DiscoveryRunStatus.TIMED_OUT)
        assert run_timeout.total_discovered == 0
        assert any(d.code == "DISCOVERY_TIMEOUT" for d in run_timeout.diagnostics)

        # Simulated authentication failure
        provider.set_simulated_timeout(False)
        provider.set_simulated_failure("AUTH")
        run_auth = await provider.discover(tenant_id)
        assert run_auth.status == DiscoveryRunStatus.FAILED
        assert any(d.code == "AUTHENTICATION_FAILED" for d in run_auth.diagnostics)

        # Simulated provider unavailable
        provider.set_simulated_failure("UNAVAILABLE")
        run_unavail = await provider.discover(tenant_id)
        assert run_unavail.status == DiscoveryRunStatus.FAILED
        assert any(d.code == "PROVIDER_UNAVAILABLE" for d in run_unavail.diagnostics)

    asyncio.run(_run())


def test_03_partial_discovery_results():
    """3. Partial discovery sweep returns records alongside structured warning/error diagnostics."""
    async def _run():
        provider = SimulatedHostDiscoveryProvider()
        tenant_id = "tenant-unit-03"

        partial_diag = [
            DiscoveryDiagnostic(
                severity="ERROR",
                code="SUBNET_SCAN_TIMEOUT",
                message="Subnet 10.0.2.0/24 unreachable after 3 retries",
                target="subnet-10-0-2-0",
            ),
            DiscoveryDiagnostic(
                severity="WARNING",
                code="METADATA_TRUNCATED",
                message="EC2 tag retrieval rate limited; tags may be incomplete",
            ),
        ]
        provider.set_partial_failure_diagnostics(partial_diag)

        run = await provider.discover(tenant_id)
        assert run.status == DiscoveryRunStatus.PARTIAL_FAILURE
        assert run.total_discovered > 0
        assert len(run.diagnostics) == 2
        assert run.diagnostics[0].code == "SUBNET_SCAN_TIMEOUT"
        assert run.diagnostics[0].severity == "ERROR"

    asyncio.run(_run())


def test_04_provider_credential_safety():
    """4. Provider credentials, secrets, and private keys are never exposed in results or diagnostics."""
    async def _run():
        provider = SimulatedHostDiscoveryProvider()
        tenant_id = "tenant-unit-04"

        run = await provider.discover(tenant_id)
        serialized = run.model_dump_json()

        # Sensitive key names must not appear in discovery run payload
        forbidden_tokens = ["aws_secret_access_key", "client_secret", "private_key", "password", "bearer_token"]
        for token in forbidden_tokens:
            assert token not in serialized.lower()

    asyncio.run(_run())


def test_05_pagination_bounds():
    """5. Pagination token and limit strictly bound discovery results."""
    async def _run():
        provider = SimulatedHostDiscoveryProvider()
        tenant_id = "tenant-unit-05"

        # Add 5 distinct hosts
        for i in range(5):
            provider.add_discovered_host(
                tenant_id,
                DiscoveredHost(
                    host_id=f"page-host-0{i}",
                    hostname=f"page-host-0{i}.corp.local",
                    environment="production",
                ),
            )

        # First page: limit 2
        page1 = await provider.discover(tenant_id, DiscoveryOptions(limit=2))
        assert len(page1.discovered_hosts) == 2
        assert page1.is_truncated is True
        assert page1.pagination_token is not None

        # Second page: limit 2
        page2 = await provider.discover(tenant_id, DiscoveryOptions(limit=2, pagination_token=page1.pagination_token))
        assert len(page2.discovered_hosts) == 2
        assert page2.discovered_hosts[0].host_id != page1.discovered_hosts[0].host_id

    asyncio.run(_run())


def test_06_duplicate_host_ids_and_hostnames_in_discovery():
    """6. Discovery sweep with duplicate host IDs or hostnames produces IDENTITY_CONFLICT."""
    engine = HostReconciliationEngine()
    tenant_id = "tenant-unit-06"

    dup_hosts = [
        DiscoveredHost(host_id="dup-srv-01", hostname="srv-alpha.corp.local", environment="production"),
        DiscoveredHost(host_id="dup-srv-01", hostname="srv-beta.corp.local", environment="production"),  # Duplicate host_id
        DiscoveredHost(host_id="dup-srv-02", hostname="srv-gamma.corp.local", environment="production"),
        DiscoveredHost(host_id="dup-srv-03", hostname="srv-gamma.corp.local", environment="production"),  # Duplicate hostname
    ]
    run = DiscoveryRun(
        run_id="disc-dup-01",
        tenant_id=tenant_id,
        provider_type="simulated",
        total_discovered=4,
        discovered_hosts=dup_hosts,
    )

    plan = engine.generate_plan(tenant_id=tenant_id, discovery_run=run, authoritative_hosts=[])

    assert plan.summary["identity_conflict"] == 2
    conflict_actions = [a for a in plan.proposed_actions if a.action_type == ReconciliationActionType.IDENTITY_CONFLICT]
    assert len(conflict_actions) == 2
    reasons = [a.reason for a in conflict_actions]
    assert any("Duplicate host ID 'dup-srv-01'" in r for r in reasons)
    assert any("Duplicate hostname 'srv-gamma.corp.local'" in r for r in reasons)


def test_07_identity_conflicts_across_discovery_and_inventory():
    """7. Cross-source identity collisions (dual host mismatch, hostname mismatch, host ID mismatch, env conflict)."""
    engine = HostReconciliationEngine()
    tenant_id = "tenant-unit-07"

    auth_hosts = [
        Host(
            tenant_id=tenant_id,
            host_id="auth-srv-01",
            hostname="web-01.corp.internal",
            environment="production",
        ),
        Host(
            tenant_id=tenant_id,
            host_id="auth-srv-02",
            hostname="app-01.corp.internal",
            environment="production",
        ),
    ]

    # Collision A: host_id matches auth-srv-01, but hostname matches app-01 (auth-srv-02)
    disc_dual_collision = DiscoveredHost(
        host_id="auth-srv-01",
        hostname="app-01.corp.internal",
        environment="production",
    )

    # Collision B: host_id matches auth-srv-01, but hostname is totally different
    disc_hostname_mismatch = DiscoveredHost(
        host_id="auth-srv-01",
        hostname="different-web-01.corp.internal",
        environment="production",
    )

    # Collision C: hostname matches web-01, but host_id is different
    disc_host_id_mismatch = DiscoveredHost(
        host_id="new-srv-99",
        hostname="web-01.corp.internal",
        environment="production",
    )

    # Collision D: exact ID and hostname match, but discovered environment conflicts
    disc_env_conflict = DiscoveredHost(
        host_id="auth-srv-01",
        hostname="web-01.corp.internal",
        environment="staging",  # Discovered staging vs auth production
    )

    # Test Dual Collision
    run_a = DiscoveryRun(run_id="run-a", tenant_id=tenant_id, provider_type="simulated", discovered_hosts=[disc_dual_collision])
    plan_a = engine.generate_plan(tenant_id=tenant_id, discovery_run=run_a, authoritative_hosts=auth_hosts)
    assert plan_a.summary["identity_conflict"] == 1
    assert "Identity collision" in plan_a.proposed_actions[0].reason

    # Test Hostname Mismatch
    run_b = DiscoveryRun(run_id="run-b", tenant_id=tenant_id, provider_type="simulated", discovered_hosts=[disc_hostname_mismatch])
    plan_b = engine.generate_plan(tenant_id=tenant_id, discovery_run=run_b, authoritative_hosts=auth_hosts)
    assert plan_b.summary["identity_conflict"] == 1
    assert "Hostname mismatch" in plan_b.proposed_actions[0].reason

    # Test Host ID Mismatch
    run_c = DiscoveryRun(run_id="run-c", tenant_id=tenant_id, provider_type="simulated", discovered_hosts=[disc_host_id_mismatch])
    plan_c = engine.generate_plan(tenant_id=tenant_id, discovery_run=run_c, authoritative_hosts=auth_hosts)
    assert plan_c.summary["identity_conflict"] == 1
    assert "Host ID mismatch" in plan_c.proposed_actions[0].reason

    # Test Environment Conflict
    run_d = DiscoveryRun(run_id="run-d", tenant_id=tenant_id, provider_type="simulated", discovered_hosts=[disc_env_conflict])
    plan_d = engine.generate_plan(tenant_id=tenant_id, discovery_run=run_d, authoritative_hosts=auth_hosts)
    assert plan_d.summary["identity_conflict"] == 1
    assert "Environment conflict" in plan_d.proposed_actions[0].reason


def test_08_no_change_classification():
    """8. Discovered host matching authoritative inventory identically is classified as NO_CHANGE."""
    engine = HostReconciliationEngine()
    tenant_id = "tenant-unit-08"

    auth_host = Host(
        tenant_id=tenant_id,
        host_id="srv-match-01",
        hostname="match-01.prod.internal",
        environment="production",
        ip_addresses=["10.0.1.50"],
        platform=HostPlatform(os_family="linux", os_version="22.04"),
        capabilities=HostCapabilities(supervisor_type="systemd"),
        availability_status=HostAvailabilityStatus.ONLINE,
    )

    disc_host = DiscoveredHost(
        host_id="srv-match-01",
        hostname="match-01.prod.internal",
        environment="production",
        ip_addresses=["10.0.1.50"],
        platform=HostPlatform(os_family="linux", os_version="22.04"),
        capabilities=HostCapabilities(supervisor_type="systemd"),
        availability_status=HostAvailabilityStatus.ONLINE,
    )

    run = DiscoveryRun(run_id="run-match", tenant_id=tenant_id, provider_type="simulated", discovered_hosts=[disc_host])
    plan = engine.generate_plan(tenant_id=tenant_id, discovery_run=run, authoritative_hosts=[auth_host])

    assert plan.summary["unchanged"] == 1
    assert plan.summary["no_change"] == 1
    assert plan.summary["register_candidate"] == 0
    assert plan.summary["metadata_update_candidate"] == 0
    assert plan.summary["identity_conflict"] == 0
    assert any(a.action_type == ReconciliationActionType.NO_CHANGE for a in plan.proposed_actions)


def test_09_register_candidate_classification():
    """9. Discovered host absent from authoritative inventory is classified as REGISTER_CANDIDATE."""
    engine = HostReconciliationEngine()
    tenant_id = "tenant-unit-09"

    disc_host = DiscoveredHost(
        host_id="srv-new-01",
        hostname="new-01.prod.internal",
        environment="production",
        ip_addresses=["10.0.2.10"],
    )

    run = DiscoveryRun(run_id="run-new", tenant_id=tenant_id, provider_type="simulated", discovered_hosts=[disc_host])
    plan = engine.generate_plan(tenant_id=tenant_id, discovery_run=run, authoritative_hosts=[])

    assert plan.summary["register_candidate"] == 1
    assert len(plan.proposed_actions) == 1
    action = plan.proposed_actions[0]
    assert action.action_type == ReconciliationActionType.REGISTER_CANDIDATE
    assert action.host_id == "srv-new-01"
    assert action.existing_host_id is None


def test_10_metadata_update_candidate_classification():
    """10. Permitted non-authoritative metadata differences classified as METADATA_UPDATE_CANDIDATE."""
    engine = HostReconciliationEngine()
    tenant_id = "tenant-unit-10"

    auth_host = Host(
        tenant_id=tenant_id,
        host_id="srv-upd-01",
        hostname="upd-01.prod.internal",
        environment="production",
        ip_addresses=["10.0.1.10"],
        availability_status=HostAvailabilityStatus.ONLINE,
    )

    disc_host = DiscoveredHost(
        host_id="srv-upd-01",
        hostname="upd-01.prod.internal",
        environment="production",
        ip_addresses=["10.0.1.10", "10.0.1.11"],  # Discovered new IP
        availability_status=HostAvailabilityStatus.ONLINE,
    )

    run = DiscoveryRun(run_id="run-upd", tenant_id=tenant_id, provider_type="simulated", discovered_hosts=[disc_host])
    plan = engine.generate_plan(tenant_id=tenant_id, discovery_run=run, authoritative_hosts=[auth_host])

    assert plan.summary["metadata_update_candidate"] == 1
    action = plan.proposed_actions[0]
    assert action.action_type == ReconciliationActionType.METADATA_UPDATE_CANDIDATE
    assert "ip_addresses" in action.field_diffs


def test_11_protected_inventory_fields_never_overwritten():
    """11. Protected inventory fields (tenant_id, environment, lifecycle_status, enabled) cannot be silently overwritten."""
    async def _run():
        engine = HostReconciliationEngine()
        repo = MockHostRepository()
        tenant_id = "tenant-unit-11"

        # Register authoritative host with environment=production, lifecycle=ACTIVE, enabled=True
        auth_host = Host(
            tenant_id=tenant_id,
            host_id="srv-prot-01",
            hostname="prot-01.prod.internal",
            environment="production",
            lifecycle_status=HostLifecycleStatus.ACTIVE,
            enabled=True,
            ip_addresses=["10.0.1.10"],
            inventory_version=1,
        )
        repo.register(auth_host)

        # Discovered host attempts to update metadata with a new IP
        disc_host = DiscoveredHost(
            host_id="srv-prot-01",
            hostname="prot-01.prod.internal",
            environment="production",
            lifecycle_status=HostLifecycleStatus.MAINTENANCE,  # Attempting lifecycle drift
            ip_addresses=["10.0.1.10", "10.0.1.20"],
        )

        run = DiscoveryRun(run_id="run-prot", tenant_id=tenant_id, provider_type="simulated", discovered_hosts=[disc_host])
        plan = engine.generate_plan(tenant_id=tenant_id, discovery_run=run, authoritative_hosts=[auth_host])

        # Apply approved plan
        updated_plan = await engine.apply_plan(tenant_id=tenant_id, plan=plan, host_repository=repo, actor_id="admin")
        assert updated_plan.status == ReconciliationPlanStatus.APPLIED

        # Verify authoritative storage: IP updated, but lifecycle_status, environment, and enabled remain inviolate
        stored = repo.get("srv-prot-01", tenant_id=tenant_id)
        assert stored is not None
        assert stored.ip_addresses == ["10.0.1.10", "10.0.1.20"]
        assert stored.environment == "production"  # Inviolate
        assert stored.lifecycle_status == HostLifecycleStatus.ACTIVE  # Inviolate
        assert stored.enabled is True  # Inviolate
        assert stored.inventory_version == 2

    asyncio.run(_run())


def test_12_missing_source_records_not_decommissioning_hosts():
    """12. Hosts unobserved in discovery are classified UNOBSERVED_IN_SOURCE and NOT decommissioned."""
    async def _run():
        engine = HostReconciliationEngine()
        repo = MockHostRepository()
        tenant_id = "tenant-unit-12"

        auth_host = Host(
            tenant_id=tenant_id,
            host_id="srv-missing-01",
            hostname="missing-01.prod.internal",
            environment="production",
            lifecycle_status=HostLifecycleStatus.ACTIVE,
            availability_status=HostAvailabilityStatus.ONLINE,
            inventory_version=1,
        )
        repo.register(auth_host)

        # Discovery sweep observed nothing (empty)
        run = DiscoveryRun(run_id="run-empty", tenant_id=tenant_id, provider_type="simulated", discovered_hosts=[])
        plan = engine.generate_plan(tenant_id=tenant_id, discovery_run=run, authoritative_hosts=[auth_host])

        assert plan.summary["unobserved_in_source"] == 1
        action = plan.proposed_actions[0]
        assert action.action_type == ReconciliationActionType.UNOBSERVED_IN_SOURCE

        # Applying the advisory action sets reachability offline, but NEVER decommissions or deletes
        await engine.apply_plan(tenant_id=tenant_id, plan=plan, host_repository=repo, actor_id="admin")
        stored = repo.get("srv-missing-01", tenant_id=tenant_id)
        assert stored is not None
        assert stored.lifecycle_status == HostLifecycleStatus.ACTIVE  # NOT DECOMMISSIONED
        assert stored.availability_status == HostAvailabilityStatus.OFFLINE

    asyncio.run(_run())


def test_13_idempotent_repeated_reconciliation():
    """13. Repeated reconciliation of identical discovery data is idempotent."""
    async def _run():
        engine = HostReconciliationEngine()
        repo = MockHostRepository()
        tenant_id = "tenant-unit-13"

        disc_host = DiscoveredHost(
            host_id="srv-idem-01",
            hostname="idem-01.prod.internal",
            environment="production",
            ip_addresses=["10.0.1.50"],
        )
        run = DiscoveryRun(run_id="run-idem-1", tenant_id=tenant_id, provider_type="simulated", discovered_hosts=[disc_host])

        # First reconciliation: REGISTER_CANDIDATE
        plan1 = engine.generate_plan(tenant_id=tenant_id, discovery_run=run, authoritative_hosts=[])
        assert plan1.summary["register_candidate"] == 1
        await engine.apply_plan(tenant_id=tenant_id, plan=plan1, host_repository=repo, actor_id="admin")

        # Second reconciliation with exact same discovered data
        existing_hosts = repo.list_for_tenant(tenant_id)
        plan2 = engine.generate_plan(tenant_id=tenant_id, discovery_run=run, authoritative_hosts=existing_hosts)

        # Must produce NO_CHANGE and 0 register candidates
        assert plan2.summary["register_candidate"] == 0
        assert plan2.summary["metadata_update_candidate"] == 0
        assert plan2.summary["identity_conflict"] == 0
        assert plan2.summary["unchanged"] == 1

    asyncio.run(_run())


def test_14_optimistic_concurrency_conflict_handling():
    """14. Concurrency conflict during plan application detects version mismatch and fails safely."""
    async def _run():
        engine = HostReconciliationEngine()
        repo = MockHostRepository()
        tenant_id = "tenant-unit-14"

        auth_host = Host(
            tenant_id=tenant_id,
            host_id="srv-concurrent-01",
            hostname="concurrent-01.prod.internal",
            environment="production",
            ip_addresses=["10.0.1.10"],
            inventory_version=1,
        )
        repo.register(auth_host)

        # Discovered host proposes updating IP
        disc_host = DiscoveredHost(
            host_id="srv-concurrent-01",
            hostname="concurrent-01.prod.internal",
            environment="production",
            ip_addresses=["10.0.1.10", "10.0.1.20"],
        )
        run = DiscoveryRun(run_id="run-conc", tenant_id=tenant_id, provider_type="simulated", discovered_hosts=[disc_host])
        plan = engine.generate_plan(tenant_id=tenant_id, discovery_run=run, authoritative_hosts=[auth_host])

        # Simulate an intervening modification in storage that bumps inventory_version to 2
        repo.update(auth_host.model_copy(update={"ip_addresses": ["10.0.1.15"]}), expected_version=1)
        assert repo.get("srv-concurrent-01", tenant_id=tenant_id).inventory_version == 2

        # Applying the plan expecting version 1 must detect CONFLICT and not corrupt inventory
        updated_plan = await engine.apply_plan(tenant_id=tenant_id, plan=plan, host_repository=repo, actor_id="admin")
        assert updated_plan.status in (ReconciliationPlanStatus.FAILED, ReconciliationPlanStatus.PARTIALLY_APPLIED)
        result = updated_plan.execution_results[0]
        assert result["status"] == "CONFLICT"
        assert "Optimistic concurrency conflict" in result["error"]

        # Verify inventory in repo retained its intervening modification
        stored = repo.get("srv-concurrent-01", tenant_id=tenant_id)
        assert stored.inventory_version == 2
        assert stored.ip_addresses == ["10.0.1.15"]

    asyncio.run(_run())


def test_15_identity_conflicts_never_auto_mutated():
    """15. IDENTITY_CONFLICT items are strictly SKIPPED and never automatically applied."""
    async def _run():
        engine = HostReconciliationEngine()
        repo = MockHostRepository()
        tenant_id = "tenant-unit-15"

        auth_host = Host(
            tenant_id=tenant_id,
            host_id="srv-conflict-01",
            hostname="conflict-01.prod.internal",
            environment="production",
            inventory_version=1,
        )
        repo.register(auth_host)

        conflict_item = ReconciliationActionItem(
            item_id="recitem-conf-01",
            action_type=ReconciliationActionType.IDENTITY_CONFLICT,
            host_id="srv-conflict-01",
            hostname="conflict-01-tampered.prod.internal",
            existing_host_id="srv-conflict-01",
            existing_version=1,
            reason="Hostname mismatch detected.",
        )
        plan = HostReconciliationPlan(
            plan_id="plan-conf-01",
            tenant_id=tenant_id,
            run_id="run-conf-01",
            status=ReconciliationPlanStatus.PROPOSED,
            proposed_actions=[conflict_item],
        )

        applied_plan = await engine.apply_plan(tenant_id=tenant_id, plan=plan, host_repository=repo, actor_id="admin")
        assert applied_plan.execution_results[0]["status"] == "SKIPPED"
        assert "IDENTITY_CONFLICT items require manual operator resolution" in applied_plan.execution_results[0]["reason"]

    asyncio.run(_run())


def test_16_safety_invariants_gates_disabled():
    """16. Both live actuation gates remain disabled by default."""
    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False
    assert getattr(KubernetesExecutor, "allow_live_canary_actuation", False) is False


def test_17_read_only_discovery_and_service_orchestration():
    """17. HostDiscoveryService orchestration is strictly read-only and non-mutating."""
    async def _run():
        repo = MockHostRepository()
        discovery_repo = InMemoryHostDiscoveryRepository()
        service = HostDiscoveryService(
            discovery_repository=discovery_repo,
            host_repository=repo,
        )
        tenant_id = "tenant-unit-17"

        # Trigger discovery
        run = await service.run_discovery(tenant_id)
        assert run.tenant_id == tenant_id
        assert run.status == DiscoveryRunStatus.COMPLETED

        # Inventory must remain completely empty (zero mutations)
        assert len(repo.list_for_tenant(tenant_id)) == 0

        # Generate plan
        plan = await service.generate_reconciliation_plan(tenant_id, run.run_id)
        assert plan.tenant_id == tenant_id
        assert plan.status == ReconciliationPlanStatus.PROPOSED
        assert len(plan.proposed_actions) > 0

        # Inventory must STILL remain completely empty (plan generation is non-mutating)
        assert len(repo.list_for_tenant(tenant_id)) == 0

    asyncio.run(_run())
