"""
Integration and API tests for M10.2: Read-Only Host Telemetry & Observable State Probing.

Validates the full M10.2 specification across 4 comprehensive test suites (28 tests):
1. Observation Semantics & Host Health States (Tests 1-10)
2. Tenant Isolation, Security & Non-Mutating Safety Invariants (Tests 11-16)
3. FastAPI Endpoints & Typed Schema Contracts (Tests 17-22)
4. Integration, Audit Lineage, UI Contract & Concurrency (Tests 23-28)
"""

from datetime import datetime, timezone, timedelta
import json
from unittest.mock import MagicMock, patch
from uuid import uuid4
import pytest
from starlette.testclient import TestClient
import jwt

from jarvis.api.app import app
from jarvis.api.dependencies import get_host_observation_service
from jarvis.domain.auth import AuthenticatedPrincipal
from jarvis.domain.host import (
    Host,
    HostAvailabilityStatus,
    HostCapabilities,
    HostEnvironment,
    HostEnvironmentProvenance,
    HostEnvironmentProvenanceSource,
    HostLifecycleStatus,
    HostPlatform,
    OSFamily,
    SupervisorType,
)
from jarvis.domain.host_observation import (
    HostHealthIndicators,
    HostObservation,
    HostObservationProvenance,
    HostReachability,
    ObservationErrorCategory,
    ObservationStatus,
    ServiceObservation,
)
from jarvis.host.observation import HostObservationService, SimulatedHostObservationProvider
from jarvis.host.repository import InMemoryHostRepository
from jarvis.host.resolver import HostResolver
from jarvis.host.transport import ObservedServiceState

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"
TEST_TENANT = "tenant-m10-2"
OTHER_TENANT = "tenant-other-99"


def make_token(tenant_id: str = TEST_TENANT, user_id: str = "operator-1", roles: list[str] | None = None) -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": roles or ["operator"]},
        SECRET,
        algorithm="HS256",
    )


def make_test_host(tenant_id: str, host_id: str, hostname: str = "srv01.internal") -> Host:
    return Host(
        tenant_id=tenant_id,
        host_id=host_id,
        hostname=hostname,
        environment=HostEnvironment.PRODUCTION,
        platform=HostPlatform(
            os_family=OSFamily.LINUX,
            distribution="ubuntu",
            version="22.04",
            architecture="x86_64",
            kernel_version="5.15.0-generic",
        ),
        capabilities=HostCapabilities(
            supported_supervisors=[SupervisorType.SYSTEMD],
            supports_systemd=True,
        ),
        availability_status=HostAvailabilityStatus.ONLINE,
        lifecycle_status=HostLifecycleStatus.ACTIVE,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.AUTHORITATIVE_REGISTRY,
            confidence="HIGH",
            verified_at=datetime.now(timezone.utc),
        ),
        labels={"tier": "backend", "pool": "app"},
        last_heartbeat=datetime.now(timezone.utc),
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


@pytest.fixture
def auth_headers():
    token = make_token(tenant_id=TEST_TENANT, user_id="operator-m10-2", roles=["operator"])
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def viewer_headers():
    token = make_token(tenant_id=TEST_TENANT, user_id="viewer-m10-2", roles=["viewer"])
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def other_tenant_headers():
    token = make_token(tenant_id=OTHER_TENANT, user_id="operator-other", roles=["operator"])
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def host_repo():
    repo = InMemoryHostRepository()
    # Provision test hosts
    h1 = make_test_host(TEST_TENANT, "host-srv-01", "srv-01.local")
    h2 = make_test_host(TEST_TENANT, "host-srv-02", "srv-02.local")
    h_other = make_test_host(OTHER_TENANT, "host-other-01", "srv-other.local")
    repo.register(h1)
    repo.register(h2)
    repo.register(h_other)
    return repo


@pytest.fixture
def obs_provider():
    return SimulatedHostObservationProvider()


@pytest.fixture
def obs_service(host_repo, obs_provider):
    resolver = HostResolver(host_repo)
    return HostObservationService(resolver=resolver, provider=obs_provider)


@pytest.fixture
def client(obs_service):
    app.dependency_overrides[get_host_observation_service] = lambda: obs_service
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


# ══════════════════════════════════════════════════════════════════════════
# SUITE 1: OBSERVATION SEMANTICS & HOST HEALTH STATES (Tests 1-10)
# ══════════════════════════════════════════════════════════════════════════

def test_01_successful_healthy_host_probing(obs_service):
    """1. Verify successful healthy host probing with running services and health metrics."""
    principal = AuthenticatedPrincipal(user_id="operator-1", tenant_id=TEST_TENANT, roles=["operator"])
    obs = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)

    assert obs.status == ObservationStatus.HEALTHY
    assert obs.reachability == HostReachability.REACHABLE
    assert obs.is_fresh is True
    assert obs.is_simulated is True
    assert obs.host_id == "host-srv-01"
    assert obs.health_indicators is not None
    assert obs.health_indicators.supervisor_responsive is True
    assert 0 <= obs.health_indicators.cpu_utilization_percent <= 100
    assert 0 <= obs.health_indicators.memory_utilization_percent <= 100
    assert 0 <= obs.health_indicators.disk_utilization_percent <= 100
    assert len(obs.services) > 0
    assert "nginx" in obs.services
    assert obs.services["nginx"].state == ObservedServiceState.ACTIVE
    assert obs.error_category is None


def test_02_degraded_service_host_probing(obs_service, obs_provider):
    """2. Verify degraded host probing when a service is degraded."""
    obs_provider.set_service_fault("host-srv-01", "nginx", ObservedServiceState.DEGRADED)
    principal = AuthenticatedPrincipal(user_id="operator-1", tenant_id=TEST_TENANT, roles=["operator"])
    obs = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)

    assert obs.status == ObservationStatus.DEGRADED
    assert obs.reachability == HostReachability.REACHABLE
    assert obs.services["nginx"].state == ObservedServiceState.DEGRADED
    assert obs.error_category == ObservationErrorCategory.PARTIAL_OBSERVATION


def test_03_host_unreachable_handling(obs_service, obs_provider):
    """3. Verify connectivity failure / unreachable host handling."""
    obs_provider.set_reachability_fault("host-srv-01", HostReachability.UNREACHABLE)
    principal = AuthenticatedPrincipal(user_id="operator-1", tenant_id=TEST_TENANT, roles=["operator"])
    obs = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)

    assert obs.reachability == HostReachability.UNREACHABLE
    assert obs.status == ObservationStatus.UNREACHABLE
    assert obs.error_category == ObservationErrorCategory.HOST_UNREACHABLE
    assert "Connectivity check failed" in (obs.diagnostic_details or "")


def test_04_provider_unavailable_handling(obs_service, obs_provider):
    """4. Verify provider failure yields FAILED status and PROVIDER_UNAVAILABLE category."""
    obs_provider.set_provider_error("host-srv-01", "Simulated observation agent crash")
    principal = AuthenticatedPrincipal(user_id="operator-1", tenant_id=TEST_TENANT, roles=["operator"])
    obs = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)

    assert obs.status == ObservationStatus.FAILED
    assert obs.reachability == HostReachability.UNKNOWN
    assert obs.error_category == ObservationErrorCategory.PROVIDER_UNAVAILABLE
    assert "Provider error" in (obs.diagnostic_details or "")


def test_05_bounded_timeout_probing(obs_service, obs_provider):
    """5. Verify observation timeout handling yields TIMEOUT error category."""
    obs_provider.set_timeout("host-srv-01", True)
    principal = AuthenticatedPrincipal(user_id="operator-1", tenant_id=TEST_TENANT, roles=["operator"])
    obs = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)

    assert obs.status == ObservationStatus.FAILED
    assert obs.error_category == ObservationErrorCategory.TIMEOUT
    assert "timed out" in (obs.diagnostic_details or "").lower()


def test_06_stale_observation_detection():
    """6. Verify stale observation detection when snapshot is older than freshness threshold."""
    old_time = datetime.now(timezone.utc) - timedelta(seconds=350)
    obs = HostObservation(
        tenant_id=TEST_TENANT,
        host_id="host-srv-01",
        hostname="srv-01.local",
        status=ObservationStatus.HEALTHY,
        reachability=HostReachability.REACHABLE,
        observed_at=old_time,
        freshness_threshold_seconds=300,
        provenance=HostObservationProvenance(
            source="test",
            provider="test",
            collector_version="1.0.0",
            collected_at=old_time,
            recorded_at=old_time,
        ),
    )

    assert obs.is_fresh is False
    assert obs.computed_status() == ObservationStatus.STALE


def test_07_partial_observation_handling(obs_service, obs_provider):
    """7. Verify partial observation when host metrics succeed but some services fail to probe."""
    obs_provider.set_service_fault("host-srv-01", "nginx", ObservedServiceState.FAILED)
    principal = AuthenticatedPrincipal(user_id="operator-1", tenant_id=TEST_TENANT, roles=["operator"])
    obs = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)

    assert obs.status in (ObservationStatus.DEGRADED, ObservationStatus.UNHEALTHY, ObservationStatus.PARTIAL)
    assert obs.services["nginx"].state == ObservedServiceState.FAILED
    assert obs.error_category == ObservationErrorCategory.PARTIAL_OBSERVATION


def test_08_unknown_service_state_handling(obs_service, obs_provider):
    """8. Verify unknown service state is cleanly identified."""
    obs_provider.set_service_fault("host-srv-01", "custom-app", ObservedServiceState.UNKNOWN)
    principal = AuthenticatedPrincipal(user_id="operator-1", tenant_id=TEST_TENANT, roles=["operator"])
    obs = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)

    assert "custom-app" in obs.services
    assert obs.services["custom-app"].state == ObservedServiceState.UNKNOWN
    assert obs.error_category == ObservationErrorCategory.UNKNOWN_SERVICE_STATE


def test_09_malformed_observation_handling(obs_service, obs_provider):
    """9. Verify malformed observation response is safely trapped."""
    obs_provider.set_malformed_response("host-srv-01", True)
    principal = AuthenticatedPrincipal(user_id="operator-1", tenant_id=TEST_TENANT, roles=["operator"])
    obs = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)

    assert obs.status == ObservationStatus.FAILED
    assert obs.error_category == ObservationErrorCategory.MALFORMED_RESPONSE


def test_10_freshness_boundary_exact_threshold():
    """10. Verify freshness boundary: <= 300s is fresh, > 300s is stale."""
    now = datetime.now(timezone.utc)
    fresh_time = now - timedelta(seconds=299)
    stale_time = now - timedelta(seconds=301)

    fresh_obs = HostObservation(
        tenant_id=TEST_TENANT,
        host_id="host-srv-01",
        hostname="srv-01.local",
        status=ObservationStatus.HEALTHY,
        reachability=HostReachability.REACHABLE,
        observed_at=fresh_time,
        freshness_threshold_seconds=300,
        provenance=HostObservationProvenance(
            source="test", provider="test", collector_version="1.0.0",
            collected_at=fresh_time, recorded_at=fresh_time,
        ),
    )
    stale_obs = HostObservation(
        tenant_id=TEST_TENANT,
        host_id="host-srv-01",
        hostname="srv-01.local",
        status=ObservationStatus.HEALTHY,
        reachability=HostReachability.REACHABLE,
        observed_at=stale_time,
        freshness_threshold_seconds=300,
        provenance=HostObservationProvenance(
            source="test", provider="test", collector_version="1.0.0",
            collected_at=stale_time, recorded_at=stale_time,
        ),
    )

    assert fresh_obs.is_fresh is True
    assert stale_obs.is_fresh is False


# ══════════════════════════════════════════════════════════════════════════
# SUITE 2: TENANT ISOLATION, SECURITY & SAFETY INVARIANTS (Tests 11-16)
# ══════════════════════════════════════════════════════════════════════════

def test_11_strict_tenant_isolation_cross_tenant_probe(client, other_tenant_headers):
    """11. Verify strict tenant boundary rejects cross-tenant probe attempts with 404."""
    # Attempt to probe a host owned by TEST_TENANT using other_tenant_headers
    resp = client.post("/api/v1/hosts/host-srv-01/observe", json={}, headers=other_tenant_headers)
    assert resp.status_code == 404
    assert "not found" in resp.json()["detail"].lower()


def test_12_strict_tenant_isolation_cross_tenant_lookup(client, auth_headers, other_tenant_headers):
    """12. Verify cross-tenant observation lookup returns 404 without leaking data."""
    # First, probe as TEST_TENANT
    probe_resp = client.post("/api/v1/hosts/host-srv-01/observe", json={}, headers=auth_headers)
    assert probe_resp.status_code == 200

    # Now attempt to read as OTHER_TENANT
    lookup_resp = client.get("/api/v1/hosts/host-srv-01/observations/latest", headers=other_tenant_headers)
    assert lookup_resp.status_code == 404


def test_13_authorization_viewer_role_allowed_readonly(client, viewer_headers, auth_headers):
    """13. Verify viewer role can read host observations (read-only authority)."""
    # Prime observation as operator
    client.post("/api/v1/hosts/host-srv-01/observe", json={}, headers=auth_headers)

    # Viewer can read
    resp = client.get("/api/v1/hosts/host-srv-01/observations/latest", headers=viewer_headers)
    assert resp.status_code == 200
    assert resp.json()["host_id"] == "host-srv-01"


def test_14_authorization_unauthenticated_rejected(client):
    """14. Verify unauthenticated requests are rejected with 401."""
    resp = client.get("/api/v1/hosts/host-srv-01/observations/latest")
    assert resp.status_code in (401, 403)

    resp_post = client.post("/api/v1/hosts/host-srv-01/observe", json={})
    assert resp_post.status_code in (401, 403)


def test_15_read_only_invariant_zero_dispatch_or_mutation(obs_service):
    """15. Verify host observation never invokes mutation dispatchers or executes shell commands."""
    with patch("subprocess.run") as mock_subproc, \
         patch("subprocess.Popen") as mock_popen:
        principal = AuthenticatedPrincipal(user_id="operator-1", tenant_id=TEST_TENANT, roles=["operator"])
        obs = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)

        assert obs.status == ObservationStatus.HEALTHY
        mock_subproc.assert_not_called()
        mock_popen.assert_not_called()


def test_16_safety_flag_preservation_allow_live_actuation_false():
    """16. Verify non-negotiable safety flags allow_live_host_actuation = False are preserved."""
    from jarvis.application import create_m1_service
    from jarvis.host.pre_dispatch import PreDispatchContractRequest
    service = create_m1_service()

    # PreDispatchContractRequest default-deny actuation safety gate
    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False
    assert getattr(service, "allow_live_canary_actuation", False) is False


# ══════════════════════════════════════════════════════════════════════════
# SUITE 3: FASTAPI ENDPOINTS & TYPED SCHEMA CONTRACTS (Tests 17-22)
# ══════════════════════════════════════════════════════════════════════════

def test_17_get_latest_host_observation_endpoint(client, auth_headers):
    """17. Verify GET /api/v1/hosts/{host_id}/observations/latest endpoint contract."""
    # Probe first
    client.post("/api/v1/hosts/host-srv-01/observe", json={}, headers=auth_headers)

    resp = client.get("/api/v1/hosts/host-srv-01/observations/latest", headers=auth_headers)
    assert resp.status_code == 200
    data = resp.json()
    assert data["host_id"] == "host-srv-01"
    assert data["tenant_id"] == TEST_TENANT
    assert data["reachability"] in ("REACHABLE", "UNREACHABLE", "DEGRADED", "UNKNOWN")
    assert data["status"] in ("HEALTHY", "DEGRADED", "UNHEALTHY", "UNREACHABLE", "STALE", "PARTIAL", "FAILED", "UNKNOWN")
    assert data["is_simulated"] is True
    assert "nginx" in data["services"]
    assert data["health_indicators"]["supervisor_responsive"] is True


def test_18_post_probe_host_endpoint(client, auth_headers):
    """18. Verify POST /api/v1/hosts/{host_id}/observe endpoint triggers live probe."""
    resp = client.post("/api/v1/hosts/host-srv-01/observe", json={"force_fresh": True}, headers=auth_headers)
    assert resp.status_code == 200
    data = resp.json()
    assert data["host_id"] == "host-srv-01"
    assert data["status"] == "HEALTHY"
    assert data["is_fresh"] is True


def test_19_get_service_observation_endpoint(client, auth_headers):
    """19. Verify GET /api/v1/hosts/{host_id}/services/{service_name}/observation endpoint."""
    resp = client.get("/api/v1/hosts/host-srv-01/services/nginx/observation", headers=auth_headers)
    assert resp.status_code == 200
    data = resp.json()
    assert data["service_name"] == "nginx"
    assert data["state"] == "active"
    assert data["sub_state"] == "running"


def test_20_get_list_host_observations_endpoint(client, auth_headers):
    """20. Verify GET /api/v1/hosts/observations returns tenant-scoped portfolio."""
    # Probe two hosts
    client.post("/api/v1/hosts/host-srv-01/observe", json={}, headers=auth_headers)
    client.post("/api/v1/hosts/host-srv-01/observe", json={}, headers=auth_headers)

    resp = client.get("/api/v1/hosts/observations", headers=auth_headers)
    assert resp.status_code == 200
    data = resp.json()
    assert "items" in data
    assert data["total"] >= 1
    assert all(item["tenant_id"] == TEST_TENANT for item in data["items"])


def test_21_api_error_response_sanitization(client, auth_headers):
    """21. Verify error responses are sanitized without revealing internal tracebacks."""
    resp = client.get("/api/v1/hosts/non-existent-host-999/observations/latest", headers=auth_headers)
    assert resp.status_code == 404
    data = resp.json()
    assert "detail" in data
    assert "traceback" not in json.dumps(data).lower()


def test_22_correlation_id_propagation(client, auth_headers):
    """22. Verify correlation ID propagates through request headers into observation provenance."""
    test_corr_id = f"corr-test-{uuid4()}"
    headers = {**auth_headers, "X-Correlation-ID": test_corr_id}
    resp = client.post("/api/v1/hosts/host-srv-01/observe", json={}, headers=headers)
    assert resp.status_code == 200
    data = resp.json()
    assert data["provenance"]["correlation_id"] == test_corr_id


# ══════════════════════════════════════════════════════════════════════════
# SUITE 4: INTEGRATION, AUDIT LINEAGE, UI CONTRACT & CONCURRENCY (Tests 23-28)
# ══════════════════════════════════════════════════════════════════════════

def test_23_ui_contract_and_mission_control_elements():
    """23. Verify Mission Control index.html contains M10.2 Host Telemetry elements."""
    with open("web/index.html", "r") as f:
        html = f.read()

    assert "Host Telemetry &amp; Observable State Probing" in html or "Host Telemetry & Observable State Probing" in html
    assert "renderHostTelemetryMissionControlView" in html
    assert "btn-probe-host" in html
    assert "host-probe-input" in html
    assert "[SIMULATED TELEMETRY]" in html
    assert "telemetry: () => renderHostTelemetryMissionControlView()" in html
    assert "observeHost(" in html
    assert "getLatestHostObservation(" in html


def test_24_audit_event_emission_for_probes(obs_service):
    """24. Verify probing emits structured HOST_OBSERVATION_AUDIT events."""
    principal = AuthenticatedPrincipal(user_id="operator-lead", tenant_id=TEST_TENANT, roles=["operator"])
    obs = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)

    audit_events = obs_service.get_audit_events(TEST_TENANT)
    assert len(audit_events) > 0
    latest_event = audit_events[-1]
    assert latest_event["event_type"] == "HOST_OBSERVATION_AUDIT"
    assert latest_event["host_id"] == "host-srv-01"
    assert latest_event["status"] == obs.status.value
    assert latest_event["caller_id"] == "operator-lead"


def test_25_concurrent_probes_safety(obs_service):
    """25. Verify concurrent probes execute safely without race conditions."""
    from concurrent.futures import ThreadPoolExecutor

    principal = AuthenticatedPrincipal(user_id="operator-1", tenant_id=TEST_TENANT, roles=["operator"])
    hosts = ["host-srv-01", "host-srv-02", "host-srv-01", "host-srv-02"]

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(obs_service.probe_host, TEST_TENANT, h, principal) for h in hosts]
        results = [f.result() for f in futures]

    assert len(results) == 4
    assert all(r.status == ObservationStatus.HEALTHY for r in results)


def test_26_cache_freshness_and_subsequent_probe_update(obs_service, obs_provider):
    """26. Verify subsequent probes update the cached latest observation."""
    principal = AuthenticatedPrincipal(user_id="operator-1", tenant_id=TEST_TENANT, roles=["operator"])

    # Initial probe: healthy
    obs1 = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)
    assert obs1.status == ObservationStatus.HEALTHY
    cached1 = obs_service.get_latest_observation(TEST_TENANT, "host-srv-01")
    assert cached1 is not None
    assert cached1.status == ObservationStatus.HEALTHY

    # Induce degraded fault and re-probe
    obs_provider.set_service_fault("host-srv-01", "nginx", ObservedServiceState.DEGRADED)
    obs2 = obs_service.probe_host(TEST_TENANT, "host-srv-01", principal)
    assert obs2.status == ObservationStatus.DEGRADED

    cached2 = obs_service.get_latest_observation(TEST_TENANT, "host-srv-01")
    assert cached2.status == ObservationStatus.DEGRADED
    assert cached2.observed_at >= cached1.observed_at


def test_27_nonexistent_host_probe_returns_404(client, auth_headers):
    """27. Verify probe on non-existent host returns 404."""
    resp = client.post("/api/v1/hosts/unknown-host-404/observe", json={}, headers=auth_headers)
    assert resp.status_code == 404
    assert "unknown-host-404" in resp.json()["detail"]


def test_28_end_to_end_observation_roundtrip(client, auth_headers):
    """28. Full roundtrip integration test: probe -> query latest -> probe service -> list."""
    # 1. Probe host
    probe_resp = client.post("/api/v1/hosts/host-srv-01/observe", json={}, headers=auth_headers)
    assert probe_resp.status_code == 200
    assert probe_resp.json()["status"] == "HEALTHY"

    # 2. Query latest
    latest_resp = client.get("/api/v1/hosts/host-srv-01/observations/latest", headers=auth_headers)
    assert latest_resp.status_code == 200
    assert latest_resp.json()["host_id"] == "host-srv-01"

    # 3. Probe individual service
    svc_resp = client.get("/api/v1/hosts/host-srv-01/services/nginx/observation", headers=auth_headers)
    assert svc_resp.status_code == 200
    assert svc_resp.json()["state"] == "active"

    # 4. List all observations
    list_resp = client.get("/api/v1/hosts/observations", headers=auth_headers)
    assert list_resp.status_code == 200
    assert list_resp.json()["total"] >= 1
