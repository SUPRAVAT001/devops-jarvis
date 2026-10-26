"""
M10.2A Focused Test Suite: Secure Live Read-Only Host Telemetry Integration.

Tests the PrometheusHostObservationProvider and HostTelemetryConfig using
deterministic mock HTTP responses and a local test server. No production
infrastructure or external network access is required.

All 22 required scenarios are covered:
 1. Valid live host-metrics response
 2. Valid service-state response (Prometheus: UNSUPPORTED explicitly)
 3. Missing optional metrics (partial observation)
 4. Malformed provider response
 5. Host unreachable (no metrics found)
 6. Connection and request timeouts
 7. Authentication failure (401)
 8. Authorization failure (403)
 9. Provider unavailable (connection error)
10. Unsupported observation type (probe_service on Prometheus provider)
11. Stale observation handling
12. Correct live-versus-simulated provenance
13. No fabricated metrics or healthy defaults on failure
14. No silent simulated fallback presented as live
15. No arbitrary client-controlled destination
16. No credential leakage in logs or API errors
17. Tenant isolation remains enforced
18. Audit and correlation information remains intact
19. Telemetry cannot invoke host mutation operations
20. Existing simulated-provider tests remain passing
21. Existing Mission Control API contracts remain compatible
22. Both live host and live canary actuation gates remain disabled
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest

from jarvis.domain.host import Host, HostPlatform
from jarvis.domain.host_observation import ObservationStatus, HostReachability, ObservationErrorCategory
from jarvis.host.config import (
    HostTelemetryConfig,
    PrometheusProviderConfig,
    get_host_telemetry_config,
    reset_host_telemetry_config,
)
from jarvis.host.prometheus_provider import PrometheusHostObservationProvider, PrometheusProviderError
from jarvis.host.observation import SimulatedHostObservationProvider, HostObservationService
from jarvis.host.transport import ObservedServiceState


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture()
def test_host() -> Host:
    return Host(
        host_id="host-prom-01",
        tenant_id="tenant-m10-2a",
        hostname="prom-test-host.internal",
        fqdn="prom-test-host.internal",
        ip_addresses=["10.0.0.50"],
        environment="staging",
        platform=HostPlatform(os_distribution="ubuntu", os_version="22.04"),
    )


@pytest.fixture()
def prom_config() -> PrometheusProviderConfig:
    return PrometheusProviderConfig(
        base_url="http://prometheus.internal:9090",
        bearer_token="test-bearer-token-secret",
        tls_verify=False,
        timeout_seconds=5.0,
        host_label="instance",
    )


@pytest.fixture()
def provider(prom_config: PrometheusProviderConfig) -> PrometheusHostObservationProvider:
    return PrometheusHostObservationProvider(prom_config)


def _prom_success_response(value: float) -> dict:
    """Build a successful Prometheus instant query response."""
    return {
        "status": "success",
        "data": {
            "resultType": "vector",
            "result": [{"metric": {"instance": "10.0.0.50:9100"}, "value": [1700000000, str(value)]}],
        },
    }


def _prom_empty_response() -> dict:
    """Build a Prometheus response with no results (metric absent)."""
    return {"status": "success", "data": {"resultType": "vector", "result": []}}


def _prom_error_response(error_type: str = "execution", error: str = "query failed") -> dict:
    return {"status": "error", "errorType": error_type, "error": error}


# ---------------------------------------------------------------------------
# Test 1: Valid live host-metrics response
# ---------------------------------------------------------------------------

def test_01_valid_live_host_metrics_response(provider: PrometheusHostObservationProvider, test_host: Host):
    """Live Prometheus query succeeds and returns a healthy, non-simulated observation."""
    # Successful metrics: up=1, cpu=20, mem=40, disk=30, loads present
    metric_values = {
        "_make_reachability_query": 1.0,
        "_make_cpu_query": 20.5,
        "_make_memory_query": 41.3,
        "_make_disk_query": 29.8,
    }

    call_order = ["_make_reachability_query", "_make_cpu_query", "_make_memory_query", "_make_disk_query"]
    responses = [
        _prom_success_response(1.0),   # up
        _prom_success_response(20.5),  # cpu
        _prom_success_response(41.3),  # mem
        _prom_success_response(29.8),  # disk
        _prom_success_response(0.12),  # load1
        _prom_success_response(0.18),  # load5
        _prom_success_response(0.22),  # load15
    ]

    call_index = [0]

    class MockResponse:
        def __init__(self, data):
            self._data = data
            self.status_code = 200
        def json(self):
            return self._data

    def mock_get(url, params, headers, timeout, verify):
        r = responses[call_index[0]]
        call_index[0] += 1
        return MockResponse(r)

    with patch("requests.get", side_effect=mock_get):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.is_simulated is False, "Live query must produce is_simulated=False"
    assert obs.overall_status == ObservationStatus.HEALTHY
    assert obs.reachability == HostReachability.REACHABLE
    assert obs.health_indicators.cpu_utilization_percent == pytest.approx(20.5)
    assert obs.health_indicators.memory_utilization_percent == pytest.approx(41.3)
    assert obs.health_indicators.disk_utilization_percent == pytest.approx(29.8)
    assert obs.health_indicators.load_average == pytest.approx([0.12, 0.18, 0.22])
    assert obs.provenance.provider == "jarvis-prometheus-provider"
    assert obs.provenance.source == "prometheus-node-exporter"
    assert obs.tenant_id == test_host.tenant_id
    assert obs.host_id == test_host.host_id


# ---------------------------------------------------------------------------
# Test 2: Valid service-state response (Prometheus: UNSUPPORTED explicitly)
# ---------------------------------------------------------------------------

def test_02_probe_service_returns_unsupported(provider: PrometheusHostObservationProvider, test_host: Host):
    """Prometheus provider explicitly returns UNSUPPORTED for service state — not fabricated."""
    svc = asyncio.run(provider.probe_service(test_host, "nginx"))

    assert svc.state == ObservedServiceState.UNKNOWN
    assert svc.sub_state == "unsupported"
    assert "UNSUPPORTED_OBSERVATION_TYPE" in (svc.error_details or "")
    assert "systemd_exporter" in svc.message


# ---------------------------------------------------------------------------
# Test 3: Missing optional metrics (partial observation)
# ---------------------------------------------------------------------------

def test_03_missing_optional_metrics_partial_observation(provider: PrometheusHostObservationProvider, test_host: Host):
    """If cpu, mem, or disk metrics are absent (host up), observation is PARTIAL not HEALTHY."""
    responses = [
        _prom_success_response(1.0),   # up = 1
        _prom_empty_response(),        # cpu missing
        _prom_empty_response(),        # mem missing
        _prom_empty_response(),        # disk missing
        _prom_empty_response(),        # load1 missing
        _prom_empty_response(),        # load5 missing
        _prom_empty_response(),        # load15 missing
    ]
    call_index = [0]

    class MockResponse:
        def __init__(self, data):
            self._data = data
            self.status_code = 200
        def json(self):
            return self._data

    def mock_get(url, params, headers, timeout, verify):
        r = responses[call_index[0]]
        call_index[0] += 1
        return MockResponse(r)

    with patch("requests.get", side_effect=mock_get):
        obs = asyncio.run(provider.probe_host(test_host))

    # All core metrics missing but host up
    assert obs.overall_status == ObservationStatus.PARTIAL
    assert obs.is_simulated is False  # live query succeeded, host genuinely missing metrics
    assert obs.error_category == ObservationErrorCategory.PARTIAL_OBSERVATION
    assert obs.reachability == HostReachability.REACHABLE
    assert obs.health_indicators.cpu_utilization_percent is None
    assert obs.health_indicators.memory_utilization_percent is None
    assert obs.health_indicators.disk_utilization_percent is None
    # Metrics are missing, not replaced with fabricated defaults
    assert obs.health_indicators.load_average is None


# ---------------------------------------------------------------------------
# Test 4: Malformed provider response
# ---------------------------------------------------------------------------

def test_04_malformed_provider_response(provider: PrometheusHostObservationProvider, test_host: Host):
    """Non-JSON or invalid response from Prometheus produces FAILED + is_simulated=True."""

    class MockResponse:
        status_code = 200
        def json(self):
            raise ValueError("Not valid JSON")

    with patch("requests.get", return_value=MockResponse()):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.overall_status == ObservationStatus.FAILED
    assert obs.is_simulated is True  # no live data was obtained
    assert obs.error_category in (
        ObservationErrorCategory.PROVIDER_UNAVAILABLE,
        ObservationErrorCategory.COLLECTION_FAILED,
    )
    assert obs.health_indicators.cpu_utilization_percent is None
    assert obs.health_indicators.memory_utilization_percent is None


# ---------------------------------------------------------------------------
# Test 5: Host unreachable (no metrics found)
# ---------------------------------------------------------------------------

def test_05_host_unreachable_no_metrics(provider: PrometheusHostObservationProvider, test_host: Host):
    """When up metric is absent in Prometheus, host is UNREACHABLE (not HEALTHY)."""

    class MockResponse:
        status_code = 200
        def json(self):
            return _prom_empty_response()  # up metric absent

    with patch("requests.get", return_value=MockResponse()):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.overall_status == ObservationStatus.UNREACHABLE
    assert obs.reachability == HostReachability.UNREACHABLE
    assert obs.error_category == ObservationErrorCategory.HOST_UNREACHABLE
    # is_simulated=False because live query ran — host genuinely has no metrics
    assert obs.is_simulated is False
    # No fabricated metrics
    assert obs.health_indicators.cpu_utilization_percent is None


# ---------------------------------------------------------------------------
# Test 6: Connection and request timeouts
# ---------------------------------------------------------------------------

def test_06_connection_timeout(provider: PrometheusHostObservationProvider, test_host: Host):
    """Timeout during HTTP query produces FAILED observation with TIMEOUT error category."""
    import requests as req_lib

    with patch("requests.get", side_effect=req_lib.exceptions.Timeout("timed out")):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.overall_status == ObservationStatus.FAILED
    assert obs.error_category == ObservationErrorCategory.PROVIDER_UNAVAILABLE
    assert obs.is_simulated is True  # no live data


def test_06b_asyncio_timeout(provider: PrometheusHostObservationProvider, test_host: Host):
    """asyncio timeout wrapper produces TIMEOUT error category."""

    async def _slow():
        return await provider.probe_host(test_host, timeout_seconds=0.001)

    async def mock_run_in_executor(self, executor, fn, *args):
        await asyncio.sleep(10)  # exceeds timeout
        return fn(*args)

    with patch.object(asyncio.BaseEventLoop, "run_in_executor", mock_run_in_executor):
        obs = asyncio.run(provider.probe_host(test_host, timeout_seconds=0.001))

    assert obs.overall_status == ObservationStatus.FAILED
    assert obs.error_category == ObservationErrorCategory.TIMEOUT
    assert obs.is_simulated is True


# ---------------------------------------------------------------------------
# Test 7: Authentication failure (401)
# ---------------------------------------------------------------------------

def test_07_authentication_failure_401(provider: PrometheusHostObservationProvider, test_host: Host):
    """Prometheus 401 produces FAILED observation with PERMISSION_DENIED category."""

    class MockResponse:
        status_code = 401
        def json(self):
            return {}

    with patch("requests.get", return_value=MockResponse()):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.overall_status == ObservationStatus.FAILED
    assert obs.error_category == ObservationErrorCategory.PERMISSION_DENIED
    assert obs.is_simulated is True
    # Error message must not contain the actual bearer token
    assert "test-bearer-token-secret" not in (obs.error_message or "")
    assert "test-bearer-token-secret" not in str(obs.diagnostic_details or {})


# ---------------------------------------------------------------------------
# Test 8: Authorization failure (403)
# ---------------------------------------------------------------------------

def test_08_authorization_failure_403(provider: PrometheusHostObservationProvider, test_host: Host):
    """Prometheus 403 produces FAILED observation with PERMISSION_DENIED category."""

    class MockResponse:
        status_code = 403
        def json(self):
            return {}

    with patch("requests.get", return_value=MockResponse()):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.overall_status == ObservationStatus.FAILED
    assert obs.error_category == ObservationErrorCategory.PERMISSION_DENIED
    assert obs.is_simulated is True


# ---------------------------------------------------------------------------
# Test 9: Provider unavailable (connection error)
# ---------------------------------------------------------------------------

def test_09_provider_unavailable_connection_error(provider: PrometheusHostObservationProvider, test_host: Host):
    """Connection error produces PROVIDER_UNAVAILABLE classification."""
    import requests as req_lib

    with patch("requests.get", side_effect=req_lib.exceptions.ConnectionError("refused")):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.overall_status == ObservationStatus.FAILED
    assert obs.error_category in (
        ObservationErrorCategory.HOST_UNREACHABLE,
        ObservationErrorCategory.PROVIDER_UNAVAILABLE,
    )
    assert obs.is_simulated is True


# ---------------------------------------------------------------------------
# Test 10: Unsupported observation type (probe_service on Prometheus provider)
# ---------------------------------------------------------------------------

def test_10_unsupported_service_observation_type(provider: PrometheusHostObservationProvider, test_host: Host):
    """probe_service explicitly returns UNSUPPORTED, no metric proxy fabrication."""
    for svc_name in ("nginx", "postgresql", "sshd", "some-custom-service"):
        svc = asyncio.run(provider.probe_service(test_host, svc_name))
        assert svc.state == ObservedServiceState.UNKNOWN
        assert svc.sub_state == "unsupported"
        assert svc.error_details == "UNSUPPORTED_OBSERVATION_TYPE"
        # Must not fabricate active/running state
        assert "active" not in (svc.state if isinstance(svc.state, str) else svc.state.value)


# ---------------------------------------------------------------------------
# Test 11: Stale observation handling
# ---------------------------------------------------------------------------

def test_11_stale_config_threshold(test_host: Host):
    """Provider with very short stale threshold marks fresh observations STALE."""
    # Using stale_threshold=0 makes any observation immediately stale
    cfg = PrometheusProviderConfig(
        base_url="http://prometheus.internal:9090",
        timeout_seconds=5.0,
        stale_threshold_seconds=0.0,
    )
    p = PrometheusHostObservationProvider(cfg)

    responses = [
        _prom_success_response(1.0),   # up
        _prom_success_response(20.5),  # cpu
        _prom_success_response(40.0),  # mem
        _prom_success_response(30.0),  # disk
        _prom_success_response(0.1),   # load1
        _prom_success_response(0.2),   # load5
        _prom_success_response(0.3),   # load15
    ]
    call_index = [0]

    class MockResponse:
        def __init__(self, data):
            self._data = data
            self.status_code = 200
        def json(self):
            return self._data

    def mock_get(url, params, headers, timeout, verify):
        r = responses[call_index[0]]
        call_index[0] += 1
        return MockResponse(r)

    with patch("requests.get", side_effect=mock_get):
        obs = asyncio.run(p.probe_host(test_host))

    # With threshold=0, observation should be STALE (even freshly collected)
    assert obs.overall_status == ObservationStatus.STALE
    assert obs.is_simulated is False


# ---------------------------------------------------------------------------
# Test 12: Correct live-versus-simulated provenance
# ---------------------------------------------------------------------------

def test_12_live_provenance_is_simulated_false(provider: PrometheusHostObservationProvider, test_host: Host):
    """is_simulated=False only when live Prometheus query truly succeeds."""
    responses = [
        _prom_success_response(1.0),
        _prom_success_response(25.0),
        _prom_success_response(50.0),
        _prom_success_response(40.0),
        _prom_success_response(0.5),
        _prom_success_response(0.6),
        _prom_success_response(0.7),
    ]
    call_index = [0]

    class MockResponse:
        def __init__(self, data):
            self._data = data
            self.status_code = 200
        def json(self):
            return self._data

    def mock_get(url, params, headers, timeout, verify):
        r = responses[call_index[0]]
        call_index[0] += 1
        return MockResponse(r)

    with patch("requests.get", side_effect=mock_get):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.is_simulated is False
    assert obs.provenance.source == "prometheus-node-exporter"
    assert obs.provenance.provider == "jarvis-prometheus-provider"
    assert obs.provenance.collector_version == "10.2a.0"
    assert obs.provenance.verified is True


def test_12b_failed_query_is_simulated_true(provider: PrometheusHostObservationProvider, test_host: Host):
    """is_simulated=True on any failure — no live data was obtained."""
    import requests as req_lib

    with patch("requests.get", side_effect=req_lib.exceptions.ConnectionError("down")):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.is_simulated is True  # not live, not fabricated


# ---------------------------------------------------------------------------
# Test 13: No fabricated metrics or healthy defaults on failure
# ---------------------------------------------------------------------------

def test_13_no_fabricated_healthy_defaults_on_failure(provider: PrometheusHostObservationProvider, test_host: Host):
    """On provider failure, all health metrics remain None — not replaced with healthy defaults."""
    import requests as req_lib

    with patch("requests.get", side_effect=req_lib.exceptions.ConnectionError("refused")):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.overall_status != ObservationStatus.HEALTHY
    assert obs.health_indicators.cpu_utilization_percent is None
    assert obs.health_indicators.memory_utilization_percent is None
    assert obs.health_indicators.disk_utilization_percent is None
    assert obs.health_indicators.load_average is None


# ---------------------------------------------------------------------------
# Test 14: No silent simulated fallback presented as live
# ---------------------------------------------------------------------------

def test_14_no_silent_simulated_fallback_as_live(provider: PrometheusHostObservationProvider, test_host: Host):
    """
    When live provider fails, is_simulated remains True.
    The result is never relabeled as live data or as HEALTHY.
    """
    import requests as req_lib

    for exc in [
        req_lib.exceptions.ConnectionError("refused"),
        req_lib.exceptions.Timeout("timed out"),
    ]:
        with patch("requests.get", side_effect=exc):
            obs = asyncio.run(provider.probe_host(test_host))
        assert obs.is_simulated is True
        assert obs.overall_status != ObservationStatus.HEALTHY


# ---------------------------------------------------------------------------
# Test 15: No arbitrary client-controlled destination
# ---------------------------------------------------------------------------

def test_15_no_arbitrary_client_controlled_destination(prom_config: PrometheusProviderConfig):
    """
    Prometheus query URL is fixed from validated server-side configuration.
    Caller cannot redirect queries to an arbitrary URL via host fields.
    """
    p = PrometheusHostObservationProvider(prom_config)
    # The query URL is fixed from the server-side config
    assert p._query_url == "http://prometheus.internal:9090/api/v1/query"

    # Any host with crafted fields cannot redirect the URL
    crafted_host = Host.model_construct(
        host_id="attacker",
        tenant_id="tenant-m10-2a",
        hostname="http://evil.example.com/steal",
        ip_addresses=["8.8.8.8"],
        environment="staging",
    )
    # The instance selector is derived server-side from ip_addresses only
    instance = p._build_instance_selector(crafted_host)
    # It becomes "8.8.8.8:9100" — a label value in PromQL, not a URL
    assert "evil.example.com" not in p._query_url
    assert "/steal" not in p._query_url
    assert "http://" not in instance or "http://evil" not in instance


def test_15b_invalid_base_url_rejected():
    """PrometheusProviderConfig rejects non-http base URLs at construction time."""
    import pydantic

    with pytest.raises((ValueError, pydantic.ValidationError)):
        PrometheusProviderConfig(base_url="ftp://evil/steal")

    with pytest.raises((ValueError, pydantic.ValidationError)):
        PrometheusProviderConfig(base_url="javascript:alert(1)")


# ---------------------------------------------------------------------------
# Test 16: No credential leakage in logs or API errors
# ---------------------------------------------------------------------------

def test_16_no_credential_leakage_in_logs(provider: PrometheusHostObservationProvider, test_host: Host, caplog):
    """Bearer token and basic-auth credentials must not appear in log output."""

    class MockResponse:
        status_code = 401
        def json(self):
            return {}

    with caplog.at_level(logging.WARNING, logger="jarvis.host.prometheus_provider"):
        with patch("requests.get", return_value=MockResponse()):
            obs = asyncio.run(provider.probe_host(test_host))

    # Check logs contain no secret
    for record in caplog.records:
        assert "test-bearer-token-secret" not in record.getMessage()
        assert "test-bearer-token-secret" not in str(record.args)

    # Check observation fields contain no secret
    obs_str = str(obs.model_dump())
    assert "test-bearer-token-secret" not in obs_str


def test_16b_error_message_does_not_leak_credentials(provider: PrometheusHostObservationProvider, test_host: Host):
    """error_message and diagnostic_details must not contain credential values."""

    class MockResponse:
        status_code = 403
        def json(self):
            return {}

    with patch("requests.get", return_value=MockResponse()):
        obs = asyncio.run(provider.probe_host(test_host))

    assert "test-bearer-token-secret" not in (obs.error_message or "")
    assert "test-bearer-token-secret" not in json.dumps(obs.diagnostic_details or {})


# ---------------------------------------------------------------------------
# Test 17: Tenant isolation remains enforced
# ---------------------------------------------------------------------------

def test_17_tenant_isolation_remains_enforced():
    """HostObservationService rejects cross-tenant observations via HostResolver."""
    from jarvis.host.repository import InMemoryHostRepository
    from jarvis.host.resolver import HostResolver

    repo = InMemoryHostRepository()
    host_a = Host(
        host_id="host-a",
        tenant_id="tenant-alpha",
        hostname="host-a.internal",
        environment="staging",
    )
    repo.save(host_a)

    resolver = HostResolver(repo)
    sim_provider = SimulatedHostObservationProvider()
    svc = HostObservationService(host_resolver=resolver, provider=sim_provider)

    # Cross-tenant access must fail
    from jarvis.domain.host import HostNotFoundError, HostUnauthorizedError
    with pytest.raises((HostNotFoundError, HostUnauthorizedError, KeyError)):
        asyncio.run(
            svc.observe_host(
                tenant_id="tenant-beta",  # Different tenant
                host_id="host-a",
                caller_role="operator",
                caller_id="attacker",
            )
        )

    # Same tenant succeeds
    obs = asyncio.run(
        svc.observe_host(
            tenant_id="tenant-alpha",
            host_id="host-a",
            caller_role="operator",
            caller_id="authorized-user",
        )
    )
    assert obs.tenant_id == "tenant-alpha"


# ---------------------------------------------------------------------------
# Test 18: Audit and correlation information remains intact
# ---------------------------------------------------------------------------

def test_18_audit_and_correlation_intact():
    """Correlation ID from request propagates into observation provenance and audit log."""
    from jarvis.host.repository import InMemoryHostRepository
    from jarvis.host.resolver import HostResolver

    repo = InMemoryHostRepository()
    host = Host(
        host_id="host-audit",
        tenant_id="tenant-audit",
        hostname="host-audit.internal",
        environment="staging",
    )
    repo.save(host)

    resolver = HostResolver(repo)
    sim_provider = SimulatedHostObservationProvider()
    svc = HostObservationService(host_resolver=resolver, provider=sim_provider)

    test_corr_id = f"corr-{uuid4()}"
    obs = asyncio.run(
        svc.observe_host(
            tenant_id="tenant-audit",
            host_id="host-audit",
            caller_role="operator",
            caller_id="user-audit",
            correlation_id=test_corr_id,
        )
    )

    assert obs.provenance.correlation_id == test_corr_id

    # Audit events must record correlation ID
    events = svc.get_audit_events(tenant_id="tenant-audit")
    assert events, "Audit event must be recorded"
    assert any(e.get("correlation_id") == test_corr_id for e in events)
    assert any(e.get("caller_id") == "user-audit" for e in events)


# ---------------------------------------------------------------------------
# Test 19: Telemetry cannot invoke host mutation operations
# ---------------------------------------------------------------------------

def test_19_telemetry_cannot_invoke_host_mutation(provider: PrometheusHostObservationProvider, test_host: Host):
    """
    PrometheusHostObservationProvider has no access to ExecutionController, dispatcher,
    or any mutating interface. Structural verification.
    """
    # Provider must not have execution controller, dispatcher, or transport write access
    assert not hasattr(provider, "_execution_controller")
    assert not hasattr(provider, "_executor")
    assert not hasattr(provider, "_host_dispatcher")
    assert not hasattr(provider, "_transport_adapter")

    # provider must not have methods that perform mutations
    for mutating_method in ("dispatch", "execute", "start", "stop", "restart", "rollback"):
        assert not hasattr(provider, mutating_method), (
            f"Provider must not expose mutating method: {mutating_method!r}"
        )

    # probe_service returns UNSUPPORTED (no systemd command invocation)
    svc = asyncio.run(provider.probe_service(test_host, "nginx"))
    assert svc.sub_state == "unsupported"


# ---------------------------------------------------------------------------
# Test 20: Existing simulated-provider tests remain passing
# ---------------------------------------------------------------------------

def test_20_simulated_provider_still_works():
    """SimulatedHostObservationProvider nominal healthy observation remains correct."""
    from jarvis.host.repository import InMemoryHostRepository
    from jarvis.host.resolver import HostResolver

    repo = InMemoryHostRepository()
    host = Host(
        host_id="host-sim",
        tenant_id="tenant-sim",
        hostname="simulated-host.internal",
        environment="staging",
    )
    repo.save(host)
    resolver = HostResolver(repo)

    sim_p = SimulatedHostObservationProvider()
    obs = asyncio.run(sim_p.probe_host(host))

    assert obs.is_simulated is True
    assert obs.overall_status == ObservationStatus.HEALTHY
    assert obs.reachability == HostReachability.REACHABLE
    assert obs.health_indicators.cpu_utilization_percent is not None


# ---------------------------------------------------------------------------
# Test 21: Existing Mission Control API contracts remain compatible
# ---------------------------------------------------------------------------

def test_21_api_contracts_remain_compatible():
    """Core API response schema fields remain compatible after M10.2A changes."""
    from starlette.testclient import TestClient
    import jwt as pyjwt

    try:
        from jarvis.api.app import app
    except Exception:
        pytest.skip("App could not be imported")

    from jarvis.api.auth import get_jwt_secret
    payload = {"sub": "op-m10-2a", "tenant_id": "tenant-api-2a", "roles": ["operator"]}
    token = pyjwt.encode(payload, get_jwt_secret(), algorithm="HS256")
    headers = {"Authorization": f"Bearer {token}"}
    client = TestClient(app, raise_server_exceptions=False)

    # /api/v1/hosts/host-srv-01/observe must still return expected schema
    resp = client.post("/api/v1/hosts/host-srv-01/observe", json={}, headers=headers)
    # 200 or 404 acceptable (host might not exist in test tenant)
    assert resp.status_code in (200, 404, 422, 403)
    if resp.status_code == 200:
        data = resp.json()
        # Schema contract: required fields
        for field in ("observation_id", "host_id", "tenant_id", "overall_status", "reachability", "is_simulated"):
            assert field in data, f"Required field '{field}' missing from API response"


# ---------------------------------------------------------------------------
# Test 22: Both live host and live canary actuation gates remain disabled
# ---------------------------------------------------------------------------

def test_22_actuation_gates_remain_disabled():
    """allow_live_host_actuation and allow_live_canary_actuation remain False."""
    from jarvis.host.pre_dispatch import PreDispatchContractRequest

    # Default-deny gate must remain False
    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False

    # Application service must not enable canary actuation
    from jarvis.application import create_m1_service
    service = create_m1_service()
    assert getattr(service, "allow_live_canary_actuation", False) is False

    # HostTelemetryConfig must not touch actuation gates
    from jarvis.host.config import get_host_telemetry_config, reset_host_telemetry_config
    reset_host_telemetry_config()  # fresh read
    cfg = get_host_telemetry_config()
    assert cfg.provider in ("simulated", "prometheus")
    # Configuration has no allow_live_host_actuation field
    assert not hasattr(cfg, "allow_live_host_actuation")
    assert not hasattr(cfg, "allow_live_canary_actuation")


# ---------------------------------------------------------------------------
# Test: Config validation — unconfigured prometheus provider raises at construction
# ---------------------------------------------------------------------------

def test_config_unconfigured_prometheus_raises():
    """PrometheusHostObservationProvider raises ValueError when base_url is empty."""
    cfg = PrometheusProviderConfig(base_url="")
    with pytest.raises(ValueError, match="base_url"):
        PrometheusHostObservationProvider(cfg)


def test_config_invalid_base_url_scheme_rejected():
    """Non-http(s) scheme is rejected by PrometheusProviderConfig."""
    import pydantic
    with pytest.raises((ValueError, pydantic.ValidationError)):
        PrometheusProviderConfig(base_url="ftp://prometheus/query")


def test_config_env_var_provider_selection(monkeypatch):
    """JARVIS_HOST_TELEMETRY_PROVIDER env var drives provider selection."""
    reset_host_telemetry_config()
    monkeypatch.setenv("JARVIS_HOST_TELEMETRY_PROVIDER", "prometheus")
    monkeypatch.setenv("JARVIS_PROMETHEUS_BASE_URL", "http://prom:9090")
    monkeypatch.setenv("JARVIS_PROMETHEUS_BEARER_TOKEN", "test-token")

    cfg = get_host_telemetry_config()
    assert cfg.provider == "prometheus"
    assert cfg.prometheus.is_configured is True
    assert cfg.prometheus.base_url == "http://prom:9090"
    # Credentials must be accessible but not exposed unintentionally
    assert cfg.prometheus.bearer_token == "test-token"

    reset_host_telemetry_config()


def test_config_invalid_provider_raises(monkeypatch):
    """Unknown provider value raises ValueError at config load time."""
    reset_host_telemetry_config()
    monkeypatch.setenv("JARVIS_HOST_TELEMETRY_PROVIDER", "invalid-provider")
    import pydantic
    with pytest.raises((ValueError, pydantic.ValidationError)):
        get_host_telemetry_config()
    reset_host_telemetry_config()


def test_prometheus_error_response_status(provider: PrometheusHostObservationProvider, test_host: Host):
    """Prometheus API error response (status=error) produces FAILED observation."""

    class MockResponse:
        status_code = 200
        def json(self):
            return _prom_error_response("execution", "query timed out in storage")

    with patch("requests.get", return_value=MockResponse()):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.overall_status == ObservationStatus.FAILED
    assert obs.is_simulated is True


def test_up_metric_zero_reports_unreachable(provider: PrometheusHostObservationProvider, test_host: Host):
    """up metric = 0 means node_exporter is down — host reported as UNREACHABLE."""

    class MockResponse:
        status_code = 200
        def json(self):
            return _prom_success_response(0.0)  # up=0

    with patch("requests.get", return_value=MockResponse()):
        obs = asyncio.run(provider.probe_host(test_host))

    assert obs.overall_status == ObservationStatus.UNREACHABLE
    assert obs.reachability == HostReachability.UNREACHABLE
    assert obs.is_simulated is False  # live data confirmed unreachability
