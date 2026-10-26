"""
Prometheus-backed read-only host observation provider for DevOps Jarvis M10.2A.

Security contract:
  - Read-only: only Prometheus query API endpoints are used (no write or admin).
  - No arbitrary destination selection: the Prometheus base URL is validated and
    comes exclusively from server-side configuration, never from client input.
  - No credentials are logged or exposed in API error responses.
  - No service mutations, no host actuation, no shell or subprocess execution.
  - allow_live_host_actuation and allow_live_canary_actuation remain False.
  - is_simulated=True unless a live Prometheus query succeeds; no silent fallback.
  - Service-level state (systemd unit states) is NOT available via Prometheus
    metrics alone; probe_service returns UNSUPPORTED rather than fabricating state.

Prometheus metric queries:
  CPU:    node_cpu_seconds_total (rate aggregation)
  Memory: node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes
  Disk:   node_filesystem_avail_bytes / node_filesystem_size_bytes (root fs)
  Load:   node_load1, node_load5, node_load15
  Reachability: probe using up{job="node"} or presence of any node_* metric
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

from jarvis.domain.host import Host
from jarvis.domain.host_observation import (
    HostHealthIndicators,
    HostObservation,
    HostObservationProvenance,
    HostReachability,
    ObservationErrorCategory,
    ObservationStatus,
    ServiceObservation,
)
from jarvis.host.transport import ObservedServiceState
import requests as _requests_lib

from jarvis.host.config import PrometheusProviderConfig

logger = logging.getLogger("jarvis.host.prometheus_provider")

_COLLECTOR_ID = "jarvis-prometheus-provider"
_COLLECTOR_VERSION = "10.2a.0"


def _redact(s: str) -> str:
    """Return a redacted representation of a secret string for logging."""
    if not s:
        return "<unset>"
    return f"<{len(s)} chars>"


class PrometheusProviderError(Exception):
    """Raised when the Prometheus transport encounters an unrecoverable error."""


class PrometheusHostObservationProvider:
    """
    Concrete read-only host telemetry provider backed by a Prometheus server.

    Capabilities:
    - probe_host:    Queries node_exporter metrics to derive CPU, memory, disk,
                     load average, and reachability. Sets is_simulated=False only
                     on successful live queries.
    - probe_service: Returns UNSUPPORTED; Prometheus exposes metrics, not systemd
                     unit states. Service-level health must use a dedicated exporter.

    Security guarantees:
    - Only Prometheus query API is called; no write or admin APIs.
    - Prometheus base URL is validated and sourced exclusively from server config.
    - Credentials are injected via Authorization header; never logged or surfaced.
    - No subprocess, SSH, shell, or arbitrary network connection.
    - TLS verification is on by default and only disabled via explicit server config.
    - Request timeouts are strictly enforced per query.
    """

    def __init__(self, config: PrometheusProviderConfig) -> None:
        if not config.is_configured:
            raise ValueError(
                "PrometheusHostObservationProvider requires a configured base_url. "
                "Set JARVIS_PROMETHEUS_BASE_URL in the environment to enable live telemetry."
            )
        self._config = config
        self._query_url = f"{config.base_url}/api/v1/query"

        # Build headers once; credentials never logged
        self._headers: dict[str, str] = {"Accept": "application/json"}
        if config.bearer_token:
            self._headers["Authorization"] = f"Bearer {config.bearer_token}"
            logger.debug(
                "PrometheusHostObservationProvider: Bearer token configured (%s).",
                _redact(config.bearer_token),
            )
        elif config.basic_user:
            import base64
            raw = f"{config.basic_user}:{config.basic_pass}".encode()
            self._headers["Authorization"] = f"Basic {base64.b64encode(raw).decode()}"
            logger.debug(
                "PrometheusHostObservationProvider: Basic auth configured for user %r.",
                config.basic_user,
            )

        self._auth = None
        # For requests library we use auth tuple if basic_auth, otherwise None
        # (already encoded in Authorization header above)

    def _query(self, promql: str, host_instance: str) -> float | None:
        """
        Execute a single PromQL instant query and return the scalar float result,
        or None if the metric is absent, the query fails, or the response is malformed.

        This method never logs credential values or raw authorization headers.
        """
        req_lib = _requests_lib  # module-level alias; patched as jarvis.host.prometheus_provider._requests_lib

        params = {"query": promql}
        try:
            resp = req_lib.get(
                self._query_url,
                params=params,
                headers=self._headers,
                timeout=self._config.timeout_seconds,
                verify=self._config.tls_verify,
            )
        except req_lib.exceptions.Timeout as exc:
            raise PrometheusProviderError(f"Connection timeout: {exc}") from exc
        except req_lib.exceptions.SSLError as exc:
            raise PrometheusProviderError(f"TLS verification failed: {exc}") from exc
        except req_lib.exceptions.ConnectionError as exc:
            raise PrometheusProviderError(f"Connection error: {exc}") from exc
        except req_lib.exceptions.RequestException as exc:
            raise PrometheusProviderError(f"HTTP request failed: {exc}") from exc

        if resp.status_code == 401:
            raise PrometheusProviderError(
                "Prometheus returned 401 Unauthorized. Check JARVIS_PROMETHEUS_BEARER_TOKEN "
                "or JARVIS_PROMETHEUS_BASIC_USER/PASS configuration."
            )
        if resp.status_code == 403:
            raise PrometheusProviderError(
                "Prometheus returned 403 Forbidden. The configured credential lacks read access."
            )
        if resp.status_code != 200:
            raise PrometheusProviderError(
                f"Prometheus returned unexpected status {resp.status_code}."
            )

        try:
            payload = resp.json()
        except Exception as exc:
            raise PrometheusProviderError(f"Malformed JSON response from Prometheus: {exc}") from exc

        if payload.get("status") != "success":
            error_type = payload.get("errorType", "unknown")
            error_msg = payload.get("error", "unknown error")
            raise PrometheusProviderError(
                f"Prometheus query failed [{error_type}]: {error_msg}"
            )

        results = payload.get("data", {}).get("result", [])
        if not results:
            return None

        try:
            # result[0].value = [timestamp, value_str]
            return float(results[0]["value"][1])
        except (KeyError, IndexError, TypeError, ValueError):
            return None

    def _build_instance_selector(self, host: Host) -> str:
        """
        Derive the Prometheus instance label value for the host.

        Priority:
        1. First IP address (with default node_exporter port :9100)
        2. FQDN with :9100
        3. hostname with :9100

        The selector is composed server-side from validated host inventory data,
        not from any client-supplied value.
        """
        if host.ip_addresses:
            addr = host.ip_addresses[0]
        elif host.fqdn:
            addr = host.fqdn
        else:
            addr = host.hostname

        # If the address already has a port, use as-is
        if ":" in addr and not addr.startswith("["):
            return addr
        return f"{addr}:9100"

    def _make_cpu_query(self, instance: str) -> str:
        """PromQL for CPU utilization (1-idle)."""
        label = self._config.host_label
        return (
            f'(1 - avg by({label}) (rate(node_cpu_seconds_total{{{label}="{instance}",mode="idle"}}[5m]))) * 100'
        )

    def _make_memory_query(self, instance: str) -> str:
        """PromQL for memory utilization percent."""
        label = self._config.host_label
        return (
            f'(1 - (node_memory_MemAvailable_bytes{{{label}="{instance}"}} / '
            f'node_memory_MemTotal_bytes{{{label}="{instance}"}})) * 100'
        )

    def _make_disk_query(self, instance: str) -> str:
        """PromQL for root filesystem utilization percent."""
        label = self._config.host_label
        return (
            f'(1 - (node_filesystem_avail_bytes{{{label}="{instance}",mountpoint="/"}} / '
            f'node_filesystem_size_bytes{{{label}="{instance}",mountpoint="/"}})) * 100'
        )

    def _make_load_query(self, instance: str, window: str) -> str:
        """PromQL for load average at the given window (1, 5, or 15)."""
        label = self._config.host_label
        return f'node_load{window}{{{label}="{instance}"}}'

    def _make_reachability_query(self, instance: str) -> str:
        """PromQL to check node_exporter presence for the instance."""
        label = self._config.host_label
        # up metric with job="node_exporter" or any node_ metric
        return f'up{{{label}="{instance}"}}'

    async def probe_host(
        self,
        host: Host,
        *,
        correlation_id: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> HostObservation:
        """
        Query Prometheus node_exporter metrics to assemble a live HostObservation.

        Returns is_simulated=False only on successful live query.
        On any failure, returns an observation with accurate error categorization,
        is_simulated=True (since no live data was obtained), and never falls back
        silently to fabricated healthy values.
        """
        import asyncio

        corr_id = correlation_id or str(uuid4())
        start = datetime.now(timezone.utc)
        instance = self._build_instance_selector(host)
        effective_timeout = min(timeout_seconds, self._config.timeout_seconds)

        def _do_queries() -> dict[str, float | None]:
            """Execute all metric queries synchronously (called in thread pool)."""
            up_val = self._query(self._make_reachability_query(instance), instance)
            return {
                "up": up_val,
                "cpu": self._query(self._make_cpu_query(instance), instance),
                "mem": self._query(self._make_memory_query(instance), instance),
                "disk": self._query(self._make_disk_query(instance), instance),
                "load1": self._query(self._make_load_query(instance, "1"), instance),
                "load5": self._query(self._make_load_query(instance, "5"), instance),
                "load15": self._query(self._make_load_query(instance, "15"), instance),
            }

        provenance = HostObservationProvenance(
            source="prometheus-node-exporter",
            provider=_COLLECTOR_ID,
            collector_version=_COLLECTOR_VERSION,
            correlation_id=corr_id,
            verified=True,
        )

        try:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = asyncio.get_event_loop()
            metrics = await asyncio.wait_for(
                loop.run_in_executor(None, _do_queries),
                timeout=effective_timeout,
            )
        except asyncio.TimeoutError:
            elapsed = (datetime.now(timezone.utc) - start).total_seconds() * 1000
            return HostObservation(
                tenant_id=host.tenant_id,
                host_id=host.host_id,
                hostname=host.hostname,
                environment=host.environment,
                reachability=HostReachability.UNKNOWN,
                overall_status=ObservationStatus.FAILED,
                health_indicators=HostHealthIndicators(supervisor_responsive=False),
                services={},
                provenance=provenance,
                collected_at=start,
                collection_duration_ms=elapsed,
                error_category=ObservationErrorCategory.TIMEOUT,
                error_message=(
                    f"Prometheus query timed out after {effective_timeout:.1f}s "
                    f"for host '{host.host_id}' (instance={instance!r})."
                ),
                diagnostic_details={
                    "instance": instance,
                    "timeout_seconds": effective_timeout,
                    "prometheus_url": self._query_url,
                },
                is_simulated=True,  # no live data was successfully obtained
            )
        except PrometheusProviderError as exc:
            error_msg = str(exc)
            elapsed = (datetime.now(timezone.utc) - start).total_seconds() * 1000
            # Classify error category, never exposing credential values
            if "401" in error_msg or "Unauthorized" in error_msg:
                error_cat = ObservationErrorCategory.PERMISSION_DENIED
            elif "403" in error_msg or "Forbidden" in error_msg:
                error_cat = ObservationErrorCategory.PERMISSION_DENIED
            elif "Connection error" in error_msg or "ConnectionError" in error_msg:
                error_cat = ObservationErrorCategory.HOST_UNREACHABLE
            elif "TLS" in error_msg:
                error_cat = ObservationErrorCategory.PROVIDER_UNAVAILABLE
            else:
                error_cat = ObservationErrorCategory.PROVIDER_UNAVAILABLE
            # Never log the authorization header or credentials
            safe_msg = error_msg  # PrometheusProviderError never includes credential values
            logger.warning(
                "Prometheus probe failed for host %r (instance=%r): %s",
                host.host_id,
                instance,
                safe_msg,
            )
            return HostObservation(
                tenant_id=host.tenant_id,
                host_id=host.host_id,
                hostname=host.hostname,
                environment=host.environment,
                reachability=HostReachability.UNKNOWN,
                overall_status=ObservationStatus.FAILED,
                health_indicators=HostHealthIndicators(supervisor_responsive=False),
                services={},
                provenance=provenance,
                collected_at=start,
                collection_duration_ms=elapsed,
                error_category=error_cat,
                error_message=f"Prometheus telemetry collection failed for host '{host.host_id}'.",
                diagnostic_details={
                    "instance": instance,
                    "provider_error_type": error_cat.value if hasattr(error_cat, "value") else str(error_cat),
                },
                is_simulated=True,  # no live data was obtained; no silent fallback
            )
        except Exception as exc:
            elapsed = (datetime.now(timezone.utc) - start).total_seconds() * 1000
            logger.error(
                "Unexpected error in Prometheus probe for host %r: %s",
                host.host_id,
                type(exc).__name__,
            )
            return HostObservation(
                tenant_id=host.tenant_id,
                host_id=host.host_id,
                hostname=host.hostname,
                environment=host.environment,
                reachability=HostReachability.UNKNOWN,
                overall_status=ObservationStatus.FAILED,
                health_indicators=HostHealthIndicators(supervisor_responsive=False),
                services={},
                provenance=provenance,
                collected_at=start,
                collection_duration_ms=elapsed,
                error_category=ObservationErrorCategory.COLLECTION_FAILED,
                error_message=f"Unexpected error collecting telemetry for host '{host.host_id}'.",
                diagnostic_details={"error_type": type(exc).__name__},
                is_simulated=True,
            )

        # ── Parse query results into typed observations ───────────────────────
        collected_at = datetime.now(timezone.utc)
        elapsed = (collected_at - start).total_seconds() * 1000

        # Reachability — up metric present and == 1.0
        up_val = metrics.get("up")
        if up_val is None:
            # No node_exporter metric found — host may be unreachable or unregistered
            return HostObservation(
                tenant_id=host.tenant_id,
                host_id=host.host_id,
                hostname=host.hostname,
                environment=host.environment,
                reachability=HostReachability.UNREACHABLE,
                overall_status=ObservationStatus.UNREACHABLE,
                health_indicators=HostHealthIndicators(supervisor_responsive=False),
                services={},
                provenance=provenance,
                collected_at=collected_at,
                collection_duration_ms=elapsed,
                error_category=ObservationErrorCategory.HOST_UNREACHABLE,
                error_message=(
                    f"No node_exporter metrics found in Prometheus for host '{host.host_id}' "
                    f"(expected instance label {instance!r})."
                ),
                diagnostic_details={
                    "instance": instance,
                    "prometheus_url": self._query_url,
                },
                is_simulated=False,  # live query succeeded; host is genuinely unreachable
            )

        if up_val != 1.0:
            return HostObservation(
                tenant_id=host.tenant_id,
                host_id=host.host_id,
                hostname=host.hostname,
                environment=host.environment,
                reachability=HostReachability.UNREACHABLE,
                overall_status=ObservationStatus.UNREACHABLE,
                health_indicators=HostHealthIndicators(supervisor_responsive=False),
                services={},
                provenance=provenance,
                collected_at=collected_at,
                collection_duration_ms=elapsed,
                error_category=ObservationErrorCategory.HOST_UNREACHABLE,
                error_message=(
                    f"Prometheus up metric indicates host '{host.host_id}' "
                    f"(instance={instance!r}) is down (up={up_val})."
                ),
                diagnostic_details={"instance": instance, "up": up_val},
                is_simulated=False,
            )

        # ── Assemble health indicators ────────────────────────────────────────
        cpu = metrics.get("cpu")
        mem = metrics.get("mem")
        disk = metrics.get("disk")
        load1 = metrics.get("load1")
        load5 = metrics.get("load5")
        load15 = metrics.get("load15")

        load_average: list[float] | None = None
        if load1 is not None and load5 is not None and load15 is not None:
            load_average = [load1, load5, load15]

        health = HostHealthIndicators(
            cpu_utilization_percent=cpu,
            memory_utilization_percent=mem,
            disk_utilization_percent=disk,
            load_average=load_average,
            supervisor_responsive=True,  # node_exporter is up; supervisor inference only
        )

        # Partial observation: some metrics missing but host is reachable
        missing = [k for k, v in {"cpu": cpu, "mem": mem, "disk": disk}.items() if v is None]
        has_partial = bool(missing)

        # ── Determine overall status ──────────────────────────────────────────
        degraded = (
            (cpu is not None and cpu > 90.0) or
            (mem is not None and mem > 90.0) or
            (disk is not None and disk > 90.0)
        )

        if has_partial and not any([cpu, mem, disk, load1]):
            # All core metrics missing despite reachability
            overall_status = ObservationStatus.PARTIAL
            error_cat: ObservationErrorCategory | None = ObservationErrorCategory.PARTIAL_OBSERVATION
            error_msg: str | None = (
                f"Host '{host.host_id}' is reachable but all core metrics are missing. "
                "node_exporter may not be exposing metrics correctly."
            )
        elif has_partial:
            overall_status = ObservationStatus.PARTIAL if not degraded else ObservationStatus.DEGRADED
            error_cat = ObservationErrorCategory.PARTIAL_OBSERVATION
            error_msg = (
                f"Host '{host.host_id}' is reachable but some metrics are missing: {missing}."
            )
        elif degraded:
            overall_status = ObservationStatus.DEGRADED
            error_cat = None
            error_msg = None
        else:
            overall_status = ObservationStatus.HEALTHY
            error_cat = None
            error_msg = None

        # ── Stale check ───────────────────────────────────────────────────────
        age = (datetime.now(timezone.utc) - collected_at).total_seconds()
        if age >= self._config.stale_threshold_seconds:
            overall_status = ObservationStatus.STALE

        return HostObservation(
            tenant_id=host.tenant_id,
            host_id=host.host_id,
            hostname=host.hostname,
            environment=host.environment,
            reachability=HostReachability.REACHABLE,
            overall_status=overall_status,
            health_indicators=health,
            services={},  # Prometheus does not provide service-level state
            provenance=provenance,
            collected_at=collected_at,
            collection_duration_ms=elapsed,
            stale_threshold_seconds=int(self._config.stale_threshold_seconds),
            error_category=error_cat,
            error_message=error_msg,
            diagnostic_details={"instance": instance, "missing_metrics": missing} if missing else {"instance": instance},
            is_simulated=False,  # genuine live data from Prometheus
        )

    async def probe_service(
        self,
        host: Host,
        service_name: str,
        *,
        correlation_id: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> ServiceObservation:
        """
        Prometheus node_exporter does NOT provide systemd unit service-level state.

        Returns UNSUPPORTED explicitly rather than fabricating service health from
        metric proxies. Callers should use a dedicated systemd_exporter or similar
        if service-level state is required.
        """
        return ServiceObservation(
            service_name=service_name,
            state=ObservedServiceState.UNKNOWN,
            sub_state="unsupported",
            message=(
                f"Service-level state for '{service_name}' is not available via "
                "Prometheus node_exporter. Deploy a systemd_exporter for service state."
            ),
            error_details="UNSUPPORTED_OBSERVATION_TYPE",
        )
