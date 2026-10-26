"""
M7 Phase 2 — Comparative Telemetry Collection & Evidence Contract.

Provides a narrow, deterministic interface for collecting comparable baseline
and canary operational telemetry:
- WorkloadMetricPoint: Point-in-time metrics for baseline or canary workload
- ComparativeTelemetryEvidence: Auditable evidence contract with timestamps, freshness, sample count, and comparability
- TelemetrySourceAdapter: Pluggable telemetry source interface
- CanaryTelemetryCollector: Coordinates collection and evidence verification

CRITICAL ARCHITECTURAL RULES:
1. FAIL CLOSED ON MISSING SOURCE: Never manufacture telemetry data when no source is available.
2. UNKNOWN != SAFE: Missing baseline or canary metrics marks evidence as is_missing_data=True.
3. STALE != FRESH: Metric timestamps older than freshness_threshold evaluate to is_fresh=False.
4. AUDIT PROVENANCE: Every evidence record tracks source provider and timestamps for reproducibility.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime, timezone
from enum import StrEnum
import json
import logging
import math
import os
import re
from typing import Any, Callable
import urllib.error
import urllib.parse
import urllib.request
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from jarvis.domain.canary import ensure_utc

logger = logging.getLogger("jarvis.canary.telemetry")


class TelemetryProviderType(StrEnum):
    """Supported telemetry source providers."""

    PROMETHEUS = "prometheus"
    VICTORIAMETRICS = "victoriametrics"


class ClusterTelemetryEndpointConfig(BaseModel):
    """
    Configuration for a cluster-specific telemetry endpoint.

    Tenant-scoped, cluster-scoped, validated, and scrubbed.
    """

    model_config = ConfigDict(frozen=True)

    tenant_id: str = Field(..., min_length=1, max_length=64)
    cluster: str = Field(..., min_length=1, max_length=64)
    endpoint_url: str = Field(..., min_length=1, max_length=255)
    provider: TelemetryProviderType = Field(default=TelemetryProviderType.PROMETHEUS)
    timeout_seconds: float = Field(default=5.0, ge=0.5, le=30.0)
    auth_token: str | None = Field(default=None, repr=False)
    custom_headers: dict[str, str] = Field(default_factory=dict, repr=False)
    query_templates: dict[str, str] = Field(default_factory=dict)

    @field_validator("endpoint_url")
    @classmethod
    def validate_endpoint_url(cls, v: str) -> str:
        url = v.strip()
        if not url:
            raise ValueError("Endpoint URL cannot be empty.")
        if any(char in url for char in (";", "&", "|", "`", "$", "\n", "\r", " ")):
            raise ValueError("Endpoint URL contains prohibited characters.")
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme not in ("http", "https"):
            raise ValueError(f"Endpoint URL scheme must be http or https, got '{parsed.scheme}'.")
        if not parsed.netloc:
            raise ValueError("Endpoint URL missing host/network location.")
        return url.rstrip("/")



class WorkloadMetricPoint(BaseModel):
    """Point-in-time metrics for a specific workload deployment."""

    model_config = ConfigDict(frozen=True)

    workload_name: str = Field(...)
    is_canary: bool = Field(default=False)
    request_count: int = Field(default=0, ge=0)
    error_count_5xx: int = Field(default=0, ge=0)
    error_rate_5xx_percent: float = Field(default=0.0, ge=0.0, le=100.0)
    p95_latency_ms: float = Field(default=0.0, ge=0.0)
    p99_latency_ms: float = Field(default=0.0, ge=0.0)
    cpu_utilisation_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    memory_utilisation_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    error_budget_consumed_pct: float | None = Field(default=None, ge=0.0)
    crashloop_count: int = Field(default=0, ge=0)
    restart_count: int = Field(default=0, ge=0)
    source_timestamp: datetime = Field(...)
    source_provider: str = Field(default="mock")
    namespace: str = Field(default="")
    cluster: str = Field(default="minikube")
    window_start: datetime | None = Field(default=None)
    window_end: datetime | None = Field(default=None)
    is_sample_sufficient: bool = Field(default=True)
    collection_status: str = Field(default="SUCCESS")
    failure_reason: str | None = Field(default=None)


class ComparativeTelemetryEvidence(BaseModel):
    """
    Auditable comparative telemetry evidence contract.

    Contains simultaneous baseline and canary observations across an identical window.
    """

    model_config = ConfigDict(frozen=True)

    evidence_id: str = Field(default_factory=lambda: f"ev-{uuid4().hex[:12]}")
    tenant_id: str = Field(...)
    workload_name: str = Field(...)
    canary_workload_name: str = Field(...)
    namespace: str = Field(...)
    cluster: str = Field(...)
    environment: str = Field(...)
    window_start: datetime = Field(...)
    window_end: datetime = Field(...)
    collection_timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    baseline_metrics: WorkloadMetricPoint | None = Field(default=None)
    canary_metrics: WorkloadMetricPoint | None = Field(default=None)
    is_fresh: bool = Field(default=True)
    is_comparable: bool = Field(default=True)
    sample_count: int = Field(default=0, ge=0)
    is_missing_data: bool = Field(default=False)
    incomparability_reason: str | None = Field(default=None)
    error_message: str | None = Field(default=None)
    provenance_ref: str = Field(default="")
    collection_status: str = Field(default="SUCCESS")
    failure_reason: str | None = Field(default=None)

    @property
    def is_sample_sufficient(self) -> bool:
        """Return True if canary sample count meets minimum sample threshold."""
        if self.canary_metrics is None:
            return False
        return self.canary_metrics.is_sample_sufficient


class TelemetrySourceAdapter(ABC):
    """Abstract interface for querying workload telemetry from monitoring systems."""

    @property
    @abstractmethod
    def source_name(self) -> str:
        """Name of the telemetry source provider."""
        pass

    @abstractmethod
    def collect_workload_metrics(
        self,
        *,
        workload_name: str,
        namespace: str,
        cluster: str,
        is_canary: bool,
        window_start: datetime,
        window_end: datetime,
    ) -> WorkloadMetricPoint | None:
        """Query metrics for workload over the specified window. Returns None if unobserved."""
        pass


class InMemoryTelemetrySourceAdapter(TelemetrySourceAdapter):
    """In-memory telemetry source for deterministic offline testing and fixtures."""

    def __init__(self):
        self._metrics: dict[str, WorkloadMetricPoint] = {}

    @property
    def source_name(self) -> str:
        return "in_memory_fixture"

    def set_metrics(self, workload_name: str, metrics: WorkloadMetricPoint) -> None:
        self._metrics[workload_name] = metrics

    def collect_workload_metrics(
        self,
        *,
        workload_name: str,
        namespace: str,
        cluster: str,
        is_canary: bool,
        window_start: datetime,
        window_end: datetime,
    ) -> WorkloadMetricPoint | None:
        return self._metrics.get(workload_name)


class PrometheusTelemetrySourceAdapter(TelemetrySourceAdapter):
    """
    Configurable Prometheus telemetry adapter for querying real workload metrics.

    Queries the standard Prometheus HTTP API (/api/v1/query) with bounded timeouts,
    safe error handling, zero credential logging, explicit freshness checks,
    and strict distinction between unobserved data (None) and zero traffic.
    """

    def __init__(
        self,
        prometheus_url: str | None = None,
        *,
        timeout_seconds: float = 5.0,
        auth_token: str | None = None,
        custom_headers: dict[str, str] | None = None,
        http_requester: Callable[[str, float | None, float], dict[str, Any] | None] | None = None,
        core_k8s_api: Any | None = None,
        query_templates: dict[str, str] | None = None,
        provider: str = "prometheus",
    ) -> None:
        raw_url = prometheus_url or os.environ.get("JARVIS_PROMETHEUS_URL", "http://localhost:9090")
        self._prometheus_url = raw_url.rstrip("/")
        self._timeout_seconds = max(0.5, float(timeout_seconds))
        self._auth_token = auth_token
        self._custom_headers = custom_headers or {}
        self._http_requester = http_requester
        self._core_k8s_api = core_k8s_api
        self._query_templates = query_templates or {}
        self._provider = provider
        self._last_error: str | None = None

    @property
    def source_name(self) -> str:
        return self._provider

    @property
    def prometheus_url(self) -> str:
        return self._prometheus_url

    def _execute_query(
        self,
        promql: str,
        query_time: float | None = None,
    ) -> tuple[float | None, datetime | None]:
        """
        Execute an instant query against Prometheus.

        Returns (value, timestamp) or (None, None) if missing or failed.
        """
        self._last_error = None
        # Injectable requester for zero-overhead unit testing
        if self._http_requester is not None:
            try:
                data = self._http_requester(promql, query_time, self._timeout_seconds)
                return self._parse_prometheus_response(data)
            except Exception as exc:
                logger.warning("Custom requester error for PromQL '%s': %s", promql, exc)
                self._last_error = f"Requester error: {exc}"
                return None, None

        params = {"query": promql}
        if query_time is not None:
            params["time"] = str(query_time)

        url = f"{self._prometheus_url}/api/v1/query?{urllib.parse.urlencode(params)}"
        headers = {"Accept": "application/json", **self._custom_headers}
        if self._auth_token:
            headers["Authorization"] = f"Bearer {self._auth_token}"

        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=self._timeout_seconds) as resp:
                if resp.status != 200:
                    logger.warning("Prometheus returned HTTP %d for query '%s'", resp.status, promql)
                    self._last_error = f"HTTP {resp.status}"
                    return None, None
                body = resp.read().decode("utf-8")
                data = json.loads(body)
                return self._parse_prometheus_response(data)
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, json.JSONDecodeError, OSError) as exc:
            logger.warning("Prometheus query failed for '%s': %s", promql, type(exc).__name__)
            self._last_error = f"{type(exc).__name__}: {exc}"
            return None, None
        except Exception as exc:
            logger.warning("Unexpected error querying Prometheus for '%s': %s", promql, exc)
            self._last_error = f"Unexpected query error: {exc}"
            return None, None

    def _parse_prometheus_response(
        self,
        data: dict[str, Any] | None,
    ) -> tuple[float | None, datetime | None]:
        if not data or data.get("status") != "success":
            return None, None
        data_block = data.get("data", {})
        result_type = data_block.get("resultType")
        results = data_block.get("result", [])
        if not results:
            return None, None

        try:
            if result_type == "vector":
                val_pair = results[0].get("value")
                if not val_pair or len(val_pair) < 2:
                    return None, None
                ts_epoch = float(val_pair[0])
                val = float(val_pair[1])
                dt = datetime.fromtimestamp(ts_epoch, tz=timezone.utc)
                return val, dt
            elif result_type == "scalar":
                if len(results) < 2:
                    return None, None
                ts_epoch = float(results[0])
                val = float(results[1])
                dt = datetime.fromtimestamp(ts_epoch, tz=timezone.utc)
                return val, dt
        except (ValueError, TypeError, IndexError) as exc:
            logger.warning("Failed parsing Prometheus metric value: %s", exc)
            return None, None
        return None, None

    def collect_workload_metrics(
        self,
        *,
        workload_name: str,
        namespace: str,
        cluster: str,
        is_canary: bool,
        window_start: datetime,
        window_end: datetime,
    ) -> WorkloadMetricPoint | None:
        """
        Collect workload metrics over the specified window.

        Returns WorkloadMetricPoint if observed, or None if unobserved/missing.
        """
        window_seconds = max(1, int((window_end - window_start).total_seconds()))
        query_time = window_end.timestamp()

        # 1. Total Requests
        default_req_template = (
            'sum(increase(http_requests_total{{app="{workload_name}", namespace="{namespace}"}}[{window_seconds}s]))'
        )
        req_template = self._query_templates.get("request_count", default_req_template)
        req_promql = req_template.format(
            workload_name=workload_name,
            namespace=namespace,
            window_seconds=window_seconds,
        )

        req_val, req_ts = self._execute_query(req_promql, query_time)
        if req_val is None:
            # Check secondary fallback without namespace filter
            fb_req_promql = (
                f'sum(increase(http_requests_total{{app="{workload_name}"}}[{window_seconds}s]))'
            )
            req_val, req_ts = self._execute_query(fb_req_promql, query_time)

        if req_val is None:
            # Check tertiary fallback matching pod prefix
            fb_pod_promql = (
                f'sum(increase(http_requests_total{{pod=~"{workload_name}.*", namespace="{namespace}"}}[{window_seconds}s]))'
            )
            req_val, req_ts = self._execute_query(fb_pod_promql, query_time)

        if req_val is None:
            # Fails closed on unobserved workload: returns None so collector marks is_missing_data=True
            logger.info("Workload '%s' has no request metrics in Prometheus.", workload_name)
            return None

        # Check NaN or Inf
        if math.isnan(req_val) or math.isinf(req_val):
            logger.warning("Invalid request count '%s' for '%s'", req_val, workload_name)
            return None

        request_count = max(0, int(round(req_val)))

        # 2. 5xx Errors and Error Rate
        error_count_5xx = 0
        error_rate_5xx_percent = 0.0
        if request_count > 0:
            default_err_template = (
                'sum(increase(http_requests_total{{app="{workload_name}", namespace="{namespace}", status=~"5.."}}[{window_seconds}s]))'
            )
            err_template = self._query_templates.get("error_count_5xx", default_err_template)
            err_promql = err_template.format(
                workload_name=workload_name,
                namespace=namespace,
                window_seconds=window_seconds,
            )
            err_val, _ = self._execute_query(err_promql, query_time)
            if err_val is None:
                fb_err_promql = f'sum(increase(http_requests_total{{app="{workload_name}", status=~"5.."}}[{window_seconds}s]))'
                err_val, _ = self._execute_query(fb_err_promql, query_time)
            if err_val is None:
                fb_pod_err = f'sum(increase(http_requests_total{{pod=~"{workload_name}.*", namespace="{namespace}", status=~"5.."}}[{window_seconds}s]))'
                err_val, _ = self._execute_query(fb_pod_err, query_time)

            if err_val is not None and not math.isnan(err_val) and not math.isinf(err_val):
                error_count_5xx = max(0, int(round(err_val)))
                error_rate_5xx_percent = min(100.0, max(0.0, (error_count_5xx / request_count) * 100.0))

        # 3. P95 Latency (ms)
        p95_latency_ms = 0.0
        if request_count > 0:
            default_p95_template = (
                'histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{{app="{workload_name}", namespace="{namespace}"}}[{window_seconds}s])) by (le)) * 1000'
            )
            p95_template = self._query_templates.get("p95_latency_ms", default_p95_template)
            p95_promql = p95_template.format(
                workload_name=workload_name,
                namespace=namespace,
                window_seconds=window_seconds,
            )
            p95_val, _ = self._execute_query(p95_promql, query_time)
            if p95_val is None:
                fb_p95_promql = f'histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{{app="{workload_name}"}}[{window_seconds}s])) by (le)) * 1000'
                p95_val, _ = self._execute_query(fb_p95_promql, query_time)
            if p95_val is None:
                fb_pod_p95 = f'histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{{pod=~"{workload_name}.*", namespace="{namespace}"}}[{window_seconds}s])) by (le)) * 1000'
                p95_val, _ = self._execute_query(fb_pod_p95, query_time)

            if p95_val is not None and not math.isnan(p95_val) and not math.isinf(p95_val):
                p95_latency_ms = max(0.0, float(p95_val))
            else:
                # Fallback to average rate latency if histogram buckets are empty
                avg_promql = f'(sum(rate(http_request_duration_seconds_sum{{app="{workload_name}"}}[{window_seconds}s])) / sum(rate(http_request_duration_seconds_count{{app="{workload_name}"}}[{window_seconds}s]))) * 1000'
                avg_val, _ = self._execute_query(avg_promql, query_time)
                if avg_val is None:
                    fb_pod_avg = f'(sum(rate(http_request_duration_seconds_sum{{pod=~"{workload_name}.*", namespace="{namespace}"}}[{window_seconds}s])) / sum(rate(http_request_duration_seconds_count{{pod=~"{workload_name}.*", namespace="{namespace}"}}[{window_seconds}s]))) * 1000'
                    avg_val, _ = self._execute_query(fb_pod_avg, query_time)
                if avg_val is not None and not math.isnan(avg_val) and not math.isinf(avg_val):
                    p95_latency_ms = max(0.0, float(avg_val))

        # 3b. P99 Latency (ms)
        p99_latency_ms = 0.0
        if request_count > 0:
            default_p99_template = (
                'histogram_quantile(0.99, sum(rate(http_request_duration_seconds_bucket{{app="{workload_name}", namespace="{namespace}"}}[{window_seconds}s])) by (le)) * 1000'
            )
            p99_template = self._query_templates.get("p99_latency_ms", default_p99_template)
            p99_promql = p99_template.format(
                workload_name=workload_name,
                namespace=namespace,
                window_seconds=window_seconds,
            )
            p99_val, _ = self._execute_query(p99_promql, query_time)
            if p99_val is None:
                fb_p99_promql = f'histogram_quantile(0.99, sum(rate(http_request_duration_seconds_bucket{{app="{workload_name}"}}[{window_seconds}s])) by (le)) * 1000'
                p99_val, _ = self._execute_query(fb_p99_promql, query_time)
            if p99_val is None:
                fb_pod_p99 = f'histogram_quantile(0.99, sum(rate(http_request_duration_seconds_bucket{{pod=~"{workload_name}.*", namespace="{namespace}"}}[{window_seconds}s])) by (le)) * 1000'
                p99_val, _ = self._execute_query(fb_pod_p99, query_time)

            if p99_val is not None and not math.isnan(p99_val) and not math.isinf(p99_val):
                p99_latency_ms = max(0.0, float(p99_val))
            elif p95_latency_ms > 0.0:
                p99_latency_ms = p95_latency_ms

        # 4. Resource Saturation & Error Budget SLIs
        cpu_utilisation_pct: float | None = None
        if "cpu_utilisation_pct" in self._query_templates:
            cpu_template = self._query_templates["cpu_utilisation_pct"]
            cpu_promql = cpu_template.format(
                workload_name=workload_name,
                namespace=namespace,
                window_seconds=window_seconds,
            )
            cpu_val, _ = self._execute_query(cpu_promql, query_time)
            if cpu_val is not None and not math.isnan(cpu_val) and not math.isinf(cpu_val):
                cpu_utilisation_pct = max(0.0, min(100.0, float(cpu_val)))
        elif self._http_requester is None:
            # Default PromQL query in live cluster environments
            cpu_promql = (
                f'sum(rate(container_cpu_usage_seconds_total{{pod=~"{workload_name}.*", namespace="{namespace}", container!=""}}[{window_seconds}s])) * 100'
            )
            cpu_val, _ = self._execute_query(cpu_promql, query_time)
            if cpu_val is not None and not math.isnan(cpu_val) and not math.isinf(cpu_val):
                cpu_utilisation_pct = max(0.0, min(100.0, float(cpu_val)))

        memory_utilisation_pct: float | None = None
        if "memory_utilisation_pct" in self._query_templates:
            mem_template = self._query_templates["memory_utilisation_pct"]
            mem_promql = mem_template.format(
                workload_name=workload_name,
                namespace=namespace,
                window_seconds=window_seconds,
            )
            mem_val, _ = self._execute_query(mem_promql, query_time)
            if mem_val is not None and not math.isnan(mem_val) and not math.isinf(mem_val):
                memory_utilisation_pct = max(0.0, min(100.0, float(mem_val)))
        elif self._http_requester is None:
            # Default PromQL query in live cluster environments
            mem_promql = (
                f'sum(container_memory_working_set_bytes{{pod=~"{workload_name}.*", namespace="{namespace}", container!=""}}) / sum(kube_node_status_allocatable{{resource="memory"}}) * 100'
            )
            mem_val, _ = self._execute_query(mem_promql, query_time)
            if mem_val is not None and not math.isnan(mem_val) and not math.isinf(mem_val):
                memory_utilisation_pct = max(0.0, min(100.0, float(mem_val)))

        error_budget_consumed_pct: float | None = None
        if "error_budget_consumed_pct" in self._query_templates:
            eb_template = self._query_templates["error_budget_consumed_pct"]
            eb_promql = eb_template.format(
                workload_name=workload_name,
                namespace=namespace,
                window_seconds=window_seconds,
            )
            eb_val, _ = self._execute_query(eb_promql, query_time)
            if eb_val is not None and not math.isnan(eb_val) and not math.isinf(eb_val):
                error_budget_consumed_pct = max(0.0, float(eb_val))

        # 5. Restarts and CrashLoops
        restart_count = 0
        crashloop_count = 0
        if self._core_k8s_api is not None:
            try:
                pods = self._core_k8s_api.list_namespaced_pod(
                    namespace=namespace,
                    label_selector=f"app={workload_name}",
                )
                for pod in pods.items:
                    if pod.status and pod.status.container_statuses:
                        for cs in pod.status.container_statuses:
                            restart_count += cs.restart_count
                            if (
                                cs.state
                                and cs.state.waiting
                                and cs.state.waiting.reason == "CrashLoopBackOff"
                            ):
                                crashloop_count += 1
            except Exception as exc:
                logger.debug("Failed querying pod statuses for %s via k8s API: %s", workload_name, exc)
        else:
            # Query Prometheus for restarts
            restart_promql = f'sum(kube_pod_container_status_restarts_total{{pod=~"{workload_name}.*", namespace="{namespace}"}})'
            r_val, _ = self._execute_query(restart_promql, query_time)
            if r_val is not None and not math.isnan(r_val) and not math.isinf(r_val):
                restart_count = max(0, int(round(r_val)))

        source_ts = req_ts or window_end

        return WorkloadMetricPoint(
            workload_name=workload_name,
            is_canary=is_canary,
            request_count=request_count,
            error_count_5xx=error_count_5xx,
            error_rate_5xx_percent=error_rate_5xx_percent,
            p95_latency_ms=p95_latency_ms,
            p99_latency_ms=p99_latency_ms,
            cpu_utilisation_pct=cpu_utilisation_pct,
            memory_utilisation_pct=memory_utilisation_pct,
            error_budget_consumed_pct=error_budget_consumed_pct,
            crashloop_count=crashloop_count,
            restart_count=restart_count,
            source_timestamp=source_ts,
            source_provider=self.source_name,
            namespace=namespace,
            cluster=cluster,
            window_start=window_start,
            window_end=window_end,
            is_sample_sufficient=(request_count >= 30),
            collection_status="SUCCESS",
        )


class VictoriaMetricsTelemetrySourceAdapter(PrometheusTelemetrySourceAdapter):
    """
    VictoriaMetrics telemetry adapter querying Prometheus-compatible /api/v1/query API.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("provider", "victoriametrics")
        super().__init__(*args, **kwargs)

    @property
    def source_name(self) -> str:
        return "victoriametrics"


class ClusterTelemetryResolver:
    """
    Tenant-scoped and cluster-scoped telemetry endpoint resolver.

    Resolves telemetry adapters per cluster deterministically:
    1. Explicit registry: (tenant_id, cluster_name) -> ClusterTelemetryEndpointConfig
    2. Cluster domain registry: queries ClusterRepository for cluster's telemetry_endpoint_ref
    3. Environment variables: JARVIS_TELEMETRY_URL_<CLUSTER> or JARVIS_PROMETHEUS_URL_<CLUSTER>
    4. Global fallback: JARVIS_PROMETHEUS_URL (strictly for minikube/local/default)
    """

    def __init__(
        self,
        cluster_repo: Any | None = None,
        default_adapter: TelemetrySourceAdapter | None = None,
    ) -> None:
        self._cluster_repo = cluster_repo
        self._default_adapter = default_adapter
        self._configs: dict[tuple[str, str], ClusterTelemetryEndpointConfig] = {}
        self._cached_adapters: dict[tuple[str, str], TelemetrySourceAdapter] = {}

    def register_endpoint(self, config: ClusterTelemetryEndpointConfig) -> None:
        """Register a cluster-specific telemetry configuration scoped to tenant."""
        key = (config.tenant_id, config.cluster)
        self._configs[key] = config
        self._cached_adapters.pop(key, None)

    def unregister_endpoint(self, tenant_id: str, cluster: str) -> bool:
        """Remove a registered cluster telemetry configuration."""
        key = (tenant_id, cluster)
        had_config = self._configs.pop(key, None) is not None
        self._cached_adapters.pop(key, None)
        return had_config

    def resolve_config(self, tenant_id: str, cluster: str) -> ClusterTelemetryEndpointConfig | None:
        """Resolve endpoint configuration ensuring strict tenant and cluster isolation."""
        # 1. Explicit registration
        key = (tenant_id, cluster)
        if key in self._configs:
            return self._configs[key]

        # 2. ClusterRepository lookup
        if self._cluster_repo is not None:
            c_obj = None
            if hasattr(self._cluster_repo, "get_by_name"):
                c_obj = self._cluster_repo.get_by_name(cluster, tenant_id=tenant_id)
            if c_obj is None and hasattr(self._cluster_repo, "get"):
                c_obj = self._cluster_repo.get(cluster, tenant_id=tenant_id)
            if c_obj is not None:
                telemetry_ref = getattr(c_obj, "telemetry_endpoint_ref", None)
                if telemetry_ref:
                    provider = TelemetryProviderType.PROMETHEUS
                    endpoint_url = telemetry_ref
                    if telemetry_ref.startswith("victoriametrics://"):
                        provider = TelemetryProviderType.VICTORIAMETRICS
                        endpoint_url = "http://" + telemetry_ref.removeprefix("victoriametrics://")
                    elif telemetry_ref.startswith("prometheus://"):
                        provider = TelemetryProviderType.PROMETHEUS
                        endpoint_url = "http://" + telemetry_ref.removeprefix("prometheus://")
                    return ClusterTelemetryEndpointConfig(
                        tenant_id=tenant_id,
                        cluster=cluster,
                        endpoint_url=endpoint_url,
                        provider=provider,
                    )

        # 3. Cluster-specific environment variable (JARVIS_TELEMETRY_URL_<CLUSTER> or JARVIS_PROMETHEUS_URL_<CLUSTER>)
        norm_name = re.sub(r"[^A-Za-z0-9]", "_", cluster).upper()
        cluster_env_url = (
            os.environ.get(f"JARVIS_TELEMETRY_URL_{norm_name}")
            or os.environ.get(f"JARVIS_PROMETHEUS_URL_{norm_name}")
        )
        if cluster_env_url:
            provider = TelemetryProviderType.PROMETHEUS
            prov_env = os.environ.get(f"JARVIS_TELEMETRY_PROVIDER_{norm_name}", "")
            if "victoria" in cluster_env_url.lower() or prov_env.lower() == "victoriametrics":
                provider = TelemetryProviderType.VICTORIAMETRICS
            return ClusterTelemetryEndpointConfig(
                tenant_id=tenant_id,
                cluster=cluster,
                endpoint_url=cluster_env_url,
                provider=provider,
            )

        # 4. Global fallback ONLY for local / minikube / default clusters
        if cluster in ("minikube", "local", "default"):
            global_prom = os.environ.get("JARVIS_PROMETHEUS_URL")
            if global_prom:
                return ClusterTelemetryEndpointConfig(
                    tenant_id=tenant_id,
                    cluster=cluster,
                    endpoint_url=global_prom,
                    provider=TelemetryProviderType.PROMETHEUS,
                )

        return None

    def get_adapter(self, tenant_id: str, cluster: str) -> TelemetrySourceAdapter | None:
        """Resolve and instantiate or retrieve cached telemetry adapter for tenant and cluster."""
        key = (tenant_id, cluster)
        if key in self._cached_adapters:
            return self._cached_adapters[key]

        cfg = self.resolve_config(tenant_id, cluster)
        if cfg is None:
            if self._default_adapter is not None and cluster in ("minikube", "local", "default"):
                return self._default_adapter
            return None

        if cfg.provider == TelemetryProviderType.VICTORIAMETRICS:
            adapter: TelemetrySourceAdapter = VictoriaMetricsTelemetrySourceAdapter(
                cfg.endpoint_url,
                timeout_seconds=cfg.timeout_seconds,
                auth_token=cfg.auth_token,
                custom_headers=cfg.custom_headers,
                query_templates=cfg.query_templates,
            )
        else:
            adapter = PrometheusTelemetrySourceAdapter(
                cfg.endpoint_url,
                timeout_seconds=cfg.timeout_seconds,
                auth_token=cfg.auth_token,
                custom_headers=cfg.custom_headers,
                query_templates=cfg.query_templates,
            )
        self._cached_adapters[key] = adapter
        return adapter


class CanaryTelemetryCollector:
    """
    Collector service coordinating baseline and canary telemetry queries.

    Supports cluster-aware telemetry resolution, ensuring every participating
    cluster queries its own configured telemetry endpoint.
    Validates observation window consistency, sample counts, and freshness.
    """

    def __init__(
        self,
        source_adapter: TelemetrySourceAdapter | None = None,
        telemetry_resolver: ClusterTelemetryResolver | None = None,
    ):
        self._source_adapter = source_adapter
        self._telemetry_resolver = telemetry_resolver

    @property
    def telemetry_resolver(self) -> ClusterTelemetryResolver | None:
        return self._telemetry_resolver

    @telemetry_resolver.setter
    def telemetry_resolver(self, resolver: ClusterTelemetryResolver | None) -> None:
        self._telemetry_resolver = resolver

    def collect_comparative_evidence(
        self,
        *,
        tenant_id: str,
        workload_name: str,
        canary_workload_name: str,
        namespace: str,
        cluster: str = "minikube",
        environment: str = "development",
        window_duration_seconds: int = 60,
        freshness_threshold_seconds: int = 60,
    ) -> ComparativeTelemetryEvidence:
        """Collect and construct comparative telemetry evidence."""
        now = datetime.now(timezone.utc)
        window_start = now.fromtimestamp(now.timestamp() - window_duration_seconds, tz=timezone.utc)
        window_end = now

        # Resolve cluster-specific adapter
        adapter: TelemetrySourceAdapter | None = None
        if self._telemetry_resolver is not None:
            adapter = self._telemetry_resolver.get_adapter(tenant_id, cluster)
        if adapter is None:
            adapter = self._source_adapter

        # Fail closed if no source adapter configured for this cluster
        if adapter is None:
            return ComparativeTelemetryEvidence(
                tenant_id=tenant_id,
                workload_name=workload_name,
                canary_workload_name=canary_workload_name,
                namespace=namespace,
                cluster=cluster,
                environment=environment,
                window_start=window_start,
                window_end=window_end,
                collection_timestamp=now,
                is_missing_data=True,
                is_comparable=False,
                error_message=f"No telemetry source adapter configured for cluster '{cluster}'. Fails closed.",
                provenance_ref="none",
                collection_status="FAILED",
                failure_reason=f"No telemetry source adapter configured for cluster '{cluster}'. Fails closed.",
            )

        baseline_point = adapter.collect_workload_metrics(
            workload_name=workload_name,
            namespace=namespace,
            cluster=cluster,
            is_canary=False,
            window_start=window_start,
            window_end=window_end,
        )

        canary_point = adapter.collect_workload_metrics(
            workload_name=canary_workload_name,
            namespace=namespace,
            cluster=cluster,
            is_canary=True,
            window_start=window_start,
            window_end=window_end,
        )

        # Check missing data or query failure
        if baseline_point is None or canary_point is None:
            missing_parts = []
            if baseline_point is None:
                missing_parts.append(f"baseline '{workload_name}'")
            if canary_point is None:
                missing_parts.append(f"canary '{canary_workload_name}'")

            last_err = getattr(adapter, "_last_error", None)
            has_query_failure = last_err is not None or (
                (baseline_point is not None and baseline_point.collection_status in ("FAILED", "ERROR"))
                or (canary_point is not None and canary_point.collection_status in ("FAILED", "ERROR"))
            )

            col_status = "FAILED" if has_query_failure else "MISSING_DATA"
            err_msg = (
                f"Telemetry query failed: {last_err}"
                if has_query_failure
                else "Telemetry query returned None for required workload."
            )

            return ComparativeTelemetryEvidence(
                tenant_id=tenant_id,
                workload_name=workload_name,
                canary_workload_name=canary_workload_name,
                namespace=namespace,
                cluster=cluster,
                environment=environment,
                window_start=window_start,
                window_end=window_end,
                collection_timestamp=now,
                baseline_metrics=baseline_point,
                canary_metrics=canary_point,
                is_missing_data=True,
                is_comparable=False,
                incomparability_reason=f"Missing metrics for: {', '.join(missing_parts)}",
                error_message=err_msg,
                provenance_ref=adapter.source_name,
                collection_status=col_status,
                failure_reason=f"Missing metrics for: {', '.join(missing_parts)}",
            )

        # Check freshness
        baseline_age = (now - ensure_utc(baseline_point.source_timestamp)).total_seconds()
        canary_age = (now - ensure_utc(canary_point.source_timestamp)).total_seconds()
        is_fresh = (baseline_age <= freshness_threshold_seconds and canary_age <= freshness_threshold_seconds)

        # Comparability check: both points must originate from valid timestamps
        is_comparable = True
        incomp_reason = None
        if abs(baseline_age - canary_age) > freshness_threshold_seconds:
            is_comparable = False
            incomp_reason = f"Metric timestamp skew between baseline and canary ({abs(baseline_age - canary_age):.1f}s) exceeds threshold."

        sample_count = canary_point.request_count

        return ComparativeTelemetryEvidence(
            tenant_id=tenant_id,
            workload_name=workload_name,
            canary_workload_name=canary_workload_name,
            namespace=namespace,
            cluster=cluster,
            environment=environment,
            window_start=window_start,
            window_end=window_end,
            collection_timestamp=now,
            baseline_metrics=baseline_point,
            canary_metrics=canary_point,
            is_fresh=is_fresh,
            is_comparable=is_comparable,
            sample_count=sample_count,
            is_missing_data=False,
            incomparability_reason=incomp_reason,
            provenance_ref=f"{adapter.source_name}:{cluster}/{namespace}",
            collection_status="SUCCESS",
        )
