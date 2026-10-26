"""
Host telemetry provider configuration for DevOps Jarvis M10.2A.

Reads configuration from environment variables following the existing
project pattern (see recovery/config.py and control_loop/config.py).

Provider selection:
  JARVIS_HOST_TELEMETRY_PROVIDER=simulated   (default, safe for local/test)
  JARVIS_HOST_TELEMETRY_PROVIDER=prometheus  (live read-only Prometheus)

Prometheus configuration (required only when provider=prometheus):
  JARVIS_PROMETHEUS_BASE_URL      Prometheus server base URL (e.g. http://prom:9090)
  JARVIS_PROMETHEUS_BEARER_TOKEN  Optional Bearer token for authentication
  JARVIS_PROMETHEUS_BASIC_USER    Optional basic auth username
  JARVIS_PROMETHEUS_BASIC_PASS    Optional basic auth password
  JARVIS_PROMETHEUS_TLS_VERIFY    'false' to disable TLS verification (default: true)
  JARVIS_PROMETHEUS_TIMEOUT_S     Request timeout in seconds (default: 10)
  JARVIS_PROMETHEUS_LABEL_HOST    Label used to match host in metrics (default: instance)
  JARVIS_PROMETHEUS_STALE_S       Stale threshold in seconds (default: 300)

Security invariants:
- No credentials are logged or included in API responses.
- No client-controlled destination selection is permitted.
- No live actuation gate is modified.
- Only standard Prometheus read API endpoints are used (no write/admin).
- Prometheus does not provide systemd service-level state; probe_service for
  the Prometheus provider explicitly reports UNSUPPORTED rather than fabricating
  service state from metric data.
"""

from __future__ import annotations

import os
from pydantic import BaseModel, Field, field_validator


class PrometheusProviderConfig(BaseModel):
    """Configuration for the Prometheus-backed read-only host metrics provider."""

    base_url: str = Field(
        default="",
        description="Base URL of the Prometheus server (e.g. http://prometheus:9090).",
    )
    bearer_token: str = Field(
        default="",
        description="Optional Bearer token for Prometheus authentication. Never logged.",
    )
    basic_user: str = Field(
        default="",
        description="Optional HTTP basic auth username.",
    )
    basic_pass: str = Field(
        default="",
        description="Optional HTTP basic auth password. Never logged.",
    )
    tls_verify: bool = Field(
        default=True,
        description="Whether to verify TLS certificates for Prometheus connections.",
    )
    timeout_seconds: float = Field(
        default=10.0,
        ge=0.5,
        le=60.0,
        description="HTTP request timeout in seconds.",
    )
    host_label: str = Field(
        default="instance",
        description="Prometheus label identifying the host instance (e.g. 'instance' or 'host').",
    )
    stale_threshold_seconds: float = Field(
        default=300.0,
        ge=0.0,
        description="Age in seconds after which an observation is marked stale.",
    )

    @field_validator("base_url")
    @classmethod
    def _validate_base_url(cls, v: str) -> str:
        """Enforce that base_url is either empty (unconfigured) or a safe http(s) URL."""
        if not v:
            return v
        if not v.startswith(("http://", "https://")):
            raise ValueError(
                f"Prometheus base_url must start with http:// or https://, got: {v!r}"
            )
        # Strip trailing slash for consistency
        return v.rstrip("/")

    @property
    def is_configured(self) -> bool:
        """Return True if a base_url has been provided."""
        return bool(self.base_url)


class HostTelemetryConfig(BaseModel):
    """Top-level host telemetry configuration."""

    provider: str = Field(
        default="simulated",
        description="Active telemetry provider: 'simulated' or 'prometheus'.",
    )
    prometheus: PrometheusProviderConfig = Field(
        default_factory=PrometheusProviderConfig,
        description="Prometheus provider configuration.",
    )

    @field_validator("provider")
    @classmethod
    def _validate_provider(cls, v: str) -> str:
        allowed = {"simulated", "prometheus"}
        norm = v.strip().lower()
        if norm not in allowed:
            raise ValueError(f"provider must be one of {allowed}, got: {v!r}")
        return norm


_default_config: HostTelemetryConfig | None = None


def get_host_telemetry_config() -> HostTelemetryConfig:
    """
    Return the singleton host telemetry configuration, reading from environment
    variables on first call.
    """
    global _default_config
    if _default_config is None:
        provider = os.environ.get("JARVIS_HOST_TELEMETRY_PROVIDER", "simulated").strip().lower()
        prom_base = os.environ.get("JARVIS_PROMETHEUS_BASE_URL", "").strip()
        bearer = os.environ.get("JARVIS_PROMETHEUS_BEARER_TOKEN", "").strip()
        basic_user = os.environ.get("JARVIS_PROMETHEUS_BASIC_USER", "").strip()
        basic_pass = os.environ.get("JARVIS_PROMETHEUS_BASIC_PASS", "").strip()
        tls_verify_raw = os.environ.get("JARVIS_PROMETHEUS_TLS_VERIFY", "true").strip().lower()
        tls_verify = tls_verify_raw not in ("false", "0", "no")
        timeout = float(os.environ.get("JARVIS_PROMETHEUS_TIMEOUT_S", "10"))
        host_label = os.environ.get("JARVIS_PROMETHEUS_LABEL_HOST", "instance").strip()
        stale = float(os.environ.get("JARVIS_PROMETHEUS_STALE_S", "300"))

        _default_config = HostTelemetryConfig(
            provider=provider,
            prometheus=PrometheusProviderConfig(
                base_url=prom_base,
                bearer_token=bearer,
                basic_user=basic_user,
                basic_pass=basic_pass,
                tls_verify=tls_verify,
                timeout_seconds=min(max(timeout, 0.5), 60.0),
                host_label=host_label,
                stale_threshold_seconds=stale,
            ),
        )
    return _default_config


def reset_host_telemetry_config() -> None:
    """Reset the singleton configuration cache (for testing only)."""
    global _default_config
    _default_config = None
