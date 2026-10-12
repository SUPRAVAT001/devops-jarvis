"""
M4 Phase 1 — Control Plane Reliability Configuration.

Single source of truth for all tunable reliability parameters.

Design principles:
- No magic numbers scattered through the codebase
- All values have documented semantics and safe defaults
- Can be overridden via environment variables for production tuning
- Never contains credentials, secrets, or sensitive data
"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_int(key: str, default: int) -> int:
    """Read an integer from environment, falling back to default."""
    raw = os.environ.get(key)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_float(key: str, default: float) -> float:
    raw = os.environ.get(key)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


@dataclass(frozen=True)
class LeaseConfig:
    """Durable work lease configuration (Capability 1 & 2)."""

    #: Seconds a worker may hold a lease without heartbeat before it expires
    lease_duration_seconds: int

    #: Seconds between heartbeat renewals (must be < lease_duration_seconds)
    heartbeat_interval_seconds: int

    #: Hard upper bound on how long any single event may be processed
    max_processing_seconds: int

    def __post_init__(self) -> None:
        if self.heartbeat_interval_seconds >= self.lease_duration_seconds:
            raise ValueError(
                f"heartbeat_interval ({self.heartbeat_interval_seconds}s) must be "
                f"less than lease_duration ({self.lease_duration_seconds}s)"
            )
        if self.max_processing_seconds < self.lease_duration_seconds:
            raise ValueError(
                f"max_processing_seconds ({self.max_processing_seconds}s) must be >= "
                f"lease_duration ({self.lease_duration_seconds}s)"
            )


@dataclass(frozen=True)
class RetryConfig:
    """Event retry and dead-letter policy (Capability 5 & 16)."""

    #: Backoff schedule — delay in seconds before each retry attempt
    backoff_seconds: tuple[int, ...]

    #: Maximum total processing attempts before dead-lettering
    max_attempts: int

    def __post_init__(self) -> None:
        if len(self.backoff_seconds) != self.max_attempts - 1:
            raise ValueError(
                f"backoff_seconds must have exactly max_attempts-1 entries "
                f"(got {len(self.backoff_seconds)}, expected {self.max_attempts - 1})"
            )


@dataclass(frozen=True)
class QueueConfig:
    """Queue backpressure and throughput configuration (Capability 7)."""

    #: Maximum events a single worker fetches per poll cycle
    max_batch_size: int

    #: Seconds between poll cycles when queue is empty
    poll_interval_seconds: float

    #: Maximum age (seconds) before an event is flagged as stale/stuck
    stuck_event_threshold_seconds: int

    #: Maximum queue depth before backpressure is signalled
    backpressure_threshold: int


@dataclass(frozen=True)
class DatabaseConfig:
    """Database failure handling configuration (Capability 6)."""

    #: Maximum retries on transient DB errors before surfacing the failure
    max_db_retries: int

    #: Initial backoff seconds for DB retry (doubles each attempt)
    db_retry_base_seconds: float

    #: Maximum backoff seconds between DB retries
    db_retry_max_seconds: float


@dataclass(frozen=True)
class SLOConfig:
    """SLO target definitions (Capability 11).

    All values are in seconds. These are TARGETS, not guarantees.
    Actual measurements are tracked separately in the SLO tracker.
    """

    #: Max seconds from event ingestion to queue ready
    ingestion_to_queue_slo_seconds: float

    #: Max seconds an event waits in queue before claimed
    queue_wait_slo_seconds: float

    #: Max seconds for event processing (claim to complete)
    processing_slo_seconds: float

    #: Max seconds from incident creation to RCA completion
    rca_slo_seconds: float

    #: Max seconds from RCA to remediation decision
    remediation_decision_slo_seconds: float

    #: Max seconds for execution (after approval)
    execution_slo_seconds: float

    #: Max seconds for verification
    verification_slo_seconds: float

    #: Max seconds end-to-end: event ingest → recovery confirmed
    e2e_recovery_slo_seconds: float


@dataclass(frozen=True)
class WorkerConfig:
    """Top-level worker configuration combining all sub-configs."""

    lease: LeaseConfig
    retry: RetryConfig
    queue: QueueConfig
    database: DatabaseConfig
    slo: SLOConfig


# ---------------------------------------------------------------------------
# Default configuration (readable from environment)
# ---------------------------------------------------------------------------

DEFAULT_CONFIG = WorkerConfig(
    lease=LeaseConfig(
        lease_duration_seconds=_env_int("JARVIS_LEASE_DURATION_SECONDS", 120),
        heartbeat_interval_seconds=_env_int("JARVIS_HEARTBEAT_INTERVAL_SECONDS", 30),
        max_processing_seconds=_env_int("JARVIS_MAX_PROCESSING_SECONDS", 600),
    ),
    retry=RetryConfig(
        backoff_seconds=(
            _env_int("JARVIS_RETRY_BACKOFF_0", 0),    # attempt 2: immediate
            _env_int("JARVIS_RETRY_BACKOFF_1", 30),   # attempt 3: 30s
            _env_int("JARVIS_RETRY_BACKOFF_2", 120),  # attempt 4: 2m
        ),
        max_attempts=_env_int("JARVIS_MAX_ATTEMPTS", 4),
    ),
    queue=QueueConfig(
        max_batch_size=_env_int("JARVIS_QUEUE_BATCH_SIZE", 1),
        poll_interval_seconds=_env_float("JARVIS_POLL_INTERVAL_SECONDS", 2.0),
        stuck_event_threshold_seconds=_env_int("JARVIS_STUCK_THRESHOLD_SECONDS", 300),
        backpressure_threshold=_env_int("JARVIS_BACKPRESSURE_THRESHOLD", 1000),
    ),
    database=DatabaseConfig(
        max_db_retries=_env_int("JARVIS_DB_MAX_RETRIES", 3),
        db_retry_base_seconds=_env_float("JARVIS_DB_RETRY_BASE_SECONDS", 0.5),
        db_retry_max_seconds=_env_float("JARVIS_DB_RETRY_MAX_SECONDS", 10.0),
    ),
    slo=SLOConfig(
        ingestion_to_queue_slo_seconds=5.0,
        queue_wait_slo_seconds=30.0,
        processing_slo_seconds=60.0,
        rca_slo_seconds=120.0,
        remediation_decision_slo_seconds=30.0,
        execution_slo_seconds=120.0,
        verification_slo_seconds=60.0,
        e2e_recovery_slo_seconds=600.0,  # 10-minute end-to-end target
    ),
)
