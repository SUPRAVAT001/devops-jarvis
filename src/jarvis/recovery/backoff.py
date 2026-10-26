"""
Evaluator Retry Backoff Policy for Recovery Observations.

Provides capped exponential backoff with bounded jitter for transient evaluator
failures (e.g., Kubernetes API unreachable, DB connection lost).

Design invariants:
- Only evaluator *exceptions* receive backoff. Legitimate INSUFFICIENT_EVIDENCE
  verdicts follow the normal fair-scheduling contract and are NOT subject to
  exponential backoff.
- Backoff is implemented by advancing `last_evaluated_at` into the future, which
  causes the fair scheduler (ordering by `last_evaluated_at ASC NULLS FIRST`) to
  naturally defer the observation without requiring any new database column or
  migration.
- Failure count is stored in `observation.metadata["evaluator_failure_count"]`
  (already persisted as JSONB). This is read back on every evaluation attempt
  to compute the next delay.
- Backoff never transitions an observation to a terminal state or fabricates a
  successful recovery outcome.
- Tenant isolation, bounded batch processing, and idempotency guarantees are
  preserved by the caller (WorkflowReconciliationService).
"""

from __future__ import annotations

import math
import random
from datetime import datetime, timedelta, timezone

# ---------------------------------------------------------------------------
# Retry policy constants
# ---------------------------------------------------------------------------

#: Minimum delay (seconds) after the first evaluator exception.
BACKOFF_BASE_SECONDS: float = 30.0

#: Maximum delay (seconds) regardless of failure count.
BACKOFF_MAX_SECONDS: float = 300.0

#: Multiplicative factor per failure.
BACKOFF_MULTIPLIER: float = 2.0

#: Maximum absolute jitter added to the computed delay (seconds).
BACKOFF_JITTER_MAX_SECONDS: float = 15.0

#: Metadata key used to persist the failure count.
FAILURE_COUNT_KEY: str = "evaluator_failure_count"


def compute_backoff_delay(
    failure_count: int,
    *,
    base_seconds: float = BACKOFF_BASE_SECONDS,
    max_seconds: float = BACKOFF_MAX_SECONDS,
    multiplier: float = BACKOFF_MULTIPLIER,
    jitter_max_seconds: float = BACKOFF_JITTER_MAX_SECONDS,
    rng: random.Random | None = None,
) -> float:
    """
    Compute the backoff delay (seconds) for a given evaluator failure count.

    Uses capped exponential backoff with bounded uniform jitter:
        delay = min(base * multiplier^(failure_count - 1), max) + jitter

    Args:
        failure_count: 1-indexed count of consecutive evaluator failures.
        base_seconds: Initial delay after the first failure.
        max_seconds: Hard ceiling on delay before jitter is added.
        multiplier: Exponential growth factor per failure.
        jitter_max_seconds: Maximum jitter added to the computed delay.
        rng: Optional seeded random.Random for deterministic tests.

    Returns:
        The total delay in seconds (always <= max_seconds + jitter_max_seconds).
    """
    if failure_count <= 0:
        return 0.0

    # Capped exponential: base * multiplier^(n-1), cap at max
    raw = base_seconds * math.pow(multiplier, failure_count - 1)
    capped = min(raw, max_seconds)

    # Bounded jitter
    _rng = rng or random
    jitter = _rng.uniform(0.0, jitter_max_seconds)

    return capped + jitter


def get_failure_count(metadata: dict) -> int:
    """Extract the current evaluator failure count from observation metadata."""
    try:
        return int(metadata.get(FAILURE_COUNT_KEY, 0))
    except (TypeError, ValueError):
        return 0


def increment_failure_count(metadata: dict) -> tuple[dict, int]:
    """
    Return a copy of metadata with the evaluator failure count incremented by 1,
    and the new failure count.
    """
    current = get_failure_count(metadata)
    new_count = current + 1
    updated = dict(metadata)
    updated[FAILURE_COUNT_KEY] = new_count
    return updated, new_count


def reset_failure_count(metadata: dict) -> dict:
    """
    Return a copy of metadata with the evaluator failure count reset to 0.
    Used when a successful evaluation clears the failure streak.
    """
    updated = dict(metadata)
    updated[FAILURE_COUNT_KEY] = 0
    return updated


def compute_next_eval_not_before(
    failure_count: int,
    *,
    now: datetime | None = None,
    base_seconds: float = BACKOFF_BASE_SECONDS,
    max_seconds: float = BACKOFF_MAX_SECONDS,
    multiplier: float = BACKOFF_MULTIPLIER,
    jitter_max_seconds: float = BACKOFF_JITTER_MAX_SECONDS,
    rng: random.Random | None = None,
) -> datetime:
    """
    Compute the earliest eligible re-evaluation time after an evaluator failure.

    Returns: UTC datetime representing the earliest time the observation should
    be re-evaluated. Used to advance `last_evaluated_at` into the future,
    deferring the observation in the fair scheduler.
    """
    _now = now or datetime.now(timezone.utc)
    if _now.tzinfo is None:
        _now = _now.replace(tzinfo=timezone.utc)

    delay = compute_backoff_delay(
        failure_count,
        base_seconds=base_seconds,
        max_seconds=max_seconds,
        multiplier=multiplier,
        jitter_max_seconds=jitter_max_seconds,
        rng=rng,
    )
    return _now + timedelta(seconds=delay)
