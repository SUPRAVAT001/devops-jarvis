"""
Failover Loop Protection and Flapping Prevention for DevOps Jarvis M3 Phase 3B.

Prevents cross-cluster ping-pong flapping (Cluster A -> Cluster B -> Cluster A)
and runaway automated failovers by enforcing:
1. Workload-level cooldown periods.
2. Recent-target exclusion (bouncing back to a degraded source cluster is strictly blocked).
3. Maximum failover attempts within a sliding time window.
"""

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone


@dataclass
class FailoverEventRecord:
    timestamp: datetime
    source_cluster_id: str
    target_cluster_id: str


class FailoverLoopProtection:
    """
    Enforces deterministic loop protection and cooldown constraints on cross-cluster failovers.

    Invariants:
    1. A single workload must not continuously bounce between clusters.
    2. Rapid consecutive failovers within the cooldown window are rejected.
    3. Re-failover back to the degraded source within the cooldown window is rejected.
    """

    def __init__(
        self,
        cooldown_seconds: int = 300,
        max_attempts_in_window: int = 2,
        window_seconds: int = 1800,
    ) -> None:
        self._cooldown_seconds = cooldown_seconds
        self._max_attempts = max_attempts_in_window
        self._window_seconds = window_seconds
        # In-memory history keyed by (tenant_id, namespace, workload_name)
        self._history: dict[tuple[str, str, str], list[FailoverEventRecord]] = defaultdict(list)

    def can_failover(
        self,
        *,
        tenant_id: str,
        namespace: str,
        workload_name: str,
        source_cluster_id: str,
        target_cluster_id: str,
        current_time: datetime | None = None,
    ) -> tuple[bool, str]:
        """
        Evaluate whether a failover is permitted under loop protection rules.

        Returns (is_permitted, reason).
        """
        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

        key = (tenant_id.strip(), namespace.strip().lower(), workload_name.strip().lower())
        events = self._history.get(key, [])

        # Filter events within sliding window
        cutoff = now - timedelta(seconds=self._window_seconds)
        active_events = [e for e in events if e.timestamp >= cutoff]

        if not active_events:
            return (
                True,
                f"Failover permitted: initial failover attempt for workload '{namespace}/{workload_name}'.",
            )

        # Check 1: Hard attempt limit within sliding window
        if len(active_events) >= self._max_attempts:
            return (
                False,
                f"Maximum failover attempts ({self._max_attempts}) reached for workload "
                f"'{namespace}/{workload_name}' in the last {self._window_seconds}s. "
                "Automated cross-cluster failover blocked to prevent oscillation; human escalation required.",
            )

        # Check 2: Cooldown since the most recent failover
        last_event = active_events[-1]
        cooldown_deadline = last_event.timestamp + timedelta(seconds=self._cooldown_seconds)
        if now < cooldown_deadline:
            remaining = int((cooldown_deadline - now).total_seconds())
            return (
                False,
                f"Failover cooldown active for workload '{namespace}/{workload_name}' "
                f"({remaining}s remaining). Cross-cluster failover blocked until cooldown elapses.",
            )

        # Check 3: Loop / Ping-Pong prevention (A -> B -> A)
        # If the requested target was the source in a recent failover in this window, reject bouncing back
        for e in active_events:
            if e.source_cluster_id == target_cluster_id and e.target_cluster_id == source_cluster_id:
                return (
                    False,
                    f"Failover oscillation detected: bouncing workload '{namespace}/{workload_name}' "
                    f"back to previous source '{target_cluster_id}' is prohibited within cooldown window.",
                )

        return (
            True,
            f"Failover permitted: attempt {len(active_events) + 1} of {self._max_attempts} "
            f"for workload '{namespace}/{workload_name}'.",
        )

    def record_failover(
        self,
        *,
        tenant_id: str,
        namespace: str,
        workload_name: str,
        source_cluster_id: str,
        target_cluster_id: str,
        current_time: datetime | None = None,
    ) -> None:
        """Record a completed or initiated failover event."""
        now = current_time or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

        key = (tenant_id.strip(), namespace.strip().lower(), workload_name.strip().lower())
        self._history[key].append(
            FailoverEventRecord(
                timestamp=now,
                source_cluster_id=source_cluster_id,
                target_cluster_id=target_cluster_id,
            )
        )
