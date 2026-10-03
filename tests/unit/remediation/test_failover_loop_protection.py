"""
Unit tests for FailoverLoopProtection.
"""

from datetime import datetime, timedelta, timezone
import pytest

from jarvis.remediation.loop_protection import FailoverLoopProtection


def test_initial_failover_permitted():
    lp = FailoverLoopProtection(cooldown_seconds=300, max_attempts_in_window=2)
    permitted, reason = lp.can_failover(
        tenant_id="tenant-1",
        namespace="default",
        workload_name="api",
        source_cluster_id="cluster-a",
        target_cluster_id="cluster-b",
    )
    assert permitted is True
    assert "initial failover attempt" in reason


def test_failover_cooldown_blocks_rapid_subsequent_attempt():
    lp = FailoverLoopProtection(cooldown_seconds=300, max_attempts_in_window=3)
    t0 = datetime(2026, 10, 2, 12, 0, 0, tzinfo=timezone.utc)

    # First failover
    lp.record_failover(
        tenant_id="tenant-1",
        namespace="default",
        workload_name="api",
        source_cluster_id="cluster-a",
        target_cluster_id="cluster-b",
        current_time=t0,
    )

    # Attempt 60 seconds later (cooldown active: 300s window)
    t1 = t0 + timedelta(seconds=60)
    permitted, reason = lp.can_failover(
        tenant_id="tenant-1",
        namespace="default",
        workload_name="api",
        source_cluster_id="cluster-b",
        target_cluster_id="cluster-c",
        current_time=t1,
    )
    assert permitted is False
    assert "cooldown active" in reason.lower()
    assert "240s remaining" in reason

    # Attempt after cooldown elapses (301s later)
    t2 = t0 + timedelta(seconds=301)
    permitted, reason = lp.can_failover(
        tenant_id="tenant-1",
        namespace="default",
        workload_name="api",
        source_cluster_id="cluster-b",
        target_cluster_id="cluster-c",
        current_time=t2,
    )
    assert permitted is True


def test_oscillation_ping_pong_blocked():
    lp = FailoverLoopProtection(cooldown_seconds=300, max_attempts_in_window=5, window_seconds=1800)
    t0 = datetime(2026, 10, 2, 12, 0, 0, tzinfo=timezone.utc)

    # Failover: cluster-a -> cluster-b
    lp.record_failover(
        tenant_id="tenant-1",
        namespace="default",
        workload_name="payment",
        source_cluster_id="cluster-a",
        target_cluster_id="cluster-b",
        current_time=t0,
    )

    # Cooldown expires, but attempting to bounce back: cluster-b -> cluster-a
    t1 = t0 + timedelta(seconds=350)
    permitted, reason = lp.can_failover(
        tenant_id="tenant-1",
        namespace="default",
        workload_name="payment",
        source_cluster_id="cluster-b",
        target_cluster_id="cluster-a",
        current_time=t1,
    )
    assert permitted is False
    assert "oscillation detected" in reason.lower()


def test_max_attempts_in_sliding_window_exhausted():
    lp = FailoverLoopProtection(cooldown_seconds=60, max_attempts_in_window=2, window_seconds=1800)
    t0 = datetime(2026, 10, 2, 12, 0, 0, tzinfo=timezone.utc)

    # Attempt 1
    lp.record_failover(
        tenant_id="tenant-1",
        namespace="default",
        workload_name="cart",
        source_cluster_id="cluster-a",
        target_cluster_id="cluster-b",
        current_time=t0,
    )

    # Attempt 2 after cooldown
    t1 = t0 + timedelta(seconds=70)
    lp.record_failover(
        tenant_id="tenant-1",
        namespace="default",
        workload_name="cart",
        source_cluster_id="cluster-b",
        target_cluster_id="cluster-c",
        current_time=t1,
    )

    # Attempt 3: exceeds max_attempts (2) within 1800s window
    t2 = t1 + timedelta(seconds=70)
    permitted, reason = lp.can_failover(
        tenant_id="tenant-1",
        namespace="default",
        workload_name="cart",
        source_cluster_id="cluster-c",
        target_cluster_id="cluster-d",
        current_time=t2,
    )
    assert permitted is False
    assert "Maximum failover attempts" in reason
