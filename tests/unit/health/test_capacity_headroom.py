"""
M4 Phase 3 — Unit Tests for Capacity Headroom Classification.

Tests:
- Classification into HEALTHY_HEADROOM, LOW_HEADROOM, CRITICAL_HEADROOM, UNKNOWN
- UNKNOWN must remain a valid state when telemetry is absent or total_nodes <= 0
- Critical headroom triggers when < 10% or ready nodes == 0
- Low headroom triggers when < 20% or ready_nodes < total_nodes
- Invariant: Never invent capacity information
"""

import pytest
from jarvis.domain.health import HeadroomClassification
from jarvis.health.headroom import classify_headroom


def test_headroom_unknown_when_metrics_absent():
    """Missing CPU and memory headroom yields UNKNOWN."""
    res = classify_headroom(cpu_headroom_pct=None, memory_headroom_pct=None)
    assert res == HeadroomClassification.UNKNOWN


def test_headroom_unknown_when_zero_nodes():
    """Zero total nodes yields UNKNOWN (cluster not registered / no data)."""
    res = classify_headroom(
        cpu_headroom_pct=50.0,
        memory_headroom_pct=50.0,
        ready_node_count=0,
        total_node_count=0,
    )
    assert res == HeadroomClassification.UNKNOWN


def test_headroom_critical_when_zero_ready_nodes():
    """Zero ready nodes in a registered cluster is CRITICAL."""
    res = classify_headroom(
        cpu_headroom_pct=50.0,
        memory_headroom_pct=50.0,
        ready_node_count=0,
        total_node_count=3,
    )
    assert res == HeadroomClassification.CRITICAL_HEADROOM


def test_headroom_critical_when_margin_under_10_percent():
    """Headroom margin < 10% triggers CRITICAL_HEADROOM."""
    res_cpu = classify_headroom(
        cpu_headroom_pct=8.5,
        memory_headroom_pct=40.0,
        ready_node_count=3,
        total_node_count=3,
    )
    assert res_cpu == HeadroomClassification.CRITICAL_HEADROOM

    res_mem = classify_headroom(
        cpu_headroom_pct=40.0,
        memory_headroom_pct=5.0,
        ready_node_count=3,
        total_node_count=3,
    )
    assert res_mem == HeadroomClassification.CRITICAL_HEADROOM


def test_headroom_low_when_nodes_unready_or_under_20_percent():
    """Headroom margin < 20% or unready nodes triggers LOW_HEADROOM."""
    res_unready = classify_headroom(
        cpu_headroom_pct=50.0,
        memory_headroom_pct=50.0,
        ready_node_count=2,
        total_node_count=3,
    )
    assert res_unready == HeadroomClassification.LOW_HEADROOM

    res_pct = classify_headroom(
        cpu_headroom_pct=15.0,
        memory_headroom_pct=30.0,
        ready_node_count=3,
        total_node_count=3,
    )
    assert res_pct == HeadroomClassification.LOW_HEADROOM


def test_headroom_healthy():
    """Adequate margins and all nodes ready yields HEALTHY_HEADROOM."""
    res = classify_headroom(
        cpu_headroom_pct=65.0,
        memory_headroom_pct=72.0,
        ready_node_count=3,
        total_node_count=3,
    )
    assert res == HeadroomClassification.HEALTHY_HEADROOM
