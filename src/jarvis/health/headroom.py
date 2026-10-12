"""
M4 Phase 3 — Capacity Headroom Classification.

Deterministic classification of cluster or namespace capacity headroom into:
- HEALTHY_HEADROOM
- LOW_HEADROOM
- CRITICAL_HEADROOM
- UNKNOWN

INVARIANTS:
- UNKNOWN must remain a valid state when telemetry is absent or insufficient.
- Never invent capacity information.
- Classification is purely deterministic (no ML, no heuristics).
"""

from __future__ import annotations

import logging
from jarvis.domain.health import HeadroomClassification

logger = logging.getLogger("jarvis.health.headroom")

# Deterministic percentage thresholds
_CRITICAL_HEADROOM_THRESHOLD_PCT = 10.0
_LOW_HEADROOM_THRESHOLD_PCT = 20.0


def classify_headroom(
    *,
    cpu_headroom_pct: float | None = None,
    memory_headroom_pct: float | None = None,
    ready_node_count: int | None = None,
    total_node_count: int | None = None,
) -> HeadroomClassification:
    """
    Classify cluster capacity headroom deterministically.

    Rules:
    1. If neither CPU nor memory headroom is known, or total_nodes == 0:
       -> UNKNOWN
    2. If ready_nodes == 0, or any known headroom < 10%:
       -> CRITICAL_HEADROOM
    3. If ready_nodes < total_nodes, or any known headroom < 20%:
       -> LOW_HEADROOM
    4. Otherwise:
       -> HEALTHY_HEADROOM
    """
    # 1. Unknown check
    if cpu_headroom_pct is None and memory_headroom_pct is None:
        return HeadroomClassification.UNKNOWN

    if total_node_count is not None and total_node_count <= 0:
        return HeadroomClassification.UNKNOWN

    # 2. Critical check
    if ready_node_count is not None and ready_node_count == 0 and (total_node_count or 0) > 0:
        return HeadroomClassification.CRITICAL_HEADROOM

    if cpu_headroom_pct is not None and cpu_headroom_pct < _CRITICAL_HEADROOM_THRESHOLD_PCT:
        return HeadroomClassification.CRITICAL_HEADROOM

    if memory_headroom_pct is not None and memory_headroom_pct < _CRITICAL_HEADROOM_THRESHOLD_PCT:
        return HeadroomClassification.CRITICAL_HEADROOM

    # 3. Low check
    if ready_node_count is not None and total_node_count is not None:
        if ready_node_count < total_node_count:
            return HeadroomClassification.LOW_HEADROOM

    if cpu_headroom_pct is not None and cpu_headroom_pct < _LOW_HEADROOM_THRESHOLD_PCT:
        return HeadroomClassification.LOW_HEADROOM

    if memory_headroom_pct is not None and memory_headroom_pct < _LOW_HEADROOM_THRESHOLD_PCT:
        return HeadroomClassification.LOW_HEADROOM

    # 4. Healthy
    return HeadroomClassification.HEALTHY_HEADROOM
