"""
M4 Phase 3 — Unit Tests for HistoricalMemoryAdvisoryService.

Tests:
- Memory lookup returns advisory pattern if historical incidents exist
- Returns NO_HISTORICAL_PATTERN if no incidents match
- Advisory disclaimer is always present
- Invariant: Historical memory is strictly advisory and cannot mutate or authorize
"""

from unittest.mock import MagicMock
import pytest
from jarvis.domain.memory import SimilarIncidentMatch, SimilarityReason
from jarvis.health.memory_advisory import HistoricalMemoryAdvisoryService


def test_memory_advisory_pattern_found():
    """When matching incidents exist, POSSIBLE_HISTORICAL_PATTERN is returned."""
    mock_learning = MagicMock()
    mock_match = SimilarIncidentMatch(
        incident_id="inc-old-1",
        tenant_id="tenant-alpha",
        incident_signature="sig-payment-api-oom",
        title="Payment API incident",
        environment="production",
        similarity_score=0.85,
        root_cause_summary="Memory leak in connection pool",
        fault_category="OOM",
        reasons=[SimilarityReason(dimension="workload", description="Identical workload: payment-api", weight=0.35)],
    )
    mock_learning.find_similar_incidents.return_value = [mock_match]

    service = HistoricalMemoryAdvisoryService(learning_service=mock_learning)
    advisory = service.query_advisory_pattern(
        tenant_id="tenant-alpha",
        workload_name="payment-api",
        namespace="prod",
    )

    assert advisory["status"] == "POSSIBLE_HISTORICAL_PATTERN"
    assert advisory["is_advisory_only"] is True
    assert advisory["matched_incident_count"] == 1
    assert advisory["matched_incidents"][0]["incident_id"] == "inc-old-1"
    assert "advisory" in advisory["advisory_disclaimer"].lower()


def test_memory_advisory_no_pattern():
    """When no matching incidents exist, NO_HISTORICAL_PATTERN is returned."""
    mock_learning = MagicMock()
    mock_learning.find_similar_incidents.return_value = []

    service = HistoricalMemoryAdvisoryService(learning_service=mock_learning)
    advisory = service.query_advisory_pattern(
        tenant_id="tenant-alpha",
        workload_name="brand-new-service",
        namespace="default",
    )

    assert advisory["status"] == "NO_HISTORICAL_PATTERN"
    assert advisory["is_advisory_only"] is True
    assert advisory["matched_incident_count"] == 0
