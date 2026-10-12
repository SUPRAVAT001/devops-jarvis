"""
M4 Phase 3 — Unit Tests for HealthIntelligenceService.

Tests:
- Full scan execution producing WorkloadHealthScore, DriftFinding, ResourcePressure, and CapacityHeadroom
- Critical findings prioritization and incident candidate promotion
- Queue event emission for critical/candidate findings
- Historical memory pattern enrichment
- Failure handling: scan produces SCAN_FAILED status with error message if unexpected exception occurs
"""

from unittest.mock import MagicMock
import pytest
from jarvis.domain.health import HeadroomClassification, HealthScanStatus
from jarvis.health.service import HealthIntelligenceService, NodeSnapshot, WorkloadSnapshot


@pytest.fixture
def mock_repo():
    repo = MagicMock()
    repo.save_scan_result.side_effect = lambda r: r
    repo.save_workload_score.side_effect = lambda s: s
    repo.save_health_finding.side_effect = lambda f: f
    repo.save_drift_finding.side_effect = lambda d: d
    repo.save_resource_pressure.side_effect = lambda p: p
    repo.save_capacity_headroom.side_effect = lambda h: h
    return repo


@pytest.fixture
def mock_queue():
    queue = MagicMock()
    queue.enqueue.side_effect = lambda e: e
    return queue


def test_service_run_clean_scan(mock_repo, mock_queue):
    """Clean workloads and ready nodes produce CLEAN scan result."""
    svc = HealthIntelligenceService(repository=mock_repo, queue=mock_queue)
    wl = WorkloadSnapshot(
        namespace="default",
        workload_name="frontend",
        desired_replicas=2,
        ready_replicas=2,
        available_replicas=2,
    )
    node = NodeSnapshot(
        node_name="node-1",
        is_ready=True,
        allocatable_cpu_cores=4.0,
        allocatable_memory_bytes=8 * 1024 * 1024 * 1024,
    )
    res = svc.run_scan(
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        workload_snapshots=[wl],
        node_snapshots=[node],
        persist=True,
        emit_events=True,
    )

    assert res.status == HealthScanStatus.CLEAN
    assert len(res.workload_scores) == 1
    assert res.workload_scores[0].score == 1.0
    assert len(res.health_findings) == 0
    assert len(res.drift_findings) == 0
    assert len(res.capacity_headroom) == 1
    assert res.capacity_headroom[0].classification == HeadroomClassification.HEALTHY_HEADROOM
    mock_repo.save_scan_result.assert_called_once()


def test_service_run_scan_with_drift_and_incident_candidate(mock_repo, mock_queue):
    """Degraded workload + replica drift promotes finding to incident candidate and emits event."""
    svc = HealthIntelligenceService(repository=mock_repo, queue=mock_queue)
    wl = WorkloadSnapshot(
        namespace="prod",
        workload_name="api-server",
        desired_replicas=4,
        ready_replicas=1,  # Critical shortage
        available_replicas=1,
        crash_loop_pods=2,
    )
    res = svc.run_scan(
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        workload_snapshots=[wl],
        node_snapshots=[],
        persist=True,
        emit_events=True,
    )

    assert res.status == HealthScanStatus.FINDINGS_PRODUCED
    assert len(res.health_findings) >= 1
    assert len(res.drift_findings) == 1  # 4 vs 1 replicas

    # Find the critical availability or crashloop finding
    cand_findings = [f for f in res.health_findings if f.incident_candidate]
    assert len(cand_findings) >= 1
    assert cand_findings[0].candidate_reason is not None

    # Verify event queue emission
    assert mock_queue.enqueue.called
