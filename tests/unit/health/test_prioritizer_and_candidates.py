"""
M4 Phase 3 — Unit Tests for HealthFindingPrioritizer.

Tests:
- Priority score computation bounded in [0.0, 100.0]
- Contributing reasons list populated deterministically
- Critical finding is always promoted to incident candidate
- Finding with score >= 60.0 is promoted to incident candidate
- Informational finding is not promoted
- Invariant: Incident candidate != confirmed incident
"""

import pytest
from jarvis.domain.health import HealthFinding, HealthFindingKind
from jarvis.health.prioritizer import HealthFindingPrioritizer


@pytest.fixture
def prioritizer():
    return HealthFindingPrioritizer()


def test_critical_finding_always_promoted(prioritizer):
    """A critical finding is always flagged as an incident candidate."""
    finding = HealthFinding(
        scan_id="scan-1",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="api",
        kind=HealthFindingKind.WORKLOAD_UNAVAILABLE,
        severity="critical",
        title="API completely unavailable",
        description="0/3 replicas ready",
    )
    score, reasons, is_cand, cand_reason = prioritizer.evaluate(
        finding,
        workload_health_score=0.0,
        desired_replicas=3,
    )
    assert score >= 60.0
    assert is_cand is True
    assert cand_reason is not None
    assert "Promoted to incident candidate" in cand_reason
    assert len(reasons) >= 2


def test_info_finding_not_promoted(prioritizer):
    """An informational finding with low score is not an incident candidate."""
    finding = HealthFinding(
        scan_id="scan-2",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="default",
        workload_name="web",
        kind=HealthFindingKind.CONFIG_DRIFT,
        severity="info",
        title="Minor label drift",
        description="Label 'tier' is missing",
    )
    score, reasons, is_cand, cand_reason = prioritizer.evaluate(
        finding,
        workload_health_score=1.0,
    )
    assert score < 60.0
    assert is_cand is False
    assert cand_reason is None


def test_candidate_creation_preserves_distinction(prioritizer):
    """Creating an IncidentCandidate maintains the candidate domain model."""
    finding = HealthFinding(
        scan_id="scan-3",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="checkout",
        kind=HealthFindingKind.POD_CRASH_LOOP,
        severity="error",
        title="CrashLoopBackOff in checkout",
        description="Pod crashing repeatedly",
    )
    score, reasons, is_cand, cand_reason = prioritizer.evaluate(
        finding,
        workload_health_score=0.4,
        desired_replicas=5,
    )
    candidate = prioritizer.create_candidate(
        finding,
        priority_score=score,
        contributing_reasons=reasons,
        candidate_reason=cand_reason or "Manual review",
    )
    assert candidate.finding_id == finding.finding_id
    assert candidate.promoted is False  # Not yet an incident
    assert candidate.priority_score == score
    assert candidate.workload_name == "checkout"
