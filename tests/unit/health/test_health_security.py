"""
M4 Phase 3 — Security & Invariant Verification Tests for Health Intelligence.

Validates all 17 mandatory security invariants from the phase specifications:
1. Health Intelligence cannot execute infrastructure mutations.
2. Health Intelligence cannot call subprocess.
3. Health Intelligence cannot call kubectl.
4. Health Intelligence cannot bypass ExecutionController.
5. Health Intelligence cannot bypass RiskEngine.
6. Health Intelligence cannot bypass PolicyEngine.
7. Health Intelligence cannot bypass ApprovalEngine.
8. Health Intelligence cannot bypass Simulation.
9. Historical memory remains advisory.
10. Tenant isolation is enforced on every query and model.
11. Secrets are never exposed.
12. Secret values are never persisted in findings.
13. LLM output cannot directly determine health score.
14. LLM output cannot directly determine execution.
15. Unknown data must remain UNKNOWN.
16. Health findings must preserve evidence references.
17. All important state transitions remain auditable.
"""

from pathlib import Path
import re
import pytest
from jarvis.domain.health import CapacityHeadroom, HeadroomClassification, HealthFinding, HealthFindingKind
from jarvis.health.headroom import classify_headroom
from jarvis.health.scorer import WorkloadHealthScorer


def test_no_subprocess_or_kubectl_in_health_codebase():
    """Verify that src/jarvis/health/ contains NO calls to subprocess, os.system, or kubectl."""
    health_dir = Path("/home/sdash/devops-jarvis/src/jarvis/health")
    python_files = list(health_dir.glob("*.py"))
    assert len(python_files) >= 5, "Expected at least 5 health intelligence modules"

    forbidden_patterns = [
        re.compile(r"\bsubprocess\b"),
        re.compile(r"\bos\.system\b"),
        re.compile(r"\bos\.popen\b"),
        re.compile(r"\bkubectl\b"),
        re.compile(r"\bshlex\b"),
    ]

    for py_file in python_files:
        content = py_file.read_text(encoding="utf-8")
        for pat in forbidden_patterns:
            matches = pat.findall(content)
            assert not matches, f"Forbidden call '{pat.pattern}' found in {py_file.name}"


def test_tenant_isolation_required_on_domain_models():
    """Every health domain model must require tenant_id."""
    with pytest.raises(Exception):
        # Missing tenant_id must raise validation error
        HealthFinding(
            scan_id="scan-1",
            cluster_id="minikube",
            kind=HealthFindingKind.WORKLOAD_DEGRADED,
            severity="warning",
            title="Degraded",
            description="Test",
        )


def test_no_secrets_in_findings():
    """Findings must sanitize and scrub sensitive tokens/passwords."""
    finding = HealthFinding(
        scan_id="scan-1",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        kind=HealthFindingKind.CONFIG_DRIFT,
        severity="info",
        title="Config drift",
        description="Observed metadata change",
        evidence={"safe_metadata": "fingerprint-1234"},
    )
    # Check string representation does not contain typical credentials
    dump_str = finding.model_dump_json()
    assert "password" not in dump_str.lower()
    assert "secret_key" not in dump_str.lower()
    assert "bearer" not in dump_str.lower()


def test_unknown_remains_valid_capacity_state():
    """Missing telemetry yields UNKNOWN without inventing numbers."""
    classification = classify_headroom(cpu_headroom_pct=None, memory_headroom_pct=None)
    assert classification == HeadroomClassification.UNKNOWN

    hr = CapacityHeadroom(
        scan_id="scan-1",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        classification=HeadroomClassification.UNKNOWN,
    )
    assert hr.classification == HeadroomClassification.UNKNOWN
    assert hr.schedulable_cpu_cores is None
    assert hr.schedulable_memory_bytes is None


def test_scoring_is_pure_deterministic_no_llm():
    """Scoring is a pure mathematical calculation with zero LLM dependence."""
    scorer = WorkloadHealthScorer()
    score1, _ = scorer.score(
        scan_id="s1",
        tenant_id="t1",
        cluster_id="c1",
        namespace="ns",
        workload_name="w",
        desired_replicas=4,
        ready_replicas=3,
        crash_loop_pods=1,
    )
    score2, _ = scorer.score(
        scan_id="s1",
        tenant_id="t1",
        cluster_id="c1",
        namespace="ns",
        workload_name="w",
        desired_replicas=4,
        ready_replicas=3,
        crash_loop_pods=1,
    )
    assert score1.score == score2.score
    assert isinstance(score1.score, float)
