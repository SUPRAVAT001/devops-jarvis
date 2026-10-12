"""
Unit tests for M5.2 Multi-Source Evidence Selection, Prioritization, Conflict Detection,
and StructuredRCAContext assembly.
"""

from datetime import datetime, timezone, timedelta
import pytest

from jarvis.domain.graph import (
    ChangeKind,
    ChangeRecord,
    EngineeringContext,
    ImpactAnalysis,
    BlastRadiusClassification,
    NodeType,
)
from jarvis.domain.health import (
    DriftFinding,
    DriftSeverity,
    HealthFinding,
    HealthFindingKind,
    ResourcePressure,
)
from jarvis.domain.incident import Incident, IncidentEvidence, IncidentStatus
from jarvis.domain.observability import EventSeverity, OperationalEventType
from jarvis.rca.context import MultiSourceEvidenceSelector, StructuredRCAContext


def _create_base_incident(
    tenant_id: str = "tenant-a",
    service: str = "payment-service",
    workload: str = "payment-service",
) -> Incident:
    now = datetime.now(timezone.utc)
    evidence = [
        IncidentEvidence(
            event_id="evt-trigger-1",
            event_type=OperationalEventType.ALERT,
            severity=EventSeverity.CRITICAL,
            source="alertmanager",
            timestamp=now,
            message="Critical: Payment service crash detected with Bearer secret-token-12345",
            service=service,
            workload=workload,
            role="trigger",
        ),
        IncidentEvidence(
            event_id="evt-k8s-2",
            event_type=OperationalEventType.KUBERNETES_EVENT,
            severity=EventSeverity.ERROR,
            source="kubernetes",
            timestamp=now - timedelta(seconds=30),
            message="Pod payment-service-abc OOMKilled with exit code 137",
            service=service,
            workload=workload,
            pod="payment-service-abc",
            role="supporting",
        ),
    ]
    return Incident(
        incident_id="inc-test-multi-1",
        tenant_id=tenant_id,
        status=IncidentStatus.OPEN,
        severity=EventSeverity.CRITICAL,
        title="Payment Service Failure",
        summary="Service crash reported",
        started_at=now,
        last_observed_at=now,
        service=service,
        workload=workload,
        namespace="default",
        evidence=evidence,
        dedup_key="dedup-multi-1",
    )


def test_multi_source_evidence_selection_and_ranking():
    incident = _create_base_incident()
    now = incident.started_at

    # 1. Recent change: image updated 10 minutes prior
    change = ChangeRecord(
        tenant_id="tenant-a",
        change_kind=ChangeKind.IMAGE_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-deploy-1",
        workload_name="payment-service",
        namespace="default",
        description="Updated container image to payment-service:v2.1",
        previous_value="payment-service:v2.0",
        new_value="payment-service:v2.1",
        changed_at=now - timedelta(minutes=10),
    )

    # 2. Health finding: OOMKilled
    hf = HealthFinding(
        scan_id="scan-1",
        tenant_id="tenant-a",
        cluster_id="minikube",
        workload_name="payment-service",
        namespace="default",
        kind=HealthFindingKind.POD_OOMKILLED,
        severity="critical",
        title="Pod OOMKilled surge",
        description="Multiple pods terminated due to memory pressure",
        observed_at=now - timedelta(minutes=5),
    )

    # 3. Drift finding: desired=3, observed=1
    df = DriftFinding(
        scan_id="scan-1",
        tenant_id="tenant-a",
        cluster_id="minikube",
        namespace="default",
        workload_name="payment-service",
        drift_kind=HealthFindingKind.REPLICA_DRIFT,
        severity=DriftSeverity.HIGH,
        field_path="spec.replicas",
        desired_value="3",
        observed_value="1",
        explanation="Running replicas lower than desired spec",
        detected_at=now - timedelta(minutes=2),
    )

    selector = MultiSourceEvidenceSelector(max_events=20)
    ctx = selector.build_structured_context(
        incident=incident,
        changes=[change],
        health_findings=[hf],
        drift_findings=[df],
    )

    assert isinstance(ctx, StructuredRCAContext)
    assert len(ctx.evidence_items) == 5  # 2 op events + 1 change + 1 health + 1 drift

    # Verify ranking: trigger and OOMKilled should be among the top scored
    top_items = ctx.evidence_items[:2]
    top_sources = {item.source_type.value for item in top_items}
    assert "operational_event" in top_sources or "health_finding" in top_sources

    # Check that relevance scores are strictly bounded between 0.0 and 1.0
    for item in ctx.evidence_items:
        assert 0.0 <= item.relevance_score <= 1.0
        assert item.relevance_reason != ""
        # Non-causal language invariant: NO "caused by" in reasons
        assert "caused by" not in item.relevance_reason.lower()


def test_tenant_isolation_drops_cross_tenant_evidence():
    incident = _create_base_incident(tenant_id="tenant-secure")
    now = incident.started_at

    # Create cross-tenant change and findings
    malicious_change = ChangeRecord(
        tenant_id="tenant-malicious",
        change_kind=ChangeKind.WORKLOAD_DEPLOYED,
        source_type=NodeType.TASK,
        source_id="task-leak-1",
        workload_name="payment-service",
        namespace="default",
        description="Injected cross-tenant change",
        changed_at=now,
    )

    malicious_health = HealthFinding(
        scan_id="scan-leak",
        tenant_id="tenant-malicious",
        cluster_id="minikube",
        workload_name="payment-service",
        kind=HealthFindingKind.POD_OOMKILLED,
        severity="critical",
        title="Foreign tenant finding",
        description="Leaked diagnostic payload",
    )

    malicious_drift = DriftFinding(
        scan_id="scan-leak",
        tenant_id="tenant-malicious",
        cluster_id="minikube",
        namespace="default",
        workload_name="payment-service",
        drift_kind=HealthFindingKind.REPLICA_DRIFT,
        severity=DriftSeverity.HIGH,
        field_path="spec.replicas",
        desired_value="10",
        observed_value="1",
    )

    selector = MultiSourceEvidenceSelector()
    ctx = selector.build_structured_context(
        incident=incident,
        changes=[malicious_change],
        health_findings=[malicious_health],
        drift_findings=[malicious_drift],
    )

    # Cross-tenant evidence must NOT be present in evidence_items
    for item in ctx.evidence_items:
        assert "tenant-malicious" not in str(item.details)
        assert item.source_id not in ["task-leak-1", "scan-leak"]

    assert len(ctx.recent_changes) == 0
    assert len(ctx.health_findings) == 0
    assert len(ctx.drift_findings) == 0


def test_evidence_conflict_detection():
    incident = _create_base_incident()
    now = incident.started_at

    # Drift with image divergence: spec says v2.1, runtime observed v2.0
    image_drift = DriftFinding(
        scan_id="scan-drift-1",
        tenant_id="tenant-a",
        cluster_id="minikube",
        namespace="default",
        workload_name="payment-service",
        drift_kind=HealthFindingKind.IMAGE_DRIFT,
        severity=DriftSeverity.HIGH,
        field_path="spec.template.spec.containers[0].image",
        desired_value="payment-service:v2.1",
        observed_value="payment-service:v2.0",
        detected_at=now,
    )

    selector = MultiSourceEvidenceSelector()
    ctx = selector.build_structured_context(
        incident=incident,
        drift_findings=[image_drift],
    )

    assert len(ctx.conflicts) >= 1
    conflict = ctx.conflicts[0]
    assert conflict.dimension == "container_image"
    assert "payment-service:v2.1" in conflict.fact_a
    assert "payment-service:v2.0" in conflict.fact_b

    # Corresponding evidence item should be flagged as conflicting
    drift_item = next(e for e in ctx.evidence_items if e.source_type.value == "drift_finding")
    assert drift_item.is_conflicting is True
    assert drift_item.conflict_id == conflict.conflict_id


def test_missing_information_detection():
    incident = _create_base_incident()

    # Pass no metrics, no historical advisory, and no complete topology
    selector = MultiSourceEvidenceSelector()
    ctx = selector.build_structured_context(
        incident=incident,
        engineering_context=None,
        historical_advisory=None,
        resource_pressures=[],
    )

    assert len(ctx.missing_information) >= 2
    missing_texts = " ".join(ctx.missing_information).lower()
    assert "resource utilisation" in missing_texts or "metrics" in missing_texts
    assert "topology" in missing_texts or "historical" in missing_texts


def test_secret_scrubbing_in_evidence():
    incident = _create_base_incident()
    now = incident.started_at

    change = ChangeRecord(
        tenant_id="tenant-a",
        change_kind=ChangeKind.CONFIGURATION_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-cfg-1",
        workload_name="payment-service",
        description="Changed config password=super-secret-password-123 and api_key=xyz",
        metadata={"token": "raw-jwt-eyJh12345", "safe_param": "prod"},
        changed_at=now,
    )

    selector = MultiSourceEvidenceSelector()
    ctx = selector.build_structured_context(
        incident=incident,
        changes=[change],
    )

    # Check operational event message scrubbing
    trigger_item = next(e for e in ctx.evidence_items if e.evidence_id == "op-evt-trigger-1")
    assert "secret-token-12345" not in trigger_item.details["message"]
    assert "[REDACTED]" in trigger_item.details["message"]

    # Check change record metadata scrubbing
    change_item = next(e for e in ctx.evidence_items if e.source_type.value == "change_record")
    assert "raw-jwt-eyJh12345" not in str(change_item.details)
