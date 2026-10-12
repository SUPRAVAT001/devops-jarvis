"""
M4 Phase 3 — Unit Tests for DriftDetector.

Tests:
- Replica drift detection (desired != observed)
- Image drift detection (desired container image != observed image)
- Resource limit drift detection (cpu/memory requests/limits diverged)
- Label / configuration drift detection (desired labels vs observed)
- Aligned state produces None / empty list (no false positives)
- Deterministic severity assignment
- Invariant: Drift detector does not mutate anything
"""

import pytest
from jarvis.domain.health import DriftSeverity, HealthFindingKind
from jarvis.health.drift import DriftDetector


@pytest.fixture
def detector():
    return DriftDetector()


def test_no_replica_drift_when_aligned(detector):
    """When desired == observed, detect_replica_drift returns None."""
    drift = detector.detect_replica_drift(
        scan_id="scan-1",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="default",
        workload_name="web",
        desired_replicas=3,
        observed_replicas=3,
    )
    assert drift is None


def test_replica_drift_detected_with_severity(detector):
    """When observed < desired, drift is detected with appropriate severity."""
    # Critical drift: shortfall > 50%
    crit_drift = detector.detect_replica_drift(
        scan_id="scan-2",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="default",
        workload_name="api",
        desired_replicas=4,
        observed_replicas=1,  # 75% shortfall
    )
    assert crit_drift is not None
    assert crit_drift.drift_kind == HealthFindingKind.REPLICA_DRIFT
    assert crit_drift.severity == DriftSeverity.CRITICAL
    assert crit_drift.desired_value == "4"
    assert crit_drift.observed_value == "1"
    assert "Shortfall: 3" in crit_drift.explanation

    # Medium drift: minor shortfall
    med_drift = detector.detect_replica_drift(
        scan_id="scan-3",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="default",
        workload_name="worker",
        desired_replicas=10,
        observed_replicas=9,  # 10% shortfall
    )
    assert med_drift is not None
    assert med_drift.severity == DriftSeverity.MEDIUM


def test_image_drift_detection(detector):
    """Running image differs from declared deployment image."""
    aligned = detector.detect_image_drift(
        scan_id="scan-4",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="payment",
        container_name="app",
        desired_image="payment:v2.4.1",
        observed_image="payment:v2.4.1",
    )
    assert aligned is None

    drifted = detector.detect_image_drift(
        scan_id="scan-5",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="prod",
        workload_name="payment",
        container_name="app",
        desired_image="payment:v2.4.1",
        observed_image="payment:v2.4.0",
    )
    assert drifted is not None
    assert drifted.drift_kind == HealthFindingKind.IMAGE_DRIFT
    assert drifted.severity == DriftSeverity.HIGH
    assert drifted.desired_value == "payment:v2.4.1"
    assert drifted.observed_value == "payment:v2.4.0"
    assert "payment:v2.4.0" in drifted.explanation


def test_resource_limit_drift_detection(detector):
    """Resource request/limit divergence is detected."""
    drift = detector.detect_resource_limit_drift(
        scan_id="scan-6",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="default",
        workload_name="db",
        container_name="db-container",
        resource_type="memory",
        limit_type="limits",
        desired_value="1Gi",
        observed_value="512Mi",
    )
    assert drift is not None
    assert drift.drift_kind == HealthFindingKind.RESOURCE_LIMIT_DRIFT
    assert drift.desired_value == "1Gi"
    assert drift.observed_value == "512Mi"


def test_label_config_drift_detection(detector):
    """Missing or mismatched desired labels are flagged as drift."""
    desired = {"app": "web", "tier": "frontend", "env": "prod"}
    observed = {"app": "web", "tier": "backend"}  # tier differs, env missing

    drifts = detector.detect_label_config_drift(
        scan_id="scan-7",
        tenant_id="tenant-alpha",
        cluster_id="minikube",
        namespace="default",
        workload_name="web",
        desired_labels=desired,
        observed_labels=observed,
    )
    assert len(drifts) == 2
    drift_paths = [d.field_path for d in drifts]
    assert "metadata.labels[tier]" in drift_paths
    assert "metadata.labels[env]" in drift_paths
