"""
Unit tests for DependencySafetyContext and DependencyVerificationResult domain models.
"""

from datetime import datetime, timezone
import pytest
from pydantic import ValidationError

from jarvis.domain.dependency_safety import (
    CriticalDependencyPath,
    CriticalityClassification,
    DependencyHealthStatus,
    DependencyNodeRef,
    DependencySafetyContext,
    DependencyVerificationResult,
)
from jarvis.domain.graph import BlastRadiusClassification, NodeType


def test_dependency_node_ref_validation():
    ref = DependencyNodeRef(
        node_id="node-123",
        name="payment-service",
        node_type=NodeType.WORKLOAD,
        namespace="prod",
        cluster_id="c1",
        relationship_type="depends_on",
        depth=1,
        is_direct=True,
        criticality=CriticalityClassification.CRITICAL,
        health_status=DependencyHealthStatus.HEALTHY,
        health_score=0.95,
        last_observed_at=datetime.now(timezone.utc),
    )
    assert ref.name == "payment-service"
    assert ref.is_direct is True
    assert ref.criticality == CriticalityClassification.CRITICAL


def test_dependency_safety_context_defaults_and_invariants():
    ctx = DependencySafetyContext(
        tenant_id="tenant-alpha",
        target_resource="checkout-service",
        target_workload="checkout-service",
        environment="production",
        cluster="c1",
        namespace="production",
        blast_radius_classification=BlastRadiusClassification.NAMESPACE,
        blast_radius_score=0.5,
        upstream_health_status=DependencyHealthStatus.UNKNOWN,
        downstream_health_status=DependencyHealthStatus.HEALTHY,
        target_health_status=DependencyHealthStatus.DEGRADED,
        critical_dependency_health=DependencyHealthStatus.UNKNOWN,
    )

    assert ctx.tenant_id == "tenant-alpha"
    assert ctx.blast_radius_score == 0.5
    assert ctx.is_stale is False
    assert ctx.is_unknown is False
    assert ctx.transitive_dependency_count == 0


def test_unknown_and_stale_handling():
    ctx = DependencySafetyContext(
        tenant_id="tenant-beta",
        target_resource="unknown-service",
        target_workload="unknown-service",
        is_unknown=True,
        is_stale=True,
        stale_reasons=["Topology not discovered", "Telemetry > 15m old"],
        upstream_health_status=DependencyHealthStatus.UNKNOWN,
        downstream_health_status=DependencyHealthStatus.UNKNOWN,
        target_health_status=DependencyHealthStatus.UNKNOWN,
        critical_dependency_health=DependencyHealthStatus.UNKNOWN,
    )
    assert ctx.is_unknown is True
    assert ctx.is_stale is True
    assert len(ctx.stale_reasons) == 2


def test_dependency_verification_result():
    res = DependencyVerificationResult(
        tenant_id="tenant-alpha",
        action_id="act-001",
        passed=True,
        target_status=DependencyHealthStatus.HEALTHY,
        upstream_status=DependencyHealthStatus.HEALTHY,
        downstream_status=DependencyHealthStatus.HEALTHY,
        unexpected_degradation=False,
    )
    assert res.passed is True
    assert res.unexpected_degradation is False

    failed_res = DependencyVerificationResult(
        tenant_id="tenant-alpha",
        action_id="act-001",
        passed=False,
        target_status=DependencyHealthStatus.HEALTHY,
        upstream_status=DependencyHealthStatus.HEALTHY,
        downstream_status=DependencyHealthStatus.DEGRADED,
        unexpected_degradation=True,
        verification_failures=["Downstream payment-service degraded from HEALTHY to DEGRADED"],
    )
    assert failed_res.passed is False
    assert failed_res.unexpected_degradation is True
    assert len(failed_res.verification_failures) == 1
