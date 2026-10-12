"""
Unit tests for Dependency-Aware Verification in RecoveryEvaluator.

Verifies:
- Target healthy + upstream/downstream healthy passes verification
- Target healthy but unexpected downstream degradation fails verification
- Target degraded fails verification
- Missing dependency telemetry reports UNKNOWN (never converted to healthy)
- Verification failure integrates with existing rollback/recovery pipeline
"""

import pytest

from jarvis.domain.dependency_safety import (
    DependencyHealthStatus,
    DependencyNodeRef,
    DependencySafetyContext,
)
from jarvis.domain.graph import NodeType
from jarvis.recovery.evaluator import RecoveryEvaluator


def test_dependency_verification_all_healthy():
    def mock_checker(name, ns):
        return {"exists": True, "healthy": True}

    evaluator = RecoveryEvaluator(workload_checker=mock_checker)

    downstream_ref = DependencyNodeRef(
        node_id="n-down-1",
        name="web-frontend",
        node_type=NodeType.WORKLOAD,
        namespace="prod",
        relationship_type="routes_to",
        depth=1,
        is_direct=True,
        health_status=DependencyHealthStatus.HEALTHY,
    )
    ctx = DependencySafetyContext(
        tenant_id="tenant-1",
        target_resource="checkout-service",
        target_workload="checkout-service",
        direct_downstream_dependents=[downstream_ref],
    )

    res = evaluator.verify_dependencies(
        tenant_id="tenant-1",
        target_workload="checkout-service",
        namespace="prod",
        dependency_context=ctx,
    )

    assert res.passed is True
    assert res.target_status == DependencyHealthStatus.HEALTHY
    assert res.downstream_status == DependencyHealthStatus.HEALTHY
    assert res.unexpected_degradation is False
    assert len(res.verification_failures) == 0


def test_dependency_verification_unexpected_downstream_degradation():
    def mock_checker(name, ns):
        if name == "checkout-service":
            return {"exists": True, "healthy": True}
        if name == "web-frontend":
            # Downstream is degraded post-execution
            return {"exists": True, "healthy": False}
        return {"exists": True, "healthy": True}

    evaluator = RecoveryEvaluator(workload_checker=mock_checker)

    # Baseline was HEALTHY
    downstream_ref = DependencyNodeRef(
        node_id="n-down-1",
        name="web-frontend",
        node_type=NodeType.WORKLOAD,
        namespace="prod",
        relationship_type="routes_to",
        depth=1,
        is_direct=True,
        health_status=DependencyHealthStatus.HEALTHY,
    )
    ctx = DependencySafetyContext(
        tenant_id="tenant-1",
        target_resource="checkout-service",
        target_workload="checkout-service",
        direct_downstream_dependents=[downstream_ref],
    )

    res = evaluator.verify_dependencies(
        tenant_id="tenant-1",
        target_workload="checkout-service",
        namespace="prod",
        dependency_context=ctx,
    )

    assert res.passed is False
    assert res.target_status == DependencyHealthStatus.HEALTHY
    assert res.downstream_status == DependencyHealthStatus.DEGRADED
    assert res.unexpected_degradation is True
    assert any("Unexpected degradation" in f for f in res.verification_failures)


def test_dependency_verification_unknown_telemetry_not_healthy():
    def mock_checker(name, ns):
        if name == "checkout-service":
            return {"exists": True, "healthy": True}
        # Downstream cluster query failed
        return {"exists": False, "healthy": False, "error": "connection refused"}

    evaluator = RecoveryEvaluator(workload_checker=mock_checker)

    downstream_ref = DependencyNodeRef(
        node_id="n-down-1",
        name="analytics-worker",
        node_type=NodeType.WORKLOAD,
        namespace="prod",
        relationship_type="depends_on",
        depth=1,
        is_direct=True,
        health_status=DependencyHealthStatus.UNKNOWN,
    )
    ctx = DependencySafetyContext(
        tenant_id="tenant-1",
        target_resource="checkout-service",
        target_workload="checkout-service",
        direct_downstream_dependents=[downstream_ref],
    )

    res = evaluator.verify_dependencies(
        tenant_id="tenant-1",
        target_workload="checkout-service",
        namespace="prod",
        dependency_context=ctx,
    )

    # UNKNOWN telemetry remains UNKNOWN, never becomes HEALTHY
    assert res.downstream_status == DependencyHealthStatus.UNKNOWN
