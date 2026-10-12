"""
Unit tests for DependencySafetyAnalyzer and DependencySafetyContext construction.

Verifies:
- Safe remediation context with healthy dependencies
- Unhealthy upstream dependency detection
- Degraded downstream dependent detection
- Missing topology yields UNKNOWN (never assumes healthy or no impact)
- Stale topology and stale health detection (>15 minutes)
- Strict tenant isolation
"""

from datetime import datetime, timedelta, timezone
from uuid import uuid4
import pytest

from jarvis.domain.dependency_safety import (
    CriticalityClassification,
    DependencyHealthStatus,
)
from jarvis.domain.graph import BlastRadiusClassification, NodeType
from jarvis.domain.health import WorkloadHealthScore
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.safety import DependencySafetyAnalyzer
from jarvis.graph.topology import DeterministicTopologyBuilder
from jarvis.health.repository import HealthIntelligenceRepository


@pytest.fixture
def graph_repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def health_repo():
    return HealthIntelligenceRepository()


@pytest.fixture
def builder(graph_repo):
    return DeterministicTopologyBuilder(graph_repo)


@pytest.fixture
def analyzer(graph_repo, health_repo):
    return DependencySafetyAnalyzer(graph_repo, health_repo)


@pytest.fixture
def tenant():
    return f"tenant-safe-{uuid4().hex[:8]}"


def test_build_safety_context_healthy(builder, analyzer, health_repo, tenant):
    now = datetime.now(timezone.utc)
    app = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="order-api",
        observed_at=now,
    )
    db = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="order-db",
        labels={"criticality": "critical"},
        observed_at=now,
    )
    builder.register_dependency(tenant, app.node_id, db.node_id, "order-api depends on order-db", observed_at=now)

    # Record healthy score for both
    health_repo.save_workload_score(
        WorkloadHealthScore(
            tenant_id=tenant,
            cluster_id="c1",
            namespace="prod",
            workload_name="order-api",
            score=1.0,
            observed_at=now,
        )
    )
    health_repo.save_workload_score(
        WorkloadHealthScore(
            tenant_id=tenant,
            cluster_id="c1",
            namespace="prod",
            workload_name="order-db",
            score=1.0,
            observed_at=now,
        )
    )

    ctx = analyzer.build_safety_context(
        tenant_id=tenant,
        target_workload="order-api",
        namespace="prod",
        cluster_id="c1",
        current_time=now,
    )

    assert ctx.target_workload == "order-api"
    assert ctx.is_unknown is False
    assert ctx.is_stale is False
    assert ctx.target_health_status == DependencyHealthStatus.HEALTHY
    assert ctx.upstream_health_status == DependencyHealthStatus.HEALTHY
    assert len(ctx.direct_upstream_dependencies) == 1
    assert ctx.direct_upstream_dependencies[0].name == "order-db"
    assert ctx.direct_upstream_dependencies[0].criticality == CriticalityClassification.CRITICAL


def test_build_safety_context_unhealthy_upstream(builder, analyzer, health_repo, tenant):
    now = datetime.now(timezone.utc)
    app = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="checkout-api",
        observed_at=now,
    )
    payment = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="payment-svc",
        labels={"tier": "tier-0"},
        observed_at=now,
    )
    builder.register_dependency(tenant, app.node_id, payment.node_id, "checkout calls payment", observed_at=now)

    # payment-svc is UNHEALTHY (score = 0.2)
    health_repo.save_workload_score(
        WorkloadHealthScore(
            tenant_id=tenant,
            cluster_id="c1",
            namespace="prod",
            workload_name="payment-svc",
            score=0.2,
            observed_at=now,
        )
    )

    ctx = analyzer.build_safety_context(
        tenant_id=tenant,
        target_workload="checkout-api",
        namespace="prod",
        cluster_id="c1",
        current_time=now,
    )

    assert ctx.upstream_health_status == DependencyHealthStatus.UNHEALTHY
    assert ctx.critical_dependency_health == DependencyHealthStatus.UNHEALTHY
    assert any("payment-svc" in c for c in ctx.dependency_constraints)
    assert any("UNHEALTHY" in w for w in ctx.advisory_warnings)


def test_build_safety_context_degraded_downstream(builder, analyzer, health_repo, tenant):
    now = datetime.now(timezone.utc)
    backend = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="auth-backend",
        observed_at=now,
    )
    frontend = builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="web-frontend",
        observed_at=now,
    )
    # frontend calls backend -> frontend is DOWNSTREAM dependent of backend
    builder.register_dependency(tenant, frontend.node_id, backend.node_id, "frontend calls backend", observed_at=now)

    # web-frontend is DEGRADED (score = 0.5)
    health_repo.save_workload_score(
        WorkloadHealthScore(
            tenant_id=tenant,
            cluster_id="c1",
            namespace="prod",
            workload_name="web-frontend",
            score=0.5,
            observed_at=now,
        )
    )

    ctx = analyzer.build_safety_context(
        tenant_id=tenant,
        target_workload="auth-backend",
        namespace="prod",
        cluster_id="c1",
        current_time=now,
    )

    assert ctx.downstream_health_status == DependencyHealthStatus.DEGRADED
    assert any("web-frontend" in c for c in ctx.dependency_constraints)
    assert any("web-frontend" in v for v in ctx.verification_requirements)


def test_build_safety_context_missing_topology_is_unknown(analyzer, tenant):
    ctx = analyzer.build_safety_context(
        tenant_id=tenant,
        target_workload="non-existent-workload",
        namespace="prod",
        cluster_id="c1",
    )

    assert ctx.is_unknown is True
    assert ctx.blast_radius_classification == BlastRadiusClassification.UNKNOWN
    # INVARIANT: UNKNOWN is never healthy
    assert ctx.upstream_health_status == DependencyHealthStatus.UNKNOWN
    assert ctx.downstream_health_status == DependencyHealthStatus.UNKNOWN
    assert ctx.target_health_status == DependencyHealthStatus.UNKNOWN


def test_build_safety_context_stale_detection(builder, analyzer, health_repo, tenant):
    # Old observation: 20 minutes ago (> 15 min threshold)
    past = datetime.now(timezone.utc) - timedelta(minutes=20)
    now = datetime.now(timezone.utc)

    builder.build_workload_topology(
        tenant_id=tenant,
        cluster_id="c1",
        namespace="prod",
        workload_name="legacy-app",
        observed_at=past,
    )
    health_repo.save_workload_score(
        WorkloadHealthScore(
            tenant_id=tenant,
            cluster_id="c1",
            namespace="prod",
            workload_name="legacy-app",
            score=1.0,
            observed_at=past,
        )
    )

    ctx = analyzer.build_safety_context(
        tenant_id=tenant,
        target_workload="legacy-app",
        namespace="prod",
        cluster_id="c1",
        current_time=now,
    )

    assert ctx.is_stale is True
    assert len(ctx.stale_reasons) > 0
    assert any("freshness threshold" in r for r in ctx.stale_reasons)


def test_build_safety_context_tenant_isolation(builder, analyzer, health_repo):
    now = datetime.now(timezone.utc)
    tenant_a = f"tenant-a-{uuid4().hex[:6]}"
    tenant_b = f"tenant-b-{uuid4().hex[:6]}"

    # Tenant B has secret workload and unhealthy dependencies
    builder.build_workload_topology(
        tenant_id=tenant_b,
        cluster_id="c1",
        namespace="prod",
        workload_name="shared-name",
        labels={"criticality": "critical"},
        observed_at=now,
    )
    health_repo.save_workload_score(
        WorkloadHealthScore(
            tenant_id=tenant_b,
            cluster_id="c1",
            namespace="prod",
            workload_name="shared-name",
            score=0.1,
            observed_at=now,
        )
    )

    # Tenant A asks for safety context on "shared-name"
    ctx_a = analyzer.build_safety_context(
        tenant_id=tenant_a,
        target_workload="shared-name",
        namespace="prod",
        cluster_id="c1",
        current_time=now,
    )

    # Must NOT see Tenant B's node or health!
    assert ctx_a.tenant_id == tenant_a
    assert ctx_a.is_unknown is True  # Because shared-name doesn't exist in Tenant A
    assert ctx_a.target_health_status == DependencyHealthStatus.UNKNOWN
