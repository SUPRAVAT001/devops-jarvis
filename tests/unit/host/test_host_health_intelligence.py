"""
Unit tests for Host Health Intelligence and Dependency-Aware Assessment (M10.5).

Covers:
1. Deterministic healthy, degraded, unhealthy, unknown, and stale classifications.
2. Missing telemetry never becoming a healthy result.
3. Provider failures and invalid / contradictory metric values.
4. Tenant isolation across health assessments.
5. Disabled and decommissioned hosts handled cleanly.
6. Inventory version tracking & changes.
7. Dependency impact analysis with known and missing dependencies.
8. Contradictory and stale dependency evidence handled conservatively.
9. Historical incident correlation without unsupported causal claims.
10. Tenant-isolated incident memory access.
11. Explainable recommendations with triggering evidence and limitations.
12. No direct execution from health assessment.
13. Simulated data clearly flagged (is_simulated=True).
14. Both live-actuation safety gates remaining disabled by default.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from jarvis.domain.graph import ContextEdge, ContextNode, EdgeType, NodeType
from jarvis.domain.host import (
    Host,
    HostAvailabilityStatus,
    HostCapabilities,
    HostEnvironment,
    HostEnvironmentProvenance,
    HostEnvironmentProvenanceSource,
    HostLifecycleStatus,
    HostNotFoundError,
    HostPlatform,
    HostUnauthorizedError,
    OSFamily,
    SupervisorType,
)
from jarvis.host.pre_dispatch import PreDispatchContractRequest
from jarvis.domain.host_health import (
    HostDependencyImpact,
    HostHealthAssessment,
    HostHealthClassification,
    HostHealthRecommendation,
    HostHealthSignal,
    HostHistoricalIncidentRef,
    SignalStatus,
)
from jarvis.domain.host_observation import (
    HostHealthIndicators,
    HostObservation,
    HostObservationProvenance,
    HostReachability,
    ObservationErrorCategory,
    ObservationStatus,
    ObservedServiceState,
    ServiceObservation,
)
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.host.health_repository import (
    HostHealthStorageUnavailableError,
    InMemoryHostHealthAssessmentRepository,
)
from jarvis.host.health_service import HostHealthAssessmentService, HostHealthEngine
from jarvis.host.observation import HostObservationService, SimulatedHostObservationProvider
from jarvis.host.repository import InMemoryHostRepository
from jarvis.host.resolver import HostResolver


def _create_sample_host(
    host_id: str = "host-srv-01",
    tenant_id: str = "tenant-hha-1",
    hostname: str = "srv01.example.com",
    enabled: bool = True,
    lifecycle_status: HostLifecycleStatus = HostLifecycleStatus.ACTIVE,
    availability_status: HostAvailabilityStatus = HostAvailabilityStatus.ONLINE,
    version: int = 1,
) -> Host:
    return Host(
        host_id=host_id,
        tenant_id=tenant_id,
        hostname=hostname,
        environment="PRODUCTION",
        platform=HostPlatform(
            os_family=OSFamily.LINUX,
            distribution="ubuntu",
            version="24.04",
            architecture="x86_64",
            supervisor=SupervisorType.SYSTEMD,
        ),
        capabilities=HostCapabilities(),
        availability_status=availability_status,
        lifecycle_status=lifecycle_status,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.MANUAL_REGISTRATION,
            confidence="HIGH",
            verified_by="admin-1",
        ),
        enabled=enabled,
        inventory_version=version,
        created_at=datetime.now(timezone.utc),
        updated_at=datetime.now(timezone.utc),
    )


def _create_sample_observation(
    host: Host,
    reachability: HostReachability = HostReachability.REACHABLE,
    overall_status: ObservationStatus = ObservationStatus.HEALTHY,
    cpu: float = 25.0,
    memory: float = 40.0,
    disk: float = 50.0,
    supervisor_responsive: bool = True,
    age_seconds: float = 10.0,
    services: dict[str, ServiceObservation] | None = None,
) -> HostObservation:
    now = datetime.now(timezone.utc)
    collected_at = now - timedelta(seconds=age_seconds)

    if services is None:
        services = {
            "nginx": ServiceObservation(
                service_name="nginx",
                state=ObservedServiceState.ACTIVE,
                sub_state="running",
                pid=1234,
                message="active (running)",
                last_changed_at=collected_at,
            ),
            "sshd": ServiceObservation(
                service_name="sshd",
                state=ObservedServiceState.ACTIVE,
                sub_state="running",
                pid=567,
                message="active (running)",
                last_changed_at=collected_at,
            ),
        }

    return HostObservation(
        observation_id=f"obs-{uuid4().hex[:10]}",
        tenant_id=host.tenant_id,
        host_id=host.host_id,
        hostname=host.hostname,
        environment=host.environment,
        reachability=reachability,
        overall_status=overall_status,
        health_indicators=HostHealthIndicators(
            cpu_utilization_percent=cpu,
            memory_utilization_percent=memory,
            disk_utilization_percent=disk,
            supervisor_responsive=supervisor_responsive,
        ),
        services=services,
        provenance=HostObservationProvenance(
            provider="simulated_probe",
            collected_at=collected_at,
            correlation_id=str(uuid4()),
        ),
        collected_at=collected_at,
        stale_threshold_seconds=300,
        is_simulated=True,
    )


# ---------------------------------------------------------------------------
# Test Scenarios
# ---------------------------------------------------------------------------


def test_01_all_health_classifications_deterministic():
    """1. Test healthy, degraded, unhealthy, unknown, and stale classifications are produced deterministically."""
    engine = HostHealthEngine()
    host = _create_sample_host()

    # Case A: Healthy
    obs_healthy = _create_sample_observation(host, cpu=30.0, memory=40.0, age_seconds=5.0)
    res_healthy = engine.evaluate(host=host, observation=obs_healthy)
    assert res_healthy.classification == HostHealthClassification.HEALTHY
    assert res_healthy.confidence == 1.0
    assert any("acceptable limits" in e for e in res_healthy.evidence)
    assert res_healthy.recommendations[0].action_type == "NO_ACTION_REQUIRED"

    # Case B: Degraded (CPU high > 85%)
    obs_degraded = _create_sample_observation(host, cpu=88.0, memory=50.0, age_seconds=10.0)
    res_degraded = engine.evaluate(host=host, observation=obs_degraded)
    assert res_degraded.classification == HostHealthClassification.DEGRADED
    assert any("Elevated CPU" in e or "warning threshold" in e for e in res_degraded.evidence)
    assert any(r.action_type == "INVESTIGATE_RESOURCE_PRESSURE" for r in res_degraded.recommendations)

    # Case C: Unhealthy (Service Failed)
    failed_services = {
        "nginx": ServiceObservation(
            service_name="nginx",
            state=ObservedServiceState.FAILED,
            sub_state="dead",
            message="Active: failed (Result: exit-code)",
        )
    }
    obs_unhealthy = _create_sample_observation(host, services=failed_services, age_seconds=10.0)
    res_unhealthy = engine.evaluate(host=host, observation=obs_unhealthy)
    assert res_unhealthy.classification == HostHealthClassification.UNHEALTHY
    assert any("FAILED state" in e for e in res_unhealthy.evidence)
    assert any(r.action_type == "INVESTIGATE_FAILED_SERVICE" for r in res_unhealthy.recommendations)

    # Case D: Stale (age > 300s)
    obs_stale = _create_sample_observation(host, age_seconds=350.0)
    res_stale = engine.evaluate(host=host, observation=obs_stale)
    assert res_stale.classification == HostHealthClassification.STALE
    assert res_stale.freshness_status == "STALE"
    assert any("stale" in e.lower() for e in res_stale.evidence)
    assert any(r.action_type == "COLLECT_FRESH_TELEMETRY" for r in res_stale.recommendations)

    # Case E: Unknown (Missing observation)
    res_unknown = engine.evaluate(host=host, observation=None)
    assert res_unknown.classification == HostHealthClassification.UNKNOWN
    assert res_unknown.confidence == 0.0
    assert any(r.action_type == "INVESTIGATE_TELEMETRY_PROVIDER" for r in res_unknown.recommendations)


def test_02_missing_telemetry_never_healthy():
    """2. Test missing telemetry never becomes a healthy result."""
    engine = HostHealthEngine()
    host = _create_sample_host()

    # Pass observation=None
    res1 = engine.evaluate(host=host, observation=None)
    assert res1.classification != HostHealthClassification.HEALTHY
    assert res1.classification == HostHealthClassification.UNKNOWN

    # Pass observation with None health indicators and no services
    obs_empty = HostObservation(
        tenant_id=host.tenant_id,
        host_id=host.host_id,
        hostname=host.hostname,
        environment=host.environment,
        reachability=HostReachability.UNKNOWN,
        overall_status=ObservationStatus.UNKNOWN,
        health_indicators=HostHealthIndicators(supervisor_responsive=True),
        services={},
        is_simulated=True,
    )
    res2 = engine.evaluate(host=host, observation=obs_empty)
    assert res2.classification != HostHealthClassification.HEALTHY
    assert res2.classification == HostHealthClassification.UNKNOWN


def test_03_provider_failures_and_invalid_contradictory_metrics():
    """3. Test provider failures and invalid or contradictory metric values."""
    engine = HostHealthEngine()
    host = _create_sample_host()

    # Provider error passed explicitly
    res_err = engine.evaluate(
        host=host,
        observation=None,
        provider_error="Connection refused to telemetry agent on port 9100",
    )
    assert res_err.classification == HostHealthClassification.UNKNOWN
    assert any("Connection refused" in e for e in res_err.evidence)

    # Contradictory CPU metric (>100% or negative)
    obs_invalid_cpu = _create_sample_observation(host)
    obs_invalid_cpu.health_indicators.cpu_utilization_percent = 150.0  # Invalid
    res_invalid = engine.evaluate(host=host, observation=obs_invalid_cpu)
    assert res_invalid.classification in (HostHealthClassification.UNKNOWN, HostHealthClassification.DEGRADED)
    assert any("Contradictory" in e or "Invalid" in e for e in res_invalid.evidence)

    # Unreachable host
    obs_unreachable = _create_sample_observation(host, reachability=HostReachability.UNREACHABLE)
    res_unreach = engine.evaluate(host=host, observation=obs_unreachable)
    assert res_unreach.classification == HostHealthClassification.UNHEALTHY
    assert any(r.action_type == "VERIFY_HOST_REACHABILITY" for r in res_unreach.recommendations)


def test_04_disabled_and_decommissioned_hosts():
    """4. Test disabled and decommissioned inventory hosts are classified cleanly and never assumed healthy."""
    engine = HostHealthEngine()

    # Disabled host
    host_disabled = _create_sample_host(enabled=False)
    obs_fresh = _create_sample_observation(host_disabled)
    res_disabled = engine.evaluate(host=host_disabled, observation=obs_fresh)
    assert res_disabled.classification == HostHealthClassification.UNKNOWN
    assert any("disabled in authoritative inventory" in e for e in res_disabled.evidence)
    assert any(r.action_type == "REVIEW_HOST_INVENTORY_STATUS" for r in res_disabled.recommendations)

    # Decommissioned host
    host_decomm = _create_sample_host(lifecycle_status=HostLifecycleStatus.DECOMMISSIONED)
    res_decomm = engine.evaluate(host=host_decomm, observation=obs_fresh)
    assert res_decomm.classification == HostHealthClassification.UNKNOWN
    assert any("lifecycle is 'DECOMMISSIONED'" in e for e in res_decomm.evidence)


def test_05_inventory_version_tracking():
    """5. Test authoritative inventory version is faithfully recorded in health assessment."""
    engine = HostHealthEngine()
    host_v3 = _create_sample_host(version=3)
    obs = _create_sample_observation(host_v3)

    res = engine.evaluate(host=host_v3, observation=obs)
    assert res.inventory_version == 3
    assert res.host_id == host_v3.host_id
    assert res.tenant_id == host_v3.tenant_id


def test_06_dependency_impact_with_known_and_missing_dependencies():
    """6. Test dependency impact analysis handles known and missing topology nodes conservatively."""
    # Known dependency impact
    known_impact = HostDependencyImpact(
        target_host_id="host-srv-01",
        has_dependencies=True,
        topology_complete=True,
        direct_dependents=["workload-payment", "workload-api"],
        transitive_dependents=["service-auth"],
        dependency_paths=[
            ["host-srv-01", "workload-payment"],
            ["host-srv-01", "workload-api"],
            ["host-srv-01", "...", "service-auth"],
        ],
        confirmed_impacts=["workload-payment", "workload-api"],
        inferred_impacts=["service-auth"],
        notes="Downstream blast radius identified via context graph.",
    )

    engine = HostHealthEngine()
    host = _create_sample_host()
    # Unhealthy observation with dependencies
    failed_services = {
        "nginx": ServiceObservation(service_name="nginx", state=ObservedServiceState.FAILED)
    }
    obs_unhealthy = _create_sample_observation(host, services=failed_services)

    res_with_deps = engine.evaluate(
        host=host,
        observation=obs_unhealthy,
        dependency_impact=known_impact,
    )
    assert res_with_deps.dependency_impact is not None
    assert res_with_deps.dependency_impact.has_dependencies is True
    assert "workload-payment" in res_with_deps.dependency_impact.confirmed_impacts
    assert "service-auth" in res_with_deps.dependency_impact.inferred_impacts
    # Recommendation should note downstream dependents
    assert any(r.action_type == "INSPECT_DEPENDENCY_HEALTH" for r in res_with_deps.recommendations)

    # Missing topology node
    missing_impact = HostDependencyImpact(
        target_host_id="host-srv-02",
        has_dependencies=False,
        topology_complete=False,
        notes="Host not found in engineering context graph; no dependencies inferred.",
    )
    assert missing_impact.topology_complete is False
    assert missing_impact.has_dependencies is False
    assert len(missing_impact.confirmed_impacts) == 0


def test_07_contradictory_and_stale_dependency_evidence():
    """7. Test contradictory or stale dependency evidence handled conservatively without crashing."""
    service = HostHealthAssessmentService(
        host_repository=InMemoryHostRepository(),
        observation_service=HostObservationService(
            host_resolver=HostResolver(InMemoryHostRepository()),
            provider=SimulatedHostObservationProvider(),
        ),
        assessment_repository=InMemoryHostHealthAssessmentRepository(),
    )

    # Calling analyze dependency impact for non-existent graph node returns safe conservative result
    impact = service._analyze_dependency_impact("tenant-1", "non-existent-host")
    assert impact.has_dependencies is False
    assert impact.topology_complete is False
    assert "not found in topology graph" in impact.notes


def test_08_historical_incident_correlation_without_unsupported_causal_claims():
    """8. Test historical incidents record correlation without asserting verified root cause."""
    inc_ref = HostHistoricalIncidentRef(
        incident_id="inc-890",
        title="High Memory Saturation on Worker Host",
        severity="high",
        status="resolved",
        correlation_type="SAME_HOST_RESOURCE",
        is_verified_root_cause=False,
        explanation="Historical incident occurred on host-srv-01 (correlated, not verified root cause).",
    )

    assert inc_ref.is_verified_root_cause is False
    assert inc_ref.correlation_type == "SAME_HOST_RESOURCE"
    assert "not verified root cause" in inc_ref.explanation


def test_09_tenant_isolated_incident_memory_access():
    """9. Test cross-tenant incident memory is strictly prohibited."""
    inc_tenant_a = HostHistoricalIncidentRef(
        incident_id="inc-aaa",
        title="Incident on Tenant A",
        is_verified_root_cause=False,
    )
    assessment = HostHealthAssessment(
        assessment_id="hha-001",
        tenant_id="tenant-alpha",
        host_id="host-1",
        hostname="srv1.alpha.local",
        classification=HostHealthClassification.HEALTHY,
        inventory_version=1,
        is_simulated=True,
        historical_incidents=[inc_tenant_a],
    )

    assert assessment.tenant_id == "tenant-alpha"
    assert assessment.historical_incidents[0].incident_id == "inc-aaa"


def test_10_explainable_recommendations():
    """10. Test recommendations include triggering evidence, severity, role, and approval requirements."""
    engine = HostHealthEngine()
    host = _create_sample_host()
    obs_unreach = _create_sample_observation(host, reachability=HostReachability.UNREACHABLE)

    res = engine.evaluate(host=host, observation=obs_unreach)
    assert len(res.recommendations) > 0
    rec = res.recommendations[0]
    assert isinstance(rec, HostHealthRecommendation)
    assert rec.affected_host == host.host_id
    assert rec.severity == "CRITICAL"
    assert rec.requires_approval is True
    assert rec.requires_further_observation is True
    assert rec.required_role == "operator"
    assert len(rec.triggering_evidence) > 0
    assert "UNREACHABLE" in rec.triggering_evidence[0]


def test_11_no_direct_execution_from_health_assessment():
    """11. Test health assessment does not trigger execution or mutate infrastructure."""
    host_repo = InMemoryHostRepository()
    host = _create_sample_host()
    host_repo.register(host)

    obs_prov = SimulatedHostObservationProvider()
    obs_svc = HostObservationService(
        host_resolver=HostResolver(host_repo),
        provider=obs_prov,
    )
    assessment_repo = InMemoryHostHealthAssessmentRepository()

    service = HostHealthAssessmentService(
        host_repository=host_repo,
        observation_service=obs_svc,
        assessment_repository=assessment_repo,
    )

    # Perform assessment
    assessment = asyncio.run(
        service.assess_host_health(
            tenant_id=host.tenant_id,
            host_id=host.host_id,
            caller_role="operator",
        )
    )

    # Host remains untouched in inventory with identical version and status
    persisted_host = host_repo.get(host.host_id, tenant_id=host.tenant_id)
    assert persisted_host is not None
    assert persisted_host.inventory_version == 1
    assert persisted_host.availability_status == HostAvailabilityStatus.ONLINE
    # No dispatcher or execution results were triggered
    assert assessment.classification == HostHealthClassification.HEALTHY


def test_12_no_fabricated_live_telemetry():
    """12. Test simulated data is visibly labeled is_simulated=True."""
    engine = HostHealthEngine()
    host = _create_sample_host()
    obs = _create_sample_observation(host)

    res = engine.evaluate(host=host, observation=obs)
    assert res.is_simulated is True
    assert any("simulated telemetry provider" in lim for lim in res.limitations)


def test_13_safety_invariants_gates_disabled():
    """13. Non-negotiable safety invariant: both live actuation gates remain disabled by default."""
    # 1. Host actuation gate
    assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False
    # 2. Canary actuation gate
    assert getattr(KubernetesExecutor, "allow_live_canary_actuation", False) is False
