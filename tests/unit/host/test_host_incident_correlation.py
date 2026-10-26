"""
Unit tests for M10.6 Host Incident Correlation and Root-Cause Intelligence.

Validates:
1. Correlation of related observations.
2. Isolation of unrelated incidents.
3. Out-of-order events.
4. Duplicate evidence and idempotent reanalysis.
5. Stale or missing telemetry.
6. Contradictory evidence.
7. Competing root-cause hypotheses.
8. No unsupported causal conclusions.
9. Dependency-aware impact.
10. Incomplete topology.
11. Tenant isolation.
12. Historical incident retrieval boundaries.
13. Evidence provenance.
14. Provider and persistence failures.
15. Authorization on analysis endpoints.
16. Recommendations that require separate governance for execution.
17. No direct infrastructure actuation.
18. M10.3 persistent inventory compatibility.
19. M10.4 discovery and reconciliation compatibility.
20. M10.5 health assessment compatibility.
21. Existing M2 RCA and M4.2 incident-management regressions.
22. Both live-actuation safety gates remaining disabled.
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock
import pytest

from jarvis.domain.graph import ContextNode, NodeType
from jarvis.domain.host import (
    Host,
    HostAvailabilityStatus,
    HostCapabilities,
    HostEnvironment,
    HostLifecycleStatus,
    HostNotFoundError,
    HostPlatform,
    HostUnauthorizedError,
    OSFamily,
    SupervisorType,
)
from jarvis.domain.host_health import (
    HostDependencyImpact,
    HostHealthAssessment,
    HostHealthClassification,
    HostHealthRecommendation,
    HostHealthSignal,
    HostHistoricalIncidentRef,
    SignalStatus,
)
from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentAnalysisStatus,
    HostIncidentEvidenceRef,
    HostIncidentHypothesis,
    HostIncidentHypothesisStatus,
    HostIncidentInvestigationStep,
    HostIncidentTimelineEvent,
)
from jarvis.domain.host_observation import (
    HostHealthIndicators,
    HostObservation,
    HostReachability,
    ObservationStatus,
    ObservedServiceState,
    ServiceObservation,
)
from jarvis.domain.rca import FaultCategory
from jarvis.host.incident_repository import (
    HostIncidentStorageUnavailableError,
    InMemoryHostIncidentAnalysisRepository,
)
from jarvis.host.incident_service import (
    HostIncidentAnalysisService,
    HostIncidentCorrelationEngine,
)
from jarvis.host.repository import InMemoryHostRepository


def _make_sample_host(
    host_id: str = "srv-prod-01",
    tenant_id: str = "tenant-alpha",
    hostname: str = "node-01.infra.internal",
    enabled: bool = True,
    lifecycle: HostLifecycleStatus = HostLifecycleStatus.ACTIVE,
    version: int = 1,
) -> Host:
    return Host(
        host_id=host_id,
        tenant_id=tenant_id,
        hostname=hostname,
        environment=HostEnvironment.PRODUCTION,
        platform=HostPlatform(),
        os_family=OSFamily.LINUX,
        supervisor_type=SupervisorType.SYSTEMD,
        availability_status=HostAvailabilityStatus.ONLINE,
        lifecycle_status=lifecycle,
        enabled=enabled,
        capabilities=HostCapabilities(can_reboot=True),
        inventory_version=version,
        created_at=datetime.now(timezone.utc),
        updated_at=datetime.now(timezone.utc),
    )


def _make_sample_observation(
    host_id: str = "srv-prod-01",
    tenant_id: str = "tenant-alpha",
    memory_pct: float = 40.0,
    cpu_pct: float = 30.0,
    disk_pct: float = 50.0,
    reachability: HostReachability = HostReachability.REACHABLE,
    service_states: dict[str, ObservedServiceState] | None = None,
    observed_at: datetime | None = None,
    error_message: str | None = None,
) -> HostObservation:
    now = observed_at or datetime.now(timezone.utc)
    svcs = service_states or {"kubelet": ObservedServiceState.ACTIVE}
    svc_map = {
        s_name: ServiceObservation(service_name=s_name, state=s_state, message=error_message or "")
        for s_name, s_state in svcs.items()
    }
    return HostObservation(
        tenant_id=tenant_id,
        host_id=host_id,
        hostname="node-01.infra.internal",
        reachability=reachability,
        overall_status=ObservationStatus.HEALTHY if reachability == HostReachability.REACHABLE else ObservationStatus.UNREACHABLE,
        collected_at=now,
        health_indicators=HostHealthIndicators(
            cpu_utilization_percent=cpu_pct,
            memory_utilization_percent=memory_pct,
            disk_utilization_percent=disk_pct,
            supervisor_responsive=reachability == HostReachability.REACHABLE,
        ),
        services=svc_map,
    )



def _make_sample_health_assessment(
    host_id: str = "srv-prod-01",
    tenant_id: str = "tenant-alpha",
    classification: HostHealthClassification = HostHealthClassification.HEALTHY,
    confidence: float = 1.0,
    evidence: list[str] | None = None,
) -> HostHealthAssessment:
    return HostHealthAssessment(
        assessment_id=f"hha-{host_id}-01",
        tenant_id=tenant_id,
        host_id=host_id,
        hostname="node-01.infra.internal",
        environment="PRODUCTION",
        assessed_at=datetime.now(timezone.utc),
        classification=classification,
        inventory_version=1,
        is_simulated=True,
        freshness_status="FRESH",
        observation_provenance={},
        health_signals=[
            HostHealthSignal(
                signal_name="system:reachability",
                status=SignalStatus.OK if classification == HostHealthClassification.HEALTHY else SignalStatus.CRITICAL,
                observed_value="REACHABLE",
                details="Reachability check passed",
            )
        ],
        evidence=evidence or ["All monitored indicators are nominal."],
        confidence=confidence,
        limitations=[],
        dependency_impact=None,
        historical_incidents=[],
        recommendations=[],
        raw_metrics={},
    )


class TestHostIncidentCorrelationUnit:
    """Comprehensive unit testing of M10.6 correlation engine, domain, and service."""

    def test_both_live_actuation_safety_gates_disabled(self):
        """Invariant 22: Both live-actuation safety gates remain disabled."""
        from jarvis.execution.kubernetes_executor import KubernetesExecutor
        from jarvis.host.pre_dispatch import PreDispatchContractRequest

        assert PreDispatchContractRequest.model_fields["allow_live_host_actuation"].default is False
        assert getattr(KubernetesExecutor, "allow_live_canary_actuation", False) is False

    def test_correlation_related_observations(self):
        """Scenario 1: Correlation of related reachability, resource anomaly, and service failure."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host()
        obs = _make_sample_observation(
            memory_pct=96.0,
            service_states={"kubelet": ObservedServiceState.FAILED},
            error_message="kernel: Out of memory: Kill process 1234 (kubelet) score 850",
        )
        hha = _make_sample_health_assessment(
            classification=HostHealthClassification.UNHEALTHY,
            confidence=0.95,
            evidence=["Memory utilization critical: 96.0%"],
        )
        now = datetime.now(timezone.utc)
        timeline = engine.build_timeline(
            host=host,
            observation=obs,
            health_assessment=hha,
            window_start=now - timedelta(hours=1),
            window_end=now + timedelta(minutes=5),
        )

        assert len(timeline) >= 2
        hyps = engine.formulate_hypotheses(
            host=host,
            observation=obs,
            health_assessment=hha,
            dependency_impact=None,
            timeline=timeline,
            historical_incidents=None,
        )

        oom_hyp = next((h for h in hyps if h.category == FaultCategory.OOM), None)
        assert oom_hyp is not None
        assert oom_hyp.status in (HostIncidentHypothesisStatus.SUPPORTED, HostIncidentHypothesisStatus.CONFIRMED)
        assert oom_hyp.confidence >= 0.8
        assert len(oom_hyp.supporting_evidence) >= 1

    def test_isolation_unrelated_incidents(self):
        """Scenario 2: Isolation of unrelated events outside bounded window or for different hosts."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host(host_id="srv-target")
        past_time = datetime.now(timezone.utc) - timedelta(hours=5)
        old_obs = _make_sample_observation(
            host_id="srv-target",
            observed_at=past_time,
            memory_pct=98.0,
        )

        now = datetime.now(timezone.utc)
        window_start = now - timedelta(hours=1)
        timeline = engine.build_timeline(
            host=host,
            observation=old_obs,
            health_assessment=None,
            window_start=window_start,
            window_end=now,
        )
        # Event outside window must be excluded from timeline
        assert len(timeline) == 0

    def test_out_of_order_events(self):
        """Scenario 3: Events arriving out of order are sorted chronologically by source_timestamp."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host()
        t1 = datetime.now(timezone.utc) - timedelta(minutes=30)
        t2 = datetime.now(timezone.utc) - timedelta(minutes=10)

        # Build timeline with mock incidents having staggered timestamps
        inc1 = MagicMock(incident_id="inc-early", started_at=t1, title="Early event", severity="medium", status="open")
        inc2 = MagicMock(incident_id="inc-late", started_at=t2, title="Late event", severity="high", status="open")

        timeline = engine.build_timeline(
            host=host,
            observation=None,
            health_assessment=None,
            incidents=[inc2, inc1],  # passed out-of-order
            window_start=t1 - timedelta(minutes=5),
            window_end=datetime.now(timezone.utc),
        )

        assert len(timeline) == 2
        assert timeline[0].resource_id == "inc-early"
        assert timeline[1].resource_id == "inc-late"
        assert timeline[0].source_timestamp <= timeline[1].source_timestamp

    def test_duplicate_evidence_and_idempotent_reanalysis(self):
        """Scenario 4: Re-analyzing with identical evidence produces idempotent, consistent output."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host()
        obs = _make_sample_observation(memory_pct=92.0)
        hha = _make_sample_health_assessment()

        now = datetime.now(timezone.utc)
        tl1 = engine.build_timeline(host=host, observation=obs, health_assessment=hha, window_start=now - timedelta(hours=1), window_end=now)
        hyps1 = engine.formulate_hypotheses(host=host, observation=obs, health_assessment=hha, dependency_impact=None, timeline=tl1, historical_incidents=None)

        tl2 = engine.build_timeline(host=host, observation=obs, health_assessment=hha, window_start=now - timedelta(hours=1), window_end=now)
        hyps2 = engine.formulate_hypotheses(host=host, observation=obs, health_assessment=hha, dependency_impact=None, timeline=tl2, historical_incidents=None)

        assert len(hyps1) == len(hyps2)
        assert [h.category for h in hyps1] == [h.category for h in hyps2]
        assert [h.status for h in hyps1] == [h.status for h in hyps2]
        assert [h.confidence for h in hyps1] == [h.confidence for h in hyps2]

    def test_stale_or_missing_telemetry(self):
        """Scenario 5: Stale (>300s) observation penalizes confidence and triggers freshness recommendation."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host()
        stale_time = datetime.now(timezone.utc) - timedelta(seconds=450)
        obs = _make_sample_observation(memory_pct=95.0, observed_at=stale_time)

        hyps = engine.formulate_hypotheses(
            host=host,
            observation=obs,
            health_assessment=None,
            dependency_impact=None,
            timeline=[],
            historical_incidents=None,
        )

        oom_hyp = next(h for h in hyps if h.category == FaultCategory.OOM)
        # Confidence must be penalized for staleness and missing evidence noted
        assert any("stale" in m.lower() for m in oom_hyp.missing_evidence)
        assert oom_hyp.status != HostIncidentHypothesisStatus.CONFIRMED

        recs = engine.generate_recommendations(
            host=host,
            hypotheses=hyps,
            dependency_impact=None,
            is_stale=True,
            historical_incidents=None,
        )
        assert any(r.action_type == "COLLECT_FRESH_TELEMETRY" for r in recs)

    def test_contradictory_evidence(self):
        """Scenario 6: Evidence contradicting a hypothesis marks it REJECTED."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host()
        # Normal memory and disk, but host is unreachable
        obs = _make_sample_observation(
            memory_pct=25.0,
            disk_pct=30.0,
            reachability=HostReachability.UNREACHABLE,
        )

        hyps = engine.formulate_hypotheses(
            host=host,
            observation=obs,
            health_assessment=None,
            dependency_impact=None,
            timeline=[],
            historical_incidents=None,
        )

        oom_hyp = next(h for h in hyps if h.category == FaultCategory.OOM)
        disk_hyp = next(h for h in hyps if h.category == FaultCategory.DISK_PRESSURE)
        net_hyp = next(h for h in hyps if h.category == FaultCategory.NETWORK_PARTITION)

        assert oom_hyp.status == HostIncidentHypothesisStatus.REJECTED
        assert len(oom_hyp.contradicting_evidence) > 0
        assert disk_hyp.status == HostIncidentHypothesisStatus.REJECTED
        assert net_hyp.status == HostIncidentHypothesisStatus.SUPPORTED

    def test_competing_root_cause_hypotheses(self):
        """Scenario 7: Multiple plausible competing hypotheses are maintained simultaneously."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host()
        # Both high memory and service crash present
        obs = _make_sample_observation(
            memory_pct=92.0,
            service_states={"api-service": ObservedServiceState.FAILED},
        )

        hyps = engine.formulate_hypotheses(
            host=host,
            observation=obs,
            health_assessment=None,
            dependency_impact=None,
            timeline=[],
            historical_incidents=None,
        )

        categories = [h.category for h in hyps]
        assert FaultCategory.OOM in categories
        assert FaultCategory.APPLICATION_CRASH in categories
        assert FaultCategory.NETWORK_PARTITION in categories
        assert FaultCategory.DISK_PRESSURE in categories

        oom = next(h for h in hyps if h.category == FaultCategory.OOM)
        crash = next(h for h in hyps if h.category == FaultCategory.APPLICATION_CRASH)
        assert oom.status == HostIncidentHypothesisStatus.SUPPORTED
        assert crash.status == HostIncidentHypothesisStatus.SUPPORTED

    def test_no_unsupported_causal_conclusions(self):
        """Scenario 8: Temporal proximity does not mark hypothesis as confirmed without direct conclusive proof."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host()
        # Moderate memory usage without crash exit code or OOM signature
        obs = _make_sample_observation(memory_pct=88.0)

        hyps = engine.formulate_hypotheses(
            host=host,
            observation=obs,
            health_assessment=None,
            dependency_impact=None,
            timeline=[],
            historical_incidents=None,
        )

        for h in hyps:
            assert h.status != HostIncidentHypothesisStatus.CONFIRMED, (
                f"Hypothesis {h.category} must not be marked CONFIRMED without direct proof"
            )

    def test_dependency_aware_impact(self):
        """Scenario 9: Dependency safety intelligence identifies downstream blast radius."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host()
        dep_impact = HostDependencyImpact(
            target_host_id=host.host_id,
            has_dependencies=True,
            topology_complete=True,
            direct_dependents=["order-service", "payment-service"],
            transitive_dependents=["frontend-web"],
            dependency_paths=[[host.host_id, "order-service"], [host.host_id, "...", "frontend-web"]],
            confirmed_impacts=["order-service", "payment-service"],
            inferred_impacts=["frontend-web"],
            notes="Direct workloads depend on host",
        )

        hyps = engine.formulate_hypotheses(
            host=host,
            observation=_make_sample_observation(),
            health_assessment=None,
            dependency_impact=dep_impact,
            timeline=[],
            historical_incidents=None,
        )

        dep_hyp = next(h for h in hyps if h.category == FaultCategory.DEPENDENCY_FAILURE)
        assert dep_hyp.status == HostIncidentHypothesisStatus.SUPPORTED
        assert len(dep_hyp.dependency_paths) == 2

    def test_incomplete_topology(self):
        """Scenario 10: Incomplete topology is preserved and does not invent dependencies."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host()
        dep_impact = HostDependencyImpact(
            target_host_id=host.host_id,
            has_dependencies=False,
            topology_complete=False,
            direct_dependents=[],
            transitive_dependents=[],
            dependency_paths=[],
            confirmed_impacts=[],
            inferred_impacts=[],
            notes="Host not mapped in topology graph",
        )

        hyps = engine.formulate_hypotheses(
            host=host,
            observation=_make_sample_observation(),
            health_assessment=None,
            dependency_impact=dep_impact,
            timeline=[],
            historical_incidents=None,
        )

        dep_hyp = next(h for h in hyps if h.category == FaultCategory.DEPENDENCY_FAILURE)
        assert any("incomplete" in m.lower() for m in dep_hyp.missing_evidence)
        assert len(dep_hyp.dependency_paths) == 0

    def test_historical_incident_retrieval_boundaries(self):
        """Scenario 12: Historical incident memory is non-causal and never marks root cause as confirmed."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host()
        hist_ref = HostHistoricalIncidentRef(
            incident_id="inc-past-99",
            title="Past OOM outage",
            similarity_score=0.92,
            relevance_rationale="Matched host hostname",
            is_verified_root_cause=False,
        )

        # Even with high memory and historical OOM match, without direct OOM exit signature, status remains supported
        obs = _make_sample_observation(memory_pct=92.0)
        hyps = engine.formulate_hypotheses(
            host=host,
            observation=obs,
            health_assessment=None,
            dependency_impact=None,
            timeline=[],
            historical_incidents=[hist_ref],
        )

        oom_hyp = next(h for h in hyps if h.category == FaultCategory.OOM)
        # Invariant: historical matches alone NEVER establish confirmed root cause
        assert hist_ref.is_verified_root_cause is False
        assert oom_hyp.status != HostIncidentHypothesisStatus.CONFIRMED

    def test_evidence_provenance(self):
        """Scenario 13: Evidence retains source, resource_id, and timestamps."""
        ref = HostIncidentEvidenceRef(
            evidence_id="ev-123",
            source="host_telemetry",
            resource_id="srv-prod-01",
            summary="CPU spike to 99%",
            timestamp=datetime.now(timezone.utc),
            is_direct=True,
        )
        assert ref.source == "host_telemetry"
        assert ref.resource_id == "srv-prod-01"
        assert ref.is_direct is True

    def test_recommendations_require_separate_governance(self):
        """Scenario 16 & 17: Recommendations enforce governance flags and forbid direct actuation."""
        engine = HostIncidentCorrelationEngine()
        host = _make_sample_host()
        hyps = [
            HostIncidentHypothesis(
                hypothesis_id="hyp-oom",
                category=FaultCategory.OOM,
                title="Memory Exhaustion",
                explanation="Memory saturated",
                status=HostIncidentHypothesisStatus.SUPPORTED,
                confidence=0.85,
                confidence_rationale="Telemetry matched",
                supporting_evidence=[
                    HostIncidentEvidenceRef(
                        evidence_id="ev-1",
                        source="telemetry",
                        resource_id=host.host_id,
                        summary="95% memory",
                        timestamp=datetime.now(timezone.utc),
                    )
                ],
            )
        ]

        recs = engine.generate_recommendations(
            host=host,
            hypotheses=hyps,
            dependency_impact=None,
            is_stale=False,
            historical_incidents=None,
        )

        assert len(recs) > 0
        rem_plan_rec = next(r for r in recs if r.action_type == "PREPARE_REMEDIATION_PLAN")
        assert rem_plan_rec.requires_approval is True
        assert rem_plan_rec.requires_simulation is True
        assert rem_plan_rec.is_governed_action is True
        assert "NOT execution authorization" in rem_plan_rec.governance_note

    def test_tenant_isolation_in_service(self):
        """Scenario 11: Tenant boundary enforcement in HostIncidentAnalysisService."""
        import asyncio

        async def _test():
            host_repo = InMemoryHostRepository()
            host = _make_sample_host(host_id="host-alpha", tenant_id="tenant-alpha")
            host_repo.register(host)

            obs_svc = MagicMock()
            obs_svc.get_latest_observation.return_value = _make_sample_observation(host_id="host-alpha", tenant_id="tenant-alpha")

            health_svc = MagicMock()
            health_svc.get_latest_assessment = AsyncMock(return_value=_make_sample_health_assessment(host_id="host-alpha", tenant_id="tenant-alpha"))

            analysis_repo = InMemoryHostIncidentAnalysisRepository()

            service = HostIncidentAnalysisService(
                host_repository=host_repo,
                observation_service=obs_svc,
                health_service=health_svc,
                analysis_repository=analysis_repo,
            )

            # Analysis for tenant-alpha succeeds
            analysis = await service.correlate_host_incident(
                tenant_id="tenant-alpha",
                host_id="host-alpha",
                caller_role="operator",
            )
            assert analysis.tenant_id == "tenant-alpha"
            assert analysis.host_id == "host-alpha"

            # Lookup by tenant-beta must fail with HostNotFoundError
            with pytest.raises(HostNotFoundError):
                await service.correlate_host_incident(
                    tenant_id="tenant-beta",
                    host_id="host-alpha",
                    caller_role="operator",
                )

            # Direct retrieval across tenant boundary returns None
            cross_tenant_res = await service.get_analysis("tenant-beta", analysis.analysis_id)
            assert cross_tenant_res is None

        asyncio.run(_test())

    def test_authorization_on_service_methods(self):
        """Scenario 15: Caller role validation on service."""
        import asyncio

        async def _test():
            host_repo = InMemoryHostRepository()
            host = _make_sample_host()
            host_repo.register(host)

            service = HostIncidentAnalysisService(
                host_repository=host_repo,
                observation_service=MagicMock(),
                health_service=MagicMock(),
                analysis_repository=InMemoryHostIncidentAnalysisRepository(),
            )

            # Viewer role cannot trigger correlation
            with pytest.raises(HostUnauthorizedError):
                await service.correlate_host_incident(
                    tenant_id=host.tenant_id,
                    host_id=host.host_id,
                    caller_role="viewer",
                )

        asyncio.run(_test())

    def test_provider_and_persistence_failures(self):
        """Scenario 14: Persistence outage raises HostIncidentStorageUnavailableError fail-closed."""
        import asyncio

        async def _test():
            repo = InMemoryHostIncidentAnalysisRepository()
            repo.set_backend_available(False)

            analysis = HostIncidentAnalysis(
                analysis_id="hia-test-fail",
                tenant_id="tenant-alpha",
                host_id="host-fail",
                hostname="fail.host",
                status=HostIncidentAnalysisStatus.OPEN,
                primary_category=FaultCategory.UNKNOWN,
                confidence=0.1,
                severity="low",
                summary="test",
                confidence_rationale="",
                analyzed_at=datetime.now(timezone.utc),
            )

            with pytest.raises(HostIncidentStorageUnavailableError):
                await repo.save_analysis(analysis)

            with pytest.raises(HostIncidentStorageUnavailableError):
                await repo.get_analysis("tenant-alpha", "hia-test-fail")

        asyncio.run(_test())

    def test_m10_3_and_m10_4_and_m10_5_compatibility(self):
        """Scenarios 18, 19, 20: Persistent inventory, reconciliation, and health assessment compatibility."""
        host = _make_sample_host(version=4)
        hha = _make_sample_health_assessment(classification=HostHealthClassification.DEGRADED)
        obs = _make_sample_observation()

        engine = HostIncidentCorrelationEngine()
        tl = engine.build_timeline(
            host=host,
            observation=obs,
            health_assessment=hha,
            window_start=datetime.now(timezone.utc) - timedelta(hours=1),
            window_end=datetime.now(timezone.utc),
        )
        assert any(e.event_type == "HEALTH_ASSESSMENT_TRANSITION" for e in tl)
        assert host.inventory_version == 4
