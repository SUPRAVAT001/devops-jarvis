"""
Comprehensive unit tests for M5.5 Governed Risk & Simulation Integration.

Tests cover:
1. No pre-change context -> old RiskEngine behavior
2. Healthy pre-change context -> no downgrade
3. Digest divergence -> deterministic handling (escalates to HIGH, requires approval)
4. Healthy dependency -> no artificial escalation
5. Unhealthy critical dependency -> appropriate existing escalation (HIGH)
6. Large blast radius -> existing M5.3 floor preserved (HIGH)
7. Active crashloop -> deterministic handling (MEDIUM)
8. Historical recurrence -> advisory handling (never forces CRITICAL)
9. UNKNOWN topology -> uncertainty, not fabricated safety
10. STALE telemetry -> uncertainty warning
11. Correlated evidence -> not treated as observed causality
12. Inferred historical evidence -> not treated as observed facts
13. CRITICAL remains CRITICAL (never downgraded)
14. HIGH cannot become MEDIUM or LOW
15. Stage 2 plan risk remains authoritative
16. Simulation receives predicted blast radius
17. Simulation generates expected digest verification
18. Simulation generates dependency post-checks
19. Simulation generates health post-checks
20. Simulation does not mutate Kubernetes
21. Tenant isolation preserved
22. Secret scrubbing preserved
23. No shell/kubectl/subprocess used
24. Deterministic repeatability
"""

from uuid import uuid4
import pytest

from jarvis.domain.actions import DeploymentAction
from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.intent import IntentSchema
from jarvis.domain.pre_change import (
    ArtifactProvenance,
    ChangeEvidence,
    ChangeRiskFactor,
    ChangeRiskForecast,
    EvidenceClassification,
    ForecastConcernLevel,
    HistoricalChangePattern,
    M5_5_ADVISORY_DISCLAIMER,
    PreChangeAssessment,
    PreChangeSimulationContext,
    PredictedImpact,
    ProvenanceTier,
)
from jarvis.domain.risk import PlanRiskAssessment, RiskLevel
from jarvis.execution.simulation import SimulationService
from jarvis.risk.engine import RiskEngine


def make_intent(
    environment: str = "development",
    version: str = "1.0.0",
    replicas: int = 1,
    service: str = "checkout-api",
    tenant_id: str = "tenant-risk-001",
) -> IntentSchema:
    return IntentSchema(
        request_id=f"req-{uuid4().hex[:6]}",
        tenant_id=tenant_id,
        user_id=f"user-{uuid4().hex[:6]}",
        action="deploy",
        service=service,
        environment=environment,
        version=version,
        replicas=replicas,
    )


def make_action(
    namespace: str = "development",
    replicas: int = 1,
    workload_name: str = "checkout-api",
    version: str = "1.0.0",
    tenant_id: str = "tenant-risk-001",
) -> DeploymentAction:
    return DeploymentAction(
        action_id=f"action-{uuid4().hex[:6]}",
        action_type="kubernetes.deploy_workload",
        tenant_id=tenant_id,
        task_id=f"task-{uuid4().hex[:6]}",
        schema_version="1.0",
        idempotency_key=f"idem-{uuid4().hex[:8]}",
        cluster="minikube",
        namespace=namespace,
        workload_name=workload_name,
        image_repository="checkout",
        image_tag=version,
        replicas=replicas,
        requested_by=uuid4(),
    )


def make_pre_change_assessment(
    tenant_id: str = "tenant-risk-001",
    workload_name: str = "checkout-api",
    target_environment: str = "development",
    provenance_tier: ProvenanceTier = ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
    image_digest: str | None = f"sha256:{'a' * 64}",
    upstream_digest: str | None = f"sha256:{'a' * 64}",
    is_divergent: bool = False,
    blast_radius: BlastRadiusClassification = BlastRadiusClassification.ISOLATED,
    upstream_deps: list[str] | None = None,
    downstream_deps: list[str] | None = None,
    unhealthy_deps: int = 0,
    degraded_dependents: int = 0,
    factors: list[ChangeRiskFactor] | None = None,
    patterns: list[HistoricalChangePattern] | None = None,
    evidence_items: list[ChangeEvidence] | None = None,
    is_unknown: bool = False,
    is_stale: bool = False,
    precondition_warnings: list[str] | None = None,
    required_post_verifications: list[str] | None = None,
) -> PreChangeAssessment:
    up_deps = upstream_deps or []
    down_deps = downstream_deps or []
    risk_factors = factors or []
    hist_patterns = patterns or []
    ev_items = evidence_items or []
    pre_warn = precondition_warnings or []
    post_verif = required_post_verifications or []

    prov = ArtifactProvenance(
        image_repository=workload_name,
        image_tag="1.0.0",
        image_digest=image_digest,
        provenance_tier=provenance_tier,
        upstream_environment="staging" if upstream_digest else None,
        upstream_digest=upstream_digest,
        is_divergent=is_divergent,
        confidence=1.0 if image_digest else 0.8,
        verification_notes="Provenance verified",
    )

    forecast = ChangeRiskForecast(
        overall_concern=ForecastConcernLevel.INFORMATIONAL,
        risk_factors=risk_factors,
        confidence=0.95,
        summary="Advisory pre-change forecast",
    )

    impact = PredictedImpact(
        blast_radius_classification=blast_radius,
        affected_workloads=[workload_name],
        affected_environments=[target_environment],
        affected_namespaces=[target_environment],
        upstream_dependencies=up_deps,
        downstream_dependents=down_deps,
        unhealthy_dependencies_count=unhealthy_deps,
        degraded_dependents_count=degraded_dependents,
        confidence=0.9,
        impact_summary=f"Blast radius: {blast_radius.value}",
    )

    sim_ctx = PreChangeSimulationContext(
        predicted_blast_radius=blast_radius.value,
        precondition_warnings=pre_warn,
        required_post_verifications=post_verif,
        provenance_verified=(provenance_tier == ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED),
    )

    return PreChangeAssessment(
        tenant_id=tenant_id,
        workload_name=workload_name,
        target_environment=target_environment,
        target_namespace=target_environment,
        target_cluster="minikube",
        action_type="kubernetes.deploy_workload",
        artifact_provenance=prov,
        risk_forecast=forecast,
        predicted_impact=impact,
        historical_patterns=hist_patterns,
        evidence_items=ev_items,
        simulation_context=sim_ctx,
        is_unknown=is_unknown,
        is_stale=is_stale,
        advisory_disclaimer=M5_5_ADVISORY_DISCLAIMER,
    )


# ---------------------------------------------------------------------------
# Test Suite: RiskEngine M5.5 Integration (Tests 1 - 15)
# ---------------------------------------------------------------------------


def test_1_no_pre_change_context_preserves_old_risk_engine_behavior():
    engine = RiskEngine()
    intent = make_intent(environment="development")
    action = make_action(namespace="development")

    assessment = engine.assess_plan(intent, [action])
    assert assessment.overall_risk_level == RiskLevel.LOW
    assert assessment.requires_approval is False
    assert assessment.aggregate_blast_radius == "single_workload"


def test_2_healthy_pre_change_context_does_not_downgrade_risk():
    engine = RiskEngine()
    # Large deployment in development is MEDIUM in M1
    intent = make_intent(environment="development", replicas=10)
    action = make_action(namespace="development", replicas=10)
    pca = make_pre_change_assessment(target_environment="development")

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    # Healthy pre-change context must NOT downgrade MEDIUM to LOW
    assert assessment.overall_risk_level == RiskLevel.MEDIUM
    assert any("verified against upstream" in r for r in assessment.per_step_risk[0].reasons)


def test_3_digest_divergence_escalates_to_high_and_requires_approval():
    engine = RiskEngine()
    intent = make_intent(environment="development", replicas=1)
    action = make_action(namespace="development", replicas=1)
    pca = make_pre_change_assessment(
        provenance_tier=ProvenanceTier.DIGEST_DIVERGENCE,
        image_digest=f"sha256:{'1' * 64}",
        upstream_digest=f"sha256:{'2' * 64}",
        is_divergent=True,
    )

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert assessment.overall_risk_level == RiskLevel.HIGH
    assert assessment.requires_approval is True
    assert "digest divergence" in assessment.approval_reason.lower()
    assert any("tag collision" in r for r in assessment.per_step_risk[0].reasons)


def test_4_healthy_dependency_no_artificial_escalation():
    engine = RiskEngine()
    intent = make_intent(environment="development")
    action = make_action(namespace="development")
    pca = make_pre_change_assessment(
        blast_radius=BlastRadiusClassification.ISOLATED,
        upstream_deps=["db-service"],
        unhealthy_deps=0,
    )

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert assessment.overall_risk_level == RiskLevel.LOW
    assert assessment.requires_approval is False


def test_5_unhealthy_critical_dependency_escalates_to_high():
    engine = RiskEngine()
    intent = make_intent(environment="development")
    action = make_action(namespace="development")
    pca = make_pre_change_assessment(
        upstream_deps=["payment-gateway"],
        unhealthy_deps=1,
    )

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert assessment.overall_risk_level == RiskLevel.HIGH
    assert assessment.requires_approval is True
    assert "critical dependency risk" in assessment.approval_reason.lower()


def test_6_large_blast_radius_preserves_floor_escalates_to_high():
    engine = RiskEngine()
    intent = make_intent(environment="development")
    action = make_action(namespace="development")
    pca = make_pre_change_assessment(
        blast_radius=BlastRadiusClassification.CLUSTER,
    )

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert assessment.overall_risk_level == RiskLevel.HIGH
    assert assessment.requires_approval is True
    assert assessment.aggregate_blast_radius == "cluster_wide"


def test_7_active_crashloop_deterministic_escalation_to_medium():
    engine = RiskEngine()
    intent = make_intent(environment="development", replicas=1)
    action = make_action(namespace="development", replicas=1)
    crashloop_factor = ChangeRiskFactor(
        category="health",
        severity=ForecastConcernLevel.ELEVATED_CONCERN,
        summary="Target workload currently has active crash-looping pods (2 crash-looping)",
        evidence_refs=["ev-crashloop-1"],
    )
    pca = make_pre_change_assessment(factors=[crashloop_factor])

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert assessment.overall_risk_level == RiskLevel.MEDIUM
    assert any("crash-looping pods" in r for r in assessment.per_step_risk[0].reasons)


def test_8_historical_recurrence_advisory_handling():
    engine = RiskEngine()
    intent = make_intent(environment="development", replicas=1)
    action = make_action(namespace="development", replicas=1)
    pattern = HistoricalChangePattern(
        pattern_type="similar_workload_failure",
        workload="checkout-api",
        environment="development",
        similarity_score=0.90,
        incident_id="inc-past-001",
        title="Previous OOMKilled crash on checkout-api",
        previous_outcome="rolled_back",
        recurrence_indicator=True,
    )
    pca = make_pre_change_assessment(patterns=[pattern])

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    # Advisory recurrence with past rollback escalates LOW to MEDIUM, never to HIGH/CRITICAL independently
    assert assessment.overall_risk_level == RiskLevel.MEDIUM
    assert any("Advisory historical recurrence" in r for r in assessment.per_step_risk[0].reasons)


def test_9_unknown_topology_preserves_uncertainty_not_safe():
    engine = RiskEngine()
    intent = make_intent(environment="development")
    action = make_action(namespace="development")
    pca = make_pre_change_assessment(
        blast_radius=BlastRadiusClassification.UNKNOWN,
        is_unknown=True,
    )

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert assessment.aggregate_blast_radius == "unknown_scope"
    assert any("unknown" in r.lower() for r in assessment.per_step_risk[0].reasons)


def test_10_stale_telemetry_preserves_uncertainty():
    engine = RiskEngine()
    intent = make_intent(environment="development")
    action = make_action(namespace="development")
    pca = make_pre_change_assessment(is_stale=True)

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert any("stale" in r.lower() for r in assessment.per_step_risk[0].reasons)


def test_11_correlated_evidence_not_treated_as_observed_causality():
    engine = RiskEngine()
    intent = make_intent(environment="development")
    action = make_action(namespace="development")
    # Add correlated environment drift factor
    drift_factor = ChangeRiskFactor(
        category="drift",
        severity=ForecastConcernLevel.MODERATE_CONCERN,
        summary="Cross-environment configuration drift detected between source and target environments",
        evidence_refs=["ev-drift-1"],
    )
    pca = make_pre_change_assessment(factors=[drift_factor])

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert assessment.overall_risk_level == RiskLevel.MEDIUM
    assert not any("caused" in r.lower() for r in assessment.per_step_risk[0].reasons)


def test_12_inferred_historical_evidence_cannot_force_critical():
    engine = RiskEngine()
    intent = make_intent(environment="development")
    action = make_action(namespace="development")
    pattern = HistoricalChangePattern(
        pattern_type="similar_workload_failure",
        workload="checkout-api",
        environment="development",
        similarity_score=1.0,
        incident_id="inc-catastrophic",
        title="Historical catastrophic failure",
        previous_outcome="failed",
        recurrence_indicator=True,
    )
    pca = make_pre_change_assessment(patterns=[pattern])

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    # INFERRED memory can NOT force CRITICAL
    assert assessment.overall_risk_level != RiskLevel.CRITICAL
    assert assessment.overall_risk_level == RiskLevel.MEDIUM


def test_13_production_critical_remains_critical_never_downgraded():
    engine = RiskEngine()
    intent = make_intent(environment="production")
    action = make_action(namespace="production")
    # Even if pre-change assessment is 100% verified and pristine
    pca = make_pre_change_assessment(
        target_environment="production",
        provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
        blast_radius=BlastRadiusClassification.ISOLATED,
        unhealthy_deps=0,
    )

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert assessment.overall_risk_level == RiskLevel.CRITICAL
    assert assessment.requires_approval is True
    assert assessment.aggregate_blast_radius == "production"


def test_14_high_cannot_become_medium_or_low():
    engine = RiskEngine()
    # Staging with cluster-wide blast radius is HIGH
    intent = make_intent(environment="staging")
    action = make_action(namespace="staging")
    pca = make_pre_change_assessment(
        target_environment="staging",
        blast_radius=BlastRadiusClassification.CLUSTER,
    )

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert assessment.overall_risk_level == RiskLevel.HIGH


def test_15_stage_2_plan_risk_remains_authoritative():
    engine = RiskEngine()
    intent = make_intent(environment="development")
    action = make_action(namespace="development")
    pca = make_pre_change_assessment(target_environment="development")

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert isinstance(assessment, PlanRiskAssessment)
    assert assessment.rollback_feasible is True
    assert len(assessment.rollback_plan) == 1


# ---------------------------------------------------------------------------
# Test Suite: SimulationService M5.5 Integration (Tests 16 - 20)
# ---------------------------------------------------------------------------


def test_16_simulation_receives_predicted_blast_radius():
    sim = SimulationService()
    action = make_action(namespace="development")
    pca = make_pre_change_assessment(
        blast_radius=BlastRadiusClassification.CLUSTER,
    )

    res = sim.simulate(action, pre_change_context=pca)
    assert res.passed is True
    assert res.blast_radius_classification == "CLUSTER"


def test_17_simulation_generates_expected_digest_verification():
    sim = SimulationService()
    action = make_action(namespace="development")
    digest = f"sha256:{'7' * 64}"
    pca = make_pre_change_assessment(
        image_digest=digest,
        upstream_digest=digest,
    )

    res = sim.simulate(action, pre_change_context=pca)
    assert res.passed is True
    assert any(digest in v for v in res.required_verifications)


def test_18_simulation_generates_dependency_post_checks():
    sim = SimulationService()
    action = make_action(namespace="development")
    pca = make_pre_change_assessment(
        upstream_deps=["auth-db", "redis-cache"],
        downstream_deps=["order-web"],
    )

    res = sim.simulate(action, pre_change_context=pca)
    assert res.passed is True
    assert "auth-db" in res.affected_dependencies
    assert "redis-cache" in res.affected_dependencies
    assert "order-web" in res.affected_downstream
    assert any("auth-db" in v for v in res.required_verifications)
    assert any("order-web" in v for v in res.required_verifications)


def test_19_simulation_generates_health_post_checks():
    sim = SimulationService()
    action = make_action(namespace="development")
    pca = make_pre_change_assessment(
        upstream_deps=["db-node"],
        unhealthy_deps=2,
        degraded_dependents=1,
    )

    res = sim.simulate(action, pre_change_context=pca)
    assert res.passed is True
    assert any("2 upstream dependencies currently unhealthy" in hc for hc in res.current_health_conditions)
    assert any("1 downstream dependents currently degraded" in hc for hc in res.current_health_conditions)


def test_20_simulation_does_not_mutate_kubernetes(monkeypatch):
    import kubernetes.config

    def fail_if_contacted():
        raise AssertionError("Simulation must never contact Kubernetes!")

    monkeypatch.setattr(kubernetes.config, "load_kube_config", fail_if_contacted)

    sim = SimulationService()
    action = make_action(namespace="development")
    pca = make_pre_change_assessment()

    res = sim.simulate(action, pre_change_context=pca)
    assert res.passed is True


# ---------------------------------------------------------------------------
# Test Suite: Security, Tenancy, Invariants (Tests 21 - 24)
# ---------------------------------------------------------------------------


def test_21_tenant_isolation_preserved():
    engine = RiskEngine()
    tenant_a = "tenant-alpha"
    tenant_b = "tenant-bravo"

    intent_a = make_intent(tenant_id=tenant_a)
    action_a = make_action(tenant_id=tenant_a)
    pca_a = make_pre_change_assessment(tenant_id=tenant_a)

    assessment = engine.assess_plan(intent_a, [action_a], pre_change_assessment=pca_a)
    assert assessment.rollback_plan[0].tenant_id == tenant_a
    assert assessment.rollback_plan[0].tenant_id != tenant_b


def test_22_secret_scrubbing_preserved():
    engine = RiskEngine()
    intent = make_intent()
    action = make_action()
    pca = make_pre_change_assessment()

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    dumped = assessment.model_dump_json()
    assert "BEGIN RSA PRIVATE KEY" not in dumped
    assert "password" not in dumped.lower()


def test_23_no_shell_kubectl_subprocess_used(monkeypatch):
    import subprocess

    def fail_subprocess(*args, **kwargs):
        raise AssertionError("RiskEngine and SimulationService must NEVER invoke subprocess!")

    monkeypatch.setattr(subprocess, "run", fail_subprocess)
    monkeypatch.setattr(subprocess, "Popen", fail_subprocess)

    engine = RiskEngine()
    sim = SimulationService()
    intent = make_intent()
    action = make_action()
    pca = make_pre_change_assessment()

    plan_risk = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    sim_res = sim.simulate(action, pre_change_context=pca)

    assert plan_risk is not None
    assert sim_res.passed is True


def test_24_deterministic_repeatability():
    engine = RiskEngine()
    sim = SimulationService()
    intent = make_intent()
    action = make_action()
    pca = make_pre_change_assessment(
        provenance_tier=ProvenanceTier.DIGEST_DIVERGENCE,
        is_divergent=True,
    )

    res1 = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    res2 = engine.assess_plan(intent, [action], pre_change_assessment=pca)

    assert res1.overall_risk_level == res2.overall_risk_level
    assert res1.requires_approval == res2.requires_approval
    assert res1.approval_reason == res2.approval_reason
    assert res1.aggregate_blast_radius == res2.aggregate_blast_radius
    assert [s.risk_level for s in res1.per_step_risk] == [s.risk_level for s in res2.per_step_risk]

    sim1 = sim.simulate(action, pre_change_context=pca)
    sim2 = sim.simulate(action, pre_change_context=pca)

    assert sim1.passed == sim2.passed
    assert sim1.required_verifications == sim2.required_verifications
    assert sim1.precondition_warnings == sim2.precondition_warnings


def test_25_rollback_and_recovery_invariants_preserved():
    engine = RiskEngine()
    intent = make_intent(environment="development")
    action = make_action(namespace="development")
    pca = make_pre_change_assessment(
        target_environment="development",
        provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
    )

    assessment = engine.assess_plan(intent, [action], pre_change_assessment=pca)
    assert assessment.rollback_feasible is True
    assert assessment.rollback_plan is not None
    assert len(assessment.rollback_plan) == 1
    rb = assessment.rollback_plan[0]
    assert rb.action_type == "kubernetes.rollback_workload"
    assert rb.workload_name == action.workload_name
    assert rb.namespace == action.namespace
    assert rb.cluster == action.cluster
    assert rb.tenant_id == action.tenant_id
    assert rb.source_action_id == action.action_id

