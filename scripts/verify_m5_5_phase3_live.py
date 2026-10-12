"""
Live verification script for M5.5 Phase 3 — Governed Risk & Simulation Integration.

Tests against live PostgreSQL and Minikube:
- Scenario A: Healthy change -> RiskLevel.LOW, Simulation passed, autonomous execution allowed
- Scenario B: Digest divergence -> RiskLevel.HIGH, Simulation passed with precondition warnings, requires approval
- Scenario C: Unhealthy critical dependency -> RiskLevel.HIGH, Simulation passed with health conditions, requires approval
- Scenario D: Unknown topology -> Preserved uncertainty, aggregate blast radius unknown, no artificial safety
- Confirms zero Kubernetes mutations across all scenarios
"""

from datetime import datetime, timedelta, timezone
from uuid import uuid4
import subprocess

from jarvis.domain.actions import DeploymentAction
from jarvis.domain.graph import (
    ChangeKind,
    ChangeRecord,
    ContextEdge,
    ContextNode,
    EdgeType,
    NodeType,
)
from jarvis.domain.health import WorkloadHealthScore
from jarvis.domain.intent import IntentSchema
from jarvis.domain.pre_change import ProvenanceTier
from jarvis.domain.risk import RiskLevel
from jarvis.execution.simulation import SimulationService
from jarvis.graph.pre_change import PreChangeAssessmentService
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.health.repository import HealthIntelligenceRepository
from jarvis.memory.repository import PostgresIncidentMemoryRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository
from jarvis.risk.engine import RiskEngine


def make_live_intent(
    tenant_id: str,
    workload: str,
    environment: str = "development",
    version: str = "1.2.0",
    replicas: int = 1,
) -> IntentSchema:
    return IntentSchema(
        request_id=f"req-{uuid4().hex[:6]}",
        tenant_id=tenant_id,
        user_id=f"user-{uuid4().hex[:6]}",
        action="deploy",
        service=workload,
        environment=environment,
        version=version,
        replicas=replicas,
    )


def get_k8s_pod_snapshot() -> list[str]:
    """Capture current Kubernetes pods to verify zero mutations."""
    res = subprocess.run(
        ["kubectl", "get", "pods", "-A", "-o", "custom-columns=NS:.metadata.namespace,NAME:.metadata.name", "--no-headers"],
        capture_output=True,
        text=True,
        check=True,
    )
    return sorted([p.strip() for p in res.stdout.strip().splitlines() if p.strip()])


def main():
    print("=== STARTING M5.5 PHASE 3 LIVE GOVERNED RISK & SIMULATION VERIFICATION ===")

    # 1. Baseline Pods
    initial_pods = get_k8s_pod_snapshot()
    print(f"✓ Initial Kubernetes pods captured: {len(initial_pods)} pods across all namespaces")

    tenant_id = f"tenant-live-m55-p3-{uuid4().hex[:8]}"
    workload = "live-payment-api"
    staging_digest = f"sha256:{'3' * 64}"
    now = datetime.now(timezone.utc)

    graph_repo = PostgresContextGraphRepository()
    health_repo = HealthIntelligenceRepository()
    memory_repo = PostgresIncidentMemoryRepository()
    pre_change_repo = PostgresPreChangeRepository()

    pre_change_service = PreChangeAssessmentService(
        graph_repo=graph_repo,
        health_repo=health_repo,
        memory_repo=memory_repo,
        pre_change_repo=pre_change_repo,
    )
    risk_engine = RiskEngine()
    sim_service = SimulationService()

    # Step 0: Seed upstream staging change record with known digest
    stg_change = ChangeRecord(
        tenant_id=tenant_id,
        change_kind=ChangeKind.WORKLOAD_DEPLOYED,
        source_type=NodeType.TASK,
        source_id="task-stg-verified",
        workload_name=workload,
        environment="staging",
        description="Verified staging promotion build v1.2.0",
        new_value=f"{workload}:1.2.0",
        image_digest=staging_digest,
        changed_at=now - timedelta(minutes=30),
    )
    graph_repo.record_change(stg_change)
    print("✓ Seeded upstream staging verified deployment change record")

    # Seed target workload node in dev
    wl_node = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        external_id=workload,
        name=workload,
        namespace="development",
        cluster_id="minikube",
        environment="development",
        observed_at=now,
    )
    graph_repo.upsert_node(wl_node)

    # -----------------------------------------------------------------------
    # SCENARIO A: Healthy Change
    # -----------------------------------------------------------------------
    print("\n--- SCENARIO A: Healthy Change ---")
    action_a = DeploymentAction(
        tenant_id=tenant_id,
        task_id=f"task-a-{uuid4().hex[:6]}",
        action_id=f"action-a-{uuid4().hex[:6]}",
        cluster="minikube",
        namespace="development",
        workload_name=workload,
        image_repository=workload,
        image_tag="1.2.0",
        replicas=1,
        idempotency_key=f"idem-a-{uuid4().hex[:8]}",
        requested_by=uuid4(),
    )
    intent_a = make_live_intent(tenant_id, workload)

    # Health score healthy
    health_repo.save_workload_score(
        WorkloadHealthScore(
            tenant_id=tenant_id,
            workload_name=workload,
            workload_kind="Deployment",
            namespace="development",
            cluster_id="minikube",
            score=1.0,
            desired_replicas=1,
            ready_replicas=1,
            available_replicas=1,
            crash_loop_pods=0,
            oom_killed_pods=0,
            total_restarts=0,
            contributing_factors=["Healthy"],
            observed_at=now,
        )
    )

    pca_a = pre_change_service.assess_change(
        tenant_id=tenant_id,
        action=action_a,
        image_digest=staging_digest,
        persist=True,
    )
    assert pca_a.artifact_provenance.provenance_tier == ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED

    plan_risk_a = risk_engine.assess_plan(intent_a, [action_a], pre_change_assessment=pca_a)
    sim_a = sim_service.simulate(action_a, pre_change_context=pca_a)

    print(f"  RiskLevel: {plan_risk_a.overall_risk_level.value.upper()}")
    print(f"  Requires Approval: {plan_risk_a.requires_approval}")
    print(f"  Aggregate Blast Radius: {plan_risk_a.aggregate_blast_radius}")
    print(f"  Simulation Passed: {sim_a.passed}")
    print(f"  Required Post-Verifications: {len(sim_a.required_verifications)}")
    assert plan_risk_a.overall_risk_level == RiskLevel.LOW
    assert plan_risk_a.requires_approval is False
    assert sim_a.passed is True
    assert any(staging_digest in v for v in sim_a.required_verifications)
    print("✓ Scenario A verified: Clean LOW risk, simulation passed with post-verification")

    # -----------------------------------------------------------------------
    # SCENARIO B: Digest Divergence (Tag Collision)
    # -----------------------------------------------------------------------
    print("\n--- SCENARIO B: Digest Divergence ---")
    divergent_digest = f"sha256:{'4' * 64}"
    action_b = DeploymentAction(
        tenant_id=tenant_id,
        task_id=f"task-b-{uuid4().hex[:6]}",
        action_id=f"action-b-{uuid4().hex[:6]}",
        cluster="minikube",
        namespace="development",
        workload_name=workload,
        image_repository=workload,
        image_tag="1.2.0",
        replicas=1,
        idempotency_key=f"idem-b-{uuid4().hex[:8]}",
        requested_by=uuid4(),
    )
    intent_b = make_live_intent(tenant_id, workload)

    pca_b = pre_change_service.assess_change(
        tenant_id=tenant_id,
        action=action_b,
        image_digest=divergent_digest,
        persist=True,
    )
    assert pca_b.artifact_provenance.provenance_tier == ProvenanceTier.DIGEST_DIVERGENCE
    assert pca_b.artifact_provenance.is_divergent is True

    plan_risk_b = risk_engine.assess_plan(intent_b, [action_b], pre_change_assessment=pca_b)
    sim_b = sim_service.simulate(action_b, pre_change_context=pca_b)

    print(f"  RiskLevel: {plan_risk_b.overall_risk_level.value.upper()}")
    print(f"  Requires Approval: {plan_risk_b.requires_approval}")
    print(f"  Approval Reason: {plan_risk_b.approval_reason}")
    print(f"  Precondition Warnings: {len(sim_b.precondition_warnings)}")
    assert plan_risk_b.overall_risk_level == RiskLevel.HIGH
    assert plan_risk_b.requires_approval is True
    assert "digest divergence" in plan_risk_b.approval_reason.lower()
    assert sim_b.passed is True
    assert any("[PROVENANCE]" in w for w in sim_b.precondition_warnings)
    print("✓ Scenario B verified: Escalated to HIGH, requires approval, simulation records provenance warning")

    # -----------------------------------------------------------------------
    # SCENARIO C: Unhealthy Critical Dependency
    # -----------------------------------------------------------------------
    print("\n--- SCENARIO C: Unhealthy Critical Dependency ---")
    db_node = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        external_id="payment-postgres-db",
        name="payment-postgres-db",
        namespace="development",
        cluster_id="minikube",
        environment="development",
        observed_at=now,
    )
    graph_repo.upsert_node(db_node)
    graph_repo.add_edge(
        ContextEdge(
            tenant_id=tenant_id,
            source_node_id=wl_node.node_id,
            target_node_id=db_node.node_id,
            edge_type=EdgeType.DEPENDS_ON,
            observed_at=now,
        )
    )

    # Mark dependency as unhealthy in health repo (score 0.20, 3 crashloops)
    health_repo.save_workload_score(
        WorkloadHealthScore(
            tenant_id=tenant_id,
            workload_name="payment-postgres-db",
            workload_kind="Deployment",
            namespace="development",
            cluster_id="minikube",
            score=0.20,
            desired_replicas=1,
            ready_replicas=0,
            available_replicas=0,
            crash_loop_pods=1,
            oom_killed_pods=2,
            total_restarts=15,
            contributing_factors=["Frequent CrashLoops", "OOMKilled"],
            observed_at=now,
        )
    )

    action_c = DeploymentAction(
        tenant_id=tenant_id,
        task_id=f"task-c-{uuid4().hex[:6]}",
        action_id=f"action-c-{uuid4().hex[:6]}",
        cluster="minikube",
        namespace="development",
        workload_name=workload,
        image_repository=workload,
        image_tag="1.2.0",
        replicas=1,
        idempotency_key=f"idem-c-{uuid4().hex[:8]}",
        requested_by=uuid4(),
    )
    intent_c = make_live_intent(tenant_id, workload)

    pca_c = pre_change_service.assess_change(
        tenant_id=tenant_id,
        action=action_c,
        image_digest=staging_digest,
        persist=True,
    )
    assert "payment-postgres-db" in pca_c.predicted_impact.upstream_dependencies

    plan_risk_c = risk_engine.assess_plan(intent_c, [action_c], pre_change_assessment=pca_c)
    sim_c = sim_service.simulate(action_c, pre_change_context=pca_c)

    print(f"  RiskLevel: {plan_risk_c.overall_risk_level.value.upper()}")
    print(f"  Requires Approval: {plan_risk_c.requires_approval}")
    print(f"  Approval Reason: {plan_risk_c.approval_reason}")
    print(f"  Current Health Conditions: {sim_c.current_health_conditions}")
    assert plan_risk_c.overall_risk_level == RiskLevel.HIGH
    assert plan_risk_c.requires_approval is True
    assert "critical dependency risk" in plan_risk_c.approval_reason.lower()
    print("✓ Scenario C verified: Unhealthy upstream dependency escalates to HIGH risk requiring approval")

    # -----------------------------------------------------------------------
    # SCENARIO D: Unknown Topology
    # -----------------------------------------------------------------------
    print("\n--- SCENARIO D: Unknown Topology ---")
    unknown_workload = "unindexed-analytics-worker"
    action_d = DeploymentAction(
        tenant_id=tenant_id,
        task_id=f"task-d-{uuid4().hex[:6]}",
        action_id=f"action-d-{uuid4().hex[:6]}",
        cluster="minikube",
        namespace="development",
        workload_name=unknown_workload,
        image_repository=unknown_workload,
        image_tag="0.1.0",
        replicas=1,
        idempotency_key=f"idem-d-{uuid4().hex[:8]}",
        requested_by=uuid4(),
    )
    intent_d = make_live_intent(tenant_id, unknown_workload, version="0.1.0")

    pca_d = pre_change_service.assess_change(
        tenant_id=tenant_id,
        action=action_d,
        persist=True,
    )
    assert pca_d.is_unknown is True

    plan_risk_d = risk_engine.assess_plan(intent_d, [action_d], pre_change_assessment=pca_d)
    sim_d = sim_service.simulate(action_d, pre_change_context=pca_d)

    print(f"  RiskLevel: {plan_risk_d.overall_risk_level.value.upper()}")
    print(f"  Aggregate Blast Radius: {plan_risk_d.aggregate_blast_radius}")
    print(f"  Reasons: {plan_risk_d.per_step_risk[0].reasons}")
    print(f"  Precondition Warnings: {sim_d.precondition_warnings}")
    assert any("unknown" in r.lower() for r in plan_risk_d.per_step_risk[0].reasons)
    assert any("[TOPOLOGY]" in w for w in sim_d.precondition_warnings)
    print("✓ Scenario D verified: Preserves uncertainty, no fabricated safety")

    # -----------------------------------------------------------------------
    # Zero Mutation Invariant Verification
    # -----------------------------------------------------------------------
    print("\n--- KUBERNETES ZERO MUTATION CHECK ---")
    final_pods = get_k8s_pod_snapshot()
    assert initial_pods == final_pods, f"Kubernetes mutation detected! Initial {len(initial_pods)} != Final {len(final_pods)}"
    print(f"✓ Zero Kubernetes mutations verified: initial pods ({len(initial_pods)}) == final pods ({len(final_pods)})")

    # Cleanup persisted test assessments
    for p in [pca_a, pca_b, pca_c, pca_d]:
        pre_change_repo.delete_assessment(tenant_id, p.assessment_id)
    print("✓ Cleaned up test assessment database rows")

    print("\n=== ALL M5.5 PHASE 3 LIVE VERIFICATION SCENARIOS PASSED ===")


if __name__ == "__main__":
    main()
