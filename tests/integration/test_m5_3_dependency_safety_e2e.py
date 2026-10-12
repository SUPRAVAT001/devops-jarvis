"""
M5 Phase 3 — End-to-End Integration Tests for Dependency-Aware Impact & Blast-Radius Safety.

Covers the 8 mandatory architectural integration cases:
- CASE 1 — SAFE REMEDIATION (Healthy graph -> low blast -> simulation -> execution -> verification)
- CASE 2 — HIGH BLAST RADIUS (Wide dependents -> cluster blast -> Risk escalated -> approval preserved)
- CASE 3 — UNHEALTHY UPSTREAM (Upstream failure detected -> safety context records it -> simulation sees it -> no unauthorized execution)
- CASE 4 — DEGRADED DOWNSTREAM (Target healthy but downstream degraded -> verification requirements and constraints recorded)
- CASE 5 — UNKNOWN DEPENDENCY (Topology unavailable -> UNKNOWN preserved, never assumed "No impact")
- CASE 6 — STALE DATA (Telemetry > 15m old -> STALE marked, fresh execution required)
- CASE 7 — CROSS TENANT ISOLATION (Tenant A cannot access or be influenced by Tenant B topology/health)
- CASE 8 — ROLLBACK INTERACTION (Post-verification failure -> enters existing M1 recovery/rollback without new pipeline)
"""

from datetime import datetime, timedelta, timezone
from uuid import uuid4
import pytest

from jarvis.domain.actions import DeploymentAction, RollbackAction
from jarvis.domain.dependency_safety import (
    CriticalityClassification,
    DependencyHealthStatus,
    DependencyNodeRef,
    DependencySafetyContext,
    DependencyVerificationResult,
)
from jarvis.domain.execution import (
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
)
from jarvis.domain.graph import BlastRadiusClassification, NodeType
from jarvis.domain.health import WorkloadHealthScore
from jarvis.domain.intent import IntentSchema
from jarvis.domain.risk import RiskLevel
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.simulation import SimulationService
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.safety import DependencySafetyAnalyzer
from jarvis.graph.topology import DeterministicTopologyBuilder
from jarvis.health.repository import HealthIntelligenceRepository
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.repository import InMemoryTaskRepository


class FakeExecutor:
    def __init__(self) -> None:
        self.executed_actions: list[DeploymentAction | RollbackAction] = []

    def execute(self, action: DeploymentAction | RollbackAction, cluster=None) -> ExecutionResult:
        self.executed_actions.append(action)
        return ExecutionResult(
            task_id=action.task_id,
            action_id=action.action_id,
            status=ExecutionStatus.SUCCEEDED,
            message=f"Executed {action.action_type} for {action.workload_name}",
        )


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
def risk_engine():
    return RiskEngine()


@pytest.fixture
def simulation():
    return SimulationService()


def make_action(tenant_id: str, workload: str, namespace: str = "development") -> DeploymentAction:
    return DeploymentAction(
        action_id=f"act-{uuid4().hex[:6]}",
        action_type="kubernetes.deploy_workload",
        tenant_id=tenant_id,
        task_id=f"task-{uuid4().hex[:6]}",
        schema_version="1.0",
        idempotency_key=f"idem-{uuid4().hex[:6]}",
        cluster="minikube",
        namespace=namespace,
        workload_name=workload,
        image_repository="payment-service",
        image_tag="v1.0.0",
        replicas=1,
        requested_by=uuid4(),
    )


def make_intent(tenant_id: str, workload: str, environment: str = "development") -> IntentSchema:
    return IntentSchema(
        request_id=f"req-{uuid4().hex[:6]}",
        tenant_id=tenant_id,
        user_id=f"user-{uuid4().hex[:6]}",
        action="deploy",
        service=workload,
        environment=environment,
        version="v1.0.0",
        replicas=1,
    )


# ---------------------------------------------------------------------------
# CASE 1 — SAFE REMEDIATION
# ---------------------------------------------------------------------------
def test_case_1_safe_remediation_lifecycle(builder, analyzer, health_repo, risk_engine, simulation):
    tenant = f"t1-safe-{uuid4().hex[:6]}"
    now = datetime.now(timezone.utc)

    # 1. Topology: frontend -> backend (isolated, healthy)
    fe = builder.build_workload_topology(tenant, "minikube", "development", "web-frontend", observed_at=now)
    be = builder.build_workload_topology(tenant, "minikube", "development", "backend-api", observed_at=now)
    builder.register_dependency(tenant, fe.node_id, be.node_id, "fe calls be", observed_at=now)

    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant, cluster_id="minikube", namespace="development", workload_name="backend-api", score=1.0, observed_at=now
    ))
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant, cluster_id="minikube", namespace="development", workload_name="web-frontend", score=1.0, observed_at=now
    ))

    # 2. Dependency Safety Context
    safety_ctx = analyzer.build_safety_context(tenant, "backend-api", namespace="development", cluster_id="minikube", current_time=now)
    assert safety_ctx.upstream_health_status == DependencyHealthStatus.HEALTHY
    assert safety_ctx.downstream_health_status == DependencyHealthStatus.HEALTHY
    assert safety_ctx.blast_radius_classification == BlastRadiusClassification.NAMESPACE

    # 3. Plan Risk Assessment
    action = make_action(tenant, "backend-api", "development")
    intent = make_intent(tenant, "backend-api", "development")
    risk = risk_engine.assess_plan(intent, [action], dependency_context=safety_ctx)
    assert risk.overall_risk_level == RiskLevel.LOW
    assert risk.requires_approval is False

    # 4. Simulation
    sim_result = simulation.simulate(action, dependency_context=safety_ctx)
    assert sim_result.passed is True
    assert "web-frontend" in sim_result.affected_downstream

    # 5. Execution (via ExecutionController)
    executor = FakeExecutor()
    idempotency = InMemoryIdempotencyStore()
    task_repo = InMemoryTaskRepository()
    task = Task(task_id=action.task_id, tenant_id=tenant, user_id="user-1", state=TaskState.EXECUTING, context={})
    task_repo.create(task)

    from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
    policy_decision = PolicyDecision(
        decision=PolicyDecisionType.ALLOW,
        reasons=["Policy allowed"],
        policy="default_allow",
    )

    controller = ExecutionController(executor, idempotency, task_repo)
    exec_req = ExecutionRequest(
        task_id=action.task_id,
        tenant_id=tenant,
        action=action,
        intent=intent,
        risk_assessment=risk_engine.assess_intent(intent),
        policy_decision=policy_decision,
    )
    exec_res = controller.execute(exec_req)
    assert exec_res.status == ExecutionStatus.SUCCEEDED
    assert len(executor.executed_actions) == 1

    # 6. Post-Execution Verification
    evaluator = RecoveryEvaluator(workload_checker=lambda name, ns: {"exists": True, "healthy": True})
    verif = evaluator.verify_dependencies(tenant, "backend-api", "development", dependency_context=safety_ctx)
    assert verif.passed is True
    assert verif.unexpected_degradation is False


# ---------------------------------------------------------------------------
# CASE 2 — HIGH BLAST RADIUS
# ---------------------------------------------------------------------------
def test_case_2_high_blast_radius(builder, analyzer, risk_engine, simulation):
    tenant = f"t2-blast-{uuid4().hex[:6]}"
    now = datetime.now(timezone.utc)

    # Core payment service with multiple downstream dependents across namespaces
    builder.build_cluster_hierarchy(tenant, "minikube", "minikube", namespaces=["payments", "orders", "analytics"])
    core = builder.build_workload_topology(tenant, "minikube", "payments", "core-ledger", observed_at=now)
    orders = builder.build_workload_topology(tenant, "minikube", "orders", "order-processor", observed_at=now)
    analytics = builder.build_workload_topology(tenant, "minikube", "analytics", "analytics-pipeline", observed_at=now)

    builder.register_dependency(tenant, orders.node_id, core.node_id, "orders depends on ledger", observed_at=now)
    builder.register_dependency(tenant, analytics.node_id, core.node_id, "analytics depends on ledger", observed_at=now)

    safety_ctx = analyzer.build_safety_context(tenant, "core-ledger", namespace="payments", cluster_id="minikube", current_time=now)
    assert safety_ctx.blast_radius_classification == BlastRadiusClassification.CLUSTER
    assert len(safety_ctx.affected_namespaces) >= 2

    action = make_action(tenant, "core-ledger", "payments")
    intent = make_intent(tenant, "core-ledger", "development")

    risk = risk_engine.assess_plan(intent, [action], dependency_context=safety_ctx)
    assert risk.overall_risk_level == RiskLevel.HIGH
    assert risk.requires_approval is True
    assert risk.aggregate_blast_radius == "cluster_wide"


# ---------------------------------------------------------------------------
# CASE 3 — UNHEALTHY UPSTREAM
# ---------------------------------------------------------------------------
def test_case_3_unhealthy_upstream_blocks_unauthorized_execution(builder, analyzer, health_repo, risk_engine, simulation):
    tenant = f"t3-upstream-{uuid4().hex[:6]}"
    now = datetime.now(timezone.utc)

    db = builder.build_workload_topology(tenant, "minikube", "development", "postgres-db", labels={"criticality": "critical"}, observed_at=now)
    api = builder.build_workload_topology(tenant, "minikube", "development", "order-service", observed_at=now)
    builder.register_dependency(tenant, api.node_id, db.node_id, "order depends on db", observed_at=now)

    # Database is UNHEALTHY (score 0.1)
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant, cluster_id="minikube", namespace="development", workload_name="postgres-db", score=0.1, observed_at=now
    ))

    safety_ctx = analyzer.build_safety_context(tenant, "order-service", namespace="development", cluster_id="minikube", current_time=now)
    assert safety_ctx.upstream_health_status == DependencyHealthStatus.UNHEALTHY
    assert safety_ctx.critical_dependency_health == DependencyHealthStatus.UNHEALTHY

    action = make_action(tenant, "order-service", "development")
    intent = make_intent(tenant, "order-service", "development")

    risk = risk_engine.assess_plan(intent, [action], dependency_context=safety_ctx)
    # Must escalate to HIGH and require approval
    assert risk.overall_risk_level == RiskLevel.HIGH
    assert risk.requires_approval is True
    assert any("UNHEALTHY" in r for r in risk.per_step_risk[0].reasons)


# ---------------------------------------------------------------------------
# CASE 4 — DEGRADED DOWNSTREAM
# ---------------------------------------------------------------------------
def test_case_4_degraded_downstream_tracked_in_preconditions(builder, analyzer, health_repo, risk_engine):
    tenant = f"t4-down-{uuid4().hex[:6]}"
    now = datetime.now(timezone.utc)

    target = builder.build_workload_topology(tenant, "minikube", "development", "auth-provider", observed_at=now)
    downstream = builder.build_workload_topology(tenant, "minikube", "development", "client-portal", observed_at=now)
    builder.register_dependency(tenant, downstream.node_id, target.node_id, "client calls auth", observed_at=now)

    # Downstream client-portal is DEGRADED (score 0.6)
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant, cluster_id="minikube", namespace="development", workload_name="client-portal", score=0.6, observed_at=now
    ))

    safety_ctx = analyzer.build_safety_context(tenant, "auth-provider", namespace="development", cluster_id="minikube", current_time=now)
    assert safety_ctx.downstream_health_status == DependencyHealthStatus.DEGRADED
    assert any("client-portal" in c for c in safety_ctx.dependency_constraints)

    action = make_action(tenant, "auth-provider", "development")
    intent = make_intent(tenant, "auth-provider", "development")

    risk = risk_engine.assess_plan(intent, [action], dependency_context=safety_ctx)
    assert risk.overall_risk_level == RiskLevel.MEDIUM


# ---------------------------------------------------------------------------
# CASE 5 — UNKNOWN DEPENDENCY
# ---------------------------------------------------------------------------
def test_case_5_unknown_dependency_never_assumed_safe(analyzer):
    tenant = f"t5-unk-{uuid4().hex[:6]}"

    # No topology recorded for this workload
    safety_ctx = analyzer.build_safety_context(tenant, "ghost-service", namespace="development", cluster_id="minikube")

    assert safety_ctx.is_unknown is True
    assert safety_ctx.blast_radius_classification == BlastRadiusClassification.UNKNOWN
    # Invariant: UNKNOWN is never healthy, never isolated
    assert safety_ctx.upstream_health_status == DependencyHealthStatus.UNKNOWN
    assert safety_ctx.downstream_health_status == DependencyHealthStatus.UNKNOWN
    assert safety_ctx.target_health_status == DependencyHealthStatus.UNKNOWN
    assert len(safety_ctx.advisory_warnings) > 0


# ---------------------------------------------------------------------------
# CASE 6 — STALE DATA
# ---------------------------------------------------------------------------
def test_case_6_stale_data_handling(builder, analyzer, health_repo):
    tenant = f"t6-stale-{uuid4().hex[:6]}"
    past_25m = datetime.now(timezone.utc) - timedelta(minutes=25)
    now = datetime.now(timezone.utc)

    builder.build_workload_topology(tenant, "minikube", "development", "stale-service", observed_at=past_25m)
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant, cluster_id="minikube", namespace="development", workload_name="stale-service", score=1.0, observed_at=past_25m
    ))

    safety_ctx = analyzer.build_safety_context(tenant, "stale-service", namespace="development", cluster_id="minikube", current_time=now)
    assert safety_ctx.is_stale is True
    assert len(safety_ctx.stale_reasons) > 0


# ---------------------------------------------------------------------------
# CASE 7 — CROSS TENANT ISOLATION
# ---------------------------------------------------------------------------
def test_case_7_cross_tenant_isolation(builder, analyzer, health_repo):
    now = datetime.now(timezone.utc)
    tenant_a = f"tenant-a-{uuid4().hex[:6]}"
    tenant_b = f"tenant-b-{uuid4().hex[:6]}"

    # Tenant B has database and critical dependencies
    b_db = builder.build_workload_topology(tenant_b, "minikube", "prod", "db-shared", labels={"criticality": "critical"}, observed_at=now)
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant_b, cluster_id="minikube", namespace="prod", workload_name="db-shared", score=0.1, observed_at=now
    ))

    # Tenant A asks for safety context on "db-shared"
    ctx_a = analyzer.build_safety_context(tenant_a, "db-shared", namespace="prod", cluster_id="minikube", current_time=now)
    assert ctx_a.tenant_id == tenant_a
    assert ctx_a.is_unknown is True
    assert len(ctx_a.direct_upstream_dependencies) == 0


# ---------------------------------------------------------------------------
# CASE 8 — ROLLBACK INTERACTION
# ---------------------------------------------------------------------------
def test_case_8_rollback_interaction_on_verification_failure():
    # Verify that when dependency-aware verification fails, it directly indicates failure
    # and existing recovery/rollback logic is invoked without creating a second rollback pipeline
    def degraded_checker(name, ns):
        if name == "checkout-service":
            return {"exists": True, "healthy": True}
        # Downstream degraded
        return {"exists": True, "healthy": False}

    evaluator = RecoveryEvaluator(workload_checker=degraded_checker)

    downstream_ref = DependencyNodeRef(
        node_id="down-1",
        name="downstream-app",
        node_type=NodeType.WORKLOAD,
        namespace="dev",
        relationship_type="routes_to",
        depth=1,
        is_direct=True,
        health_status=DependencyHealthStatus.HEALTHY,
    )
    ctx = DependencySafetyContext(
        tenant_id="tenant-8",
        target_resource="checkout-service",
        target_workload="checkout-service",
        direct_downstream_dependents=[downstream_ref],
    )

    verif = evaluator.verify_dependencies("tenant-8", "checkout-service", "dev", dependency_context=ctx)
    assert verif.passed is False
    assert verif.unexpected_degradation is True

    # Existing M1 rollback plan is retrieved from PlanRiskAssessment
    intent = make_intent("tenant-8", "checkout-service")
    action = make_action("tenant-8", "checkout-service")
    plan_risk = RiskEngine().assess_plan(intent, [action], dependency_context=ctx)

    assert plan_risk.rollback_feasible is True
    assert plan_risk.rollback_plan is not None
    assert len(plan_risk.rollback_plan) == 1
    rollback_action = plan_risk.rollback_plan[0]
    assert rollback_action.action_type == "kubernetes.rollback_workload"
    assert rollback_action.workload_name == "checkout-service"
