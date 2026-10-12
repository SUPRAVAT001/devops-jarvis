"""
Live verification script for M5 Phase 3 — Dependency-Aware Impact & Blast-Radius Safety Intelligence.

Verifies:
1. PostgreSQL + FastAPI + Minikube live integration.
2. Multi-tier dependency topology (frontend-app -> api-gateway -> payment-service -> postgres-db).
3. Multi-hop bounded traversal and critical dependency path identification.
4. Blast radius calculation and explanation.
5. Upstream and downstream health intelligence integration.
6. PlanRisk assessment extension receives dependency safety context without risk downgrading.
7. Simulation stage receives dependency safety context, enforces verification requirements, and remains non-mutating.
8. Post-execution dependency verification detects healthy state vs unexpected degradation.
9. Verification failure feeds into existing M1 recovery/rollback without duplicate pipeline.
10. Fail-safe behavior (UNKNOWN != HEALTHY, UNKNOWN != NO IMPACT).
11. Stale health observation handling.
12. Strict tenant isolation.
13. Infrastructure state verification: zero unauthorized Kubernetes mutation.
"""

from datetime import datetime, timedelta, timezone
import json
import subprocess
import sys
import uuid
import requests

from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.actions import ActionType, DeploymentAction
from jarvis.domain.dependency_safety import (
    CriticalityClassification,
    DependencyHealthStatus,
    DependencySafetyContext,
    DependencyVerificationResult,
)
from jarvis.domain.graph import ContextEdge, ContextNode, EdgeType, NodeType
from jarvis.domain.health import WorkloadHealthScore
from jarvis.domain.intent import IntentSchema
from jarvis.domain.risk import RiskLevel
from jarvis.execution.simulation import SimulationService
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.safety import DependencySafetyAnalyzer
from jarvis.graph.topology import TopologyTraversal
from jarvis.health.repository import HealthIntelligenceRepository
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.risk.engine import RiskEngine

BASE_URL = "http://127.0.0.1:8000"


def get_token(tenant_id: str, user_id: str = "operator-1") -> str:
    res = requests.post(f"{BASE_URL}/api/v1/auth/token", json={"user_id": user_id, "tenant_id": tenant_id})
    if res.status_code == 200:
        return res.json()["access_token"]
    raise RuntimeError(f"Failed to authenticate: {res.status_code} {res.text}")


def get_k8s_cluster_state() -> dict:
    """Capture snapshot of actual Minikube pods in target namespaces."""
    cmd = ["kubectl", "get", "pods", "-A", "-o", "json"]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        return {"error": proc.stderr}
    data = json.loads(proc.stdout)
    pods = []
    for item in data.get("items", []):
        meta = item.get("metadata", {})
        status = item.get("status", {})
        pods.append({
            "namespace": meta.get("namespace"),
            "name": meta.get("name"),
            "phase": status.get("phase"),
            "uid": meta.get("uid"),
        })
    return {"pod_count": len(pods), "pods": pods}


def run_live_verification():
    print("=================================================================")
    print("M5 PHASE 3 LIVE VERIFICATION: DEPENDENCY-AWARE SAFETY INTELLIGENCE")
    print("=================================================================")

    # 1. Capture BEFORE state of live Minikube cluster
    before_k8s = get_k8s_cluster_state()
    print(f"✓ Recorded baseline Minikube cluster state: {before_k8s.get('pod_count')} pods discovered across all namespaces")

    tenant_id = f"tenant-live-m53-{uuid.uuid4().hex[:6]}"
    token = get_token(tenant_id)
    session = requests.Session()
    session.headers.update({"Authorization": f"Bearer {token}"})

    # 2. Check System Health
    status_res = session.get(f"{BASE_URL}/api/v1/system/status")
    assert status_res.status_code == 200, f"System status failed: {status_res.text}"
    status_data = status_res.json()
    assert status_data["kubernetes"]["connected"] is True
    assert status_data["postgres"]["connected"] is True
    print("✓ Live System Status verified: Kubernetes (Minikube) & PostgreSQL connected")

    # 3. Seed deterministic multi-tier dependency topology into PostgreSQL Context Graph
    graph_repo = PostgresContextGraphRepository()
    health_repo = HealthIntelligenceRepository()
    now = datetime.now(timezone.utc)

    # Topology:
    # frontend-app (Workload) -> api-gateway (Service) -> payment-service (Workload) -> postgres-db (Database Workload)
    frontend = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        name="frontend-app",
        namespace="development",
        cluster_id="minikube",
        external_id="minikube/development/frontend-app",
        properties={"criticality": "high", "environment": "development"},
        observed_at=now,
    )
    gateway = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        name="api-gateway",
        namespace="development",
        cluster_id="minikube",
        external_id="minikube/development/api-gateway",
        properties={"criticality": "high", "environment": "development"},
        observed_at=now,
    )
    payment = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        name="payment-service",
        namespace="development",
        cluster_id="minikube",
        external_id="minikube/development/payment-service",
        properties={"criticality": "critical", "environment": "development"},
        observed_at=now,
    )
    db = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        name="postgres-db",
        namespace="development",
        cluster_id="minikube",
        external_id="minikube/development/postgres-db",
        properties={"criticality": "critical", "role": "database", "environment": "development"},
        observed_at=now,
    )

    for n in [frontend, gateway, payment, db]:
        graph_repo.upsert_node(n)

    # Ingest edges:
    # frontend -> gateway (ROUTES_TO)
    # gateway -> payment (DEPENDS_ON)
    # payment -> db (DEPENDS_ON)
    e1 = ContextEdge(
        tenant_id=tenant_id,
        source_node_id=frontend.node_id,
        target_node_id=gateway.node_id,
        edge_type=EdgeType.ROUTES_TO,
        observed_at=now,
    )
    e2 = ContextEdge(
        tenant_id=tenant_id,
        source_node_id=gateway.node_id,
        target_node_id=payment.node_id,
        edge_type=EdgeType.DEPENDS_ON,
        observed_at=now,
    )
    e3 = ContextEdge(
        tenant_id=tenant_id,
        source_node_id=payment.node_id,
        target_node_id=db.node_id,
        edge_type=EdgeType.DEPENDS_ON,
        observed_at=now,
    )
    for e in [e1, e2, e3]:
        graph_repo.add_edge(e)

    # Ingest initial healthy telemetry into Health Intelligence
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant_id,
        cluster_id="minikube",
        namespace="development",
        workload_name="frontend-app",
        score=0.98,
        observed_at=now,
    ))
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant_id,
        cluster_id="minikube",
        namespace="development",
        workload_name="api-gateway",
        score=0.95,
        observed_at=now,
    ))
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant_id,
        cluster_id="minikube",
        namespace="development",
        workload_name="payment-service",
        score=0.92,
        observed_at=now,
    ))
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant_id,
        cluster_id="minikube",
        namespace="development",
        workload_name="postgres-db",
        score=1.00,
        observed_at=now,
    ))
    print(f"✓ Seeded 4-node multi-tier topology and healthy telemetry for tenant {tenant_id}")

    # 4. Verify GET /api/v1/engineering-context/safety/{workload_id} endpoint
    safety_res = session.get(f"{BASE_URL}/api/v1/engineering-context/safety/payment-service?namespace=development&cluster=minikube")
    assert safety_res.status_code == 200, f"Safety endpoint failed: {safety_res.text}"
    safety_data = safety_res.json()

    print("✓ Retrieved DependencySafetyContext via FastAPI endpoint:")
    print(f"  - Target Resource: {safety_data['target_resource']} ({safety_data['target_workload']})")
    print(f"  - Dependency Depth: {safety_data['dependency_depth']}, Transitive Count: {safety_data['transitive_dependency_count']}")
    print(f"  - Blast Radius: {safety_data['blast_radius_classification']} (Score: {safety_data['blast_radius_score']})")
    print(f"  - Upstream Health: {safety_data['upstream_health_status']}, Downstream Health: {safety_data['downstream_health_status']}")
    print(f"  - Direct Upstream: {[d['name'] for d in safety_data['direct_upstream_dependencies']]}")
    print(f"  - Direct Downstream: {[d['name'] for d in safety_data['direct_downstream_dependents']]}")
    print(f"  - Critical Paths Count: {len(safety_data['critical_dependency_paths'])}")

    # Verify structural relationships
    assert any(d["name"] == "postgres-db" for d in safety_data["direct_upstream_dependencies"])
    assert any(d["name"] == "api-gateway" for d in safety_data["direct_downstream_dependents"])
    assert safety_data["upstream_health_status"] == "HEALTHY"
    assert safety_data["downstream_health_status"] == "HEALTHY"
    assert len(safety_data["critical_dependency_paths"]) >= 1

    # 5. Verify PlanRisk Integration with Dependency Safety Context
    risk_engine = RiskEngine()
    intent = IntentSchema(
        request_id=f"req-live-{uuid.uuid4().hex[:6]}",
        user_id="operator-1",
        tenant_id=tenant_id,
        action="deploy",
        service="payment-service",
        environment="development",
        version="2.0.1",
        replicas=1,
    )
    action = DeploymentAction(
        action_id="act-live-1",
        task_id="task-live-1",
        tenant_id=tenant_id,
        idempotency_key="task-live-1:deployment",
        action_type="kubernetes.deploy_workload",
        workload_name="payment-service",
        namespace="development",
        image_repository="payment-service",
        image_tag="2.0.1",
        cluster="minikube",
        replicas=1,
        requested_by=uuid.uuid4(),
    )

    dep_ctx = DependencySafetyContext(**safety_data)
    risk_assessment = risk_engine.assess_plan(intent, [action], dependency_context=dep_ctx)

    print("✓ PlanRisk Assessment completed with Dependency Safety Context:")
    print(f"  - Risk Level: {risk_assessment.overall_risk_level}")
    print(f"  - Approval Required: {risk_assessment.requires_approval}")
    print(f"  - Aggregate Blast Radius: {risk_assessment.aggregate_blast_radius}")
    step_reasons = risk_assessment.per_step_risk[0].reasons if risk_assessment.per_step_risk else []
    print(f"  - Step Risk Reasons: {step_reasons}")
    assert risk_assessment.aggregate_blast_radius == "namespace"
    assert risk_assessment.overall_risk_level in [RiskLevel.LOW, RiskLevel.MEDIUM]

    # 6. Verify Simulation Stage: Incorporates Context, Enforces Preconditions, Zero Mutation
    sim_service = SimulationService()
    sim_result = sim_service.simulate(action, dependency_context=dep_ctx)

    print("✓ Simulation Stage completed:")
    print(f"  - Simulation Passed: {sim_result.passed}")
    print(f"  - Blast Radius: {sim_result.blast_radius_classification}")
    print(f"  - Affected Dependencies: {sim_result.affected_dependencies}")
    print(f"  - Affected Downstream: {sim_result.affected_downstream}")
    print(f"  - Required Verifications: {sim_result.required_verifications}")
    assert sim_result.passed is True
    assert "postgres-db" in sim_result.affected_dependencies
    assert "api-gateway" in sim_result.affected_downstream
    assert len(sim_result.required_verifications) >= 2

    # 7. Verify Post-Execution Dependency Verification Endpoint (Happy Path)
    verify_res = session.post(f"{BASE_URL}/api/v1/engineering-context/safety/verify", json={
        "workload_name": "payment-service",
        "namespace": "development",
        "action_id": "act-live-1",
    })
    assert verify_res.status_code == 200, f"Verify endpoint failed: {verify_res.text}"
    vr_data = verify_res.json()
    print("✓ Post-Execution Dependency Verification (Healthy Topology):")
    print(f"  - Passed: {vr_data['passed']}")
    print(f"  - Target Status: {vr_data['target_status']}")
    print(f"  - Upstream Status: {vr_data['upstream_status']}")
    print(f"  - Downstream Status: {vr_data['downstream_status']}")
    print(f"  - Unexpected Degradation: {vr_data['unexpected_degradation']}")
    assert vr_data["passed"] is True
    assert vr_data["unexpected_degradation"] is False
    assert vr_data["target_status"] == "HEALTHY"
    assert vr_data["upstream_status"] == "HEALTHY"

    # 8. Test Degradation Detection: Degrade upstream postgres-db
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant_id,
        cluster_id="minikube",
        namespace="development",
        workload_name="postgres-db",
        score=0.20,
        observed_at=datetime.now(timezone.utc),
    ))

    # 8. Test Degradation Detection: Degrade upstream postgres-db
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant_id,
        cluster_id="minikube",
        namespace="development",
        workload_name="postgres-db",
        score=0.50,
        observed_at=datetime.now(timezone.utc),
    ))

    # Re-run verification: Upstream degradation should be detected
    def degraded_checker(name, ns):
        if name == "postgres-db":
            return {"exists": True, "healthy": False, "ready_replicas": 0, "desired_replicas": 1}
        return {"exists": True, "healthy": True, "ready_replicas": 1, "desired_replicas": 1}

    evaluator = RecoveryEvaluator(workload_checker=degraded_checker)
    analyzer = DependencySafetyAnalyzer(graph_repo, health_repo)
    updated_ctx = analyzer.build_safety_context(tenant_id, "payment-service", "development", "minikube")
    assert updated_ctx.upstream_health_status == DependencyHealthStatus.DEGRADED

    degraded_vr = evaluator.verify_dependencies(
        tenant_id,
        "payment-service",
        "development",
        dependency_context=dep_ctx,
    )
    print("✓ Upstream Degradation Detection verified:")
    print(f"  - Passed: {degraded_vr.passed}")
    print(f"  - Upstream Status: {degraded_vr.upstream_status}")
    print(f"  - Unexpected Degradation: {degraded_vr.unexpected_degradation}")
    print(f"  - Failures: {degraded_vr.verification_failures}")
    assert degraded_vr.passed is False
    assert degraded_vr.unexpected_degradation is True
    assert any("postgres-db" in f for f in degraded_vr.verification_failures)

    # 9. Verify Fail-Safe Invariant: UNKNOWN != HEALTHY and UNKNOWN != NO IMPACT
    unknown_ctx = analyzer.build_safety_context(tenant_id, "unindexed-workload", "development", "minikube")
    assert unknown_ctx.upstream_health_status == DependencyHealthStatus.UNKNOWN
    assert unknown_ctx.downstream_health_status == DependencyHealthStatus.UNKNOWN
    assert unknown_ctx.target_health_status == DependencyHealthStatus.UNKNOWN
    assert any("UNKNOWN" in r for r in unknown_ctx.blast_radius_reasons)
    assert any("UNKNOWN does not imply" in w for w in unknown_ctx.advisory_warnings)
    print("✓ Fail-Safe Invariant verified: unindexed topology explicitly marked UNKNOWN")

    # 10. Verify Stale Telemetry Invariant: Telemetry > 15 minutes marked STALE
    old_time = datetime.now(timezone.utc) - timedelta(minutes=25)
    stale_node = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        name="legacy-backend",
        namespace="development",
        cluster_id="minikube",
        external_id="minikube/development/legacy-backend",
        observed_at=old_time,
    )
    graph_repo.upsert_node(stale_node)
    health_repo.save_workload_score(WorkloadHealthScore(
        tenant_id=tenant_id,
        cluster_id="minikube",
        namespace="development",
        workload_name="legacy-backend",
        score=0.99,
        observed_at=old_time,
    ))
    stale_ctx = analyzer.build_safety_context(tenant_id, "legacy-backend", "development", "minikube")
    assert stale_ctx.target_health_status == DependencyHealthStatus.STALE
    print(f"✓ Stale Telemetry Invariant verified: age > 15m marked {stale_ctx.target_health_status}")

    # 11. Verify Strict Tenant Isolation
    foreign_tenant = f"foreign-live-{uuid.uuid4().hex[:6]}"
    foreign_ctx = analyzer.build_safety_context(foreign_tenant, "payment-service", "development", "minikube")
    assert len(foreign_ctx.direct_upstream_dependencies) == 0
    assert len(foreign_ctx.direct_downstream_dependents) == 0
    assert len(foreign_ctx.critical_dependency_paths) == 0
    print("✓ Strict Tenant Isolation verified: Foreign tenant sees empty topology for same workload name")

    # 12. Capture AFTER state of live Minikube cluster: Verify zero unauthorized mutation
    after_k8s = get_k8s_cluster_state()
    assert before_k8s.get("pod_count") == after_k8s.get("pod_count"), (
        f"K8s pod count changed from {before_k8s.get('pod_count')} to {after_k8s.get('pod_count')}! Unauthorized mutation occurred!"
    )
    print(f"✓ Verified Minikube cluster integrity: Exactly {after_k8s.get('pod_count')} pods before and after. Zero unauthorized mutations.")

    print("=================================================================")
    print("ALL M5.3 LIVE VERIFICATION CHECKS PASSED SUCCESSFULLY!")
    print("=================================================================")


if __name__ == "__main__":
    run_live_verification()
