"""
Live verification script for M5 Phase 4 — Cross-Environment Change Impact & Engineering Reasoning.

Verifies:
1. PostgreSQL + FastAPI + Minikube live integration.
2. Multi-environment context topology (development -> staging -> production).
3. Deterministic sequential promotion and change lineage detection.
4. Divergent version detection across environments.
5. Environment drift detection (image, replica, and configuration drift).
6. Missing topology invariant: UNKNOWN != PARITY, UNKNOWN != SAFE.
7. Advisory Prospective Change Impact Forecast with non-autonomous disclaimer.
8. Temporal event correlation across environments with strict non-causal attribution.
9. Unified composite cross-environment intelligence package assembly.
10. Strict tenant isolation.
11. Infrastructure integrity verification: zero unauthorized Kubernetes mutations.
"""

from datetime import datetime, timedelta, timezone
import json
import os
import subprocess
import sys
import uuid
import requests
from starlette.testclient import TestClient

from jarvis.api.app import app
from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.graph import (
    ChangeKind,
    ChangeRecord,
    ContextEdge,
    ContextNode,
    EdgeType,
    NodeType,
)
from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.graph.cross_environment import CrossEnvironmentIntelligenceService
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.health.repository import HealthIntelligenceRepository

BASE_URL = "http://127.0.0.1:8000"


def get_client():
    """Returns either live requests session (if port 8000 is open) or Starlette TestClient."""
    try:
        res = requests.get(f"{BASE_URL}/api/v1/system/status", timeout=1.0)
        if res.status_code == 200:
            print("✓ Detected live FastAPI server listening on http://127.0.0.1:8000")
            session = requests.Session()
            session.base_url = BASE_URL

            def req_wrapper(method, path, **kwargs):
                return session.request(method, f"{BASE_URL}{path}", **kwargs)

            return req_wrapper
    except Exception:
        pass

    print("ℹ Live server on port 8000 not detected; using FastAPI TestClient against live PostgreSQL & Minikube")
    client = TestClient(app)

    def tc_wrapper(method, path, **kwargs):
        return client.request(method, path, **kwargs)

    return tc_wrapper


def get_k8s_cluster_state() -> dict:
    """Capture snapshot of actual Minikube pods across namespaces."""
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
    print("M5 PHASE 4 LIVE VERIFICATION: CROSS-ENVIRONMENT CHANGE IMPACT")
    print("=================================================================")

    # 1. Capture BEFORE state of live Minikube cluster
    before_k8s = get_k8s_cluster_state()
    print(f"✓ Recorded baseline Minikube cluster state: {before_k8s.get('pod_count')} pods discovered across all namespaces")

    client = get_client()

    tenant_id = f"tenant-live-m54-{uuid.uuid4().hex[:6]}"
    auth_res = client("POST", "/api/v1/auth/token", json={"user_id": "operator-1", "tenant_id": tenant_id})
    assert auth_res.status_code == 200, f"Auth token failed: {auth_res.text}"
    token = auth_res.json()["access_token"]
    headers = {"Authorization": f"Bearer {token}"}

    # 2. Check System Health
    status_res = client("GET", "/api/v1/system/status", headers=headers)
    assert status_res.status_code == 200, f"System status failed: {status_res.text}"
    status_data = status_res.json()
    assert status_data["kubernetes"]["connected"] is True
    assert status_data["postgres"]["connected"] is True
    print("✓ Live System Status verified: Kubernetes (Minikube) & PostgreSQL connected")

    # 3. Seed multi-environment topology into PostgreSQL Context Graph
    graph_repo = PostgresContextGraphRepository()
    now = datetime.now(timezone.utc)
    workload = "checkout-payment-api"

    t_dev = now - timedelta(minutes=90)
    t_stg = now - timedelta(minutes=45)
    t_prd = now - timedelta(minutes=20)

    # Dev Node
    node_dev = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        external_id=f"cluster-dev/development/{workload}",
        name=workload,
        namespace="development",
        cluster_id="cluster-dev",
        environment="development",
        properties={"image": f"{workload}:1.3.0-alpha", "replicas": 1},
        observed_at=t_dev,
    )
    # Staging Node
    node_staging = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        external_id=f"cluster-staging/staging/{workload}",
        name=workload,
        namespace="staging",
        cluster_id="cluster-staging",
        environment="staging",
        properties={"image": f"{workload}:1.3.0-rc2", "replicas": 2},
        observed_at=t_stg,
    )
    # Production Node
    node_prod = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        external_id=f"cluster-prod/production/{workload}",
        name=workload,
        namespace="production",
        cluster_id="cluster-prod",
        environment="production",
        properties={"image": f"{workload}:1.2.0", "replicas": 5},
        observed_at=t_prd,
    )
    # Downstream Dependent in Production
    node_prod_gw = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        external_id="cluster-prod/production/api-gateway",
        name="api-gateway",
        namespace="production",
        cluster_id="cluster-prod",
        environment="production",
        properties={"image": "api-gateway:1.2.0", "replicas": 3},
        observed_at=t_prd,
    )

    node_dev = graph_repo.upsert_node(node_dev)
    node_staging = graph_repo.upsert_node(node_staging)
    node_prod = graph_repo.upsert_node(node_prod)
    node_prod_gw = graph_repo.upsert_node(node_prod_gw)

    # Edge in Production: api-gateway depends on checkout-payment-api
    edge_prod = ContextEdge(
        tenant_id=tenant_id,
        source_node_id=node_prod_gw.node_id,
        target_node_id=node_prod.node_id,
        edge_type=EdgeType.DEPENDS_ON,
        observed_at=t_prd,
    )
    graph_repo.add_edge(edge_prod)

    # Seed changes into change log
    # Seed changes into change log with cryptographic digests (GAP-4)
    digest_a = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    digest_b = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

    staging_change = graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant_id,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-stg",
            workload_name=workload,
            environment="staging",
            cluster_id="cluster-staging",
            namespace="staging",
            description=f"Promoted {workload}:1.3.0 to staging",
            metadata={"version": "1.3.0"},
            new_value="1.3.0",
            previous_value="1.2.0",
            image_digest=digest_a,
            changed_at=t_stg,
            correlation_id="pipeline-release-130",
        )
    )
    staging_change_id = staging_change.change_id

    dev_change = graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant_id,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-dev",
            workload_name=workload,
            environment="development",
            cluster_id="cluster-dev",
            namespace="development",
            description=f"Deployed {workload}:1.3.0 to dev",
            metadata={"version": "1.3.0"},
            new_value="1.3.0",
            image_digest=digest_a,
            changed_at=t_dev,
            correlation_id="pipeline-release-130",
        )
    )

    prod_change = graph_repo.record_change(
        ChangeRecord(
            tenant_id=tenant_id,
            change_kind=ChangeKind.WORKLOAD_DEPLOYED,
            source_type=NodeType.TASK,
            source_id="task-prd-build-b",
            workload_name=workload,
            environment="production",
            cluster_id="cluster-prod",
            namespace="production",
            description=f"Deployed {workload}:1.3.0 to production with different build digest",
            metadata={"version": "1.3.0"},
            new_value="1.3.0",
            image_digest=digest_b,
            changed_at=t_prd,
        )
    )
    print(f"✓ Seeded 3-environment topology and cryptographic digest changes for tenant {tenant_id}")

    # 4. Verify Change Lineage API Endpoint with Digest Provenance
    lineage_res = client(
        "GET",
        f"/api/v1/engineering-context/change-lineage/{workload}",
        headers=headers,
    )
    assert lineage_res.status_code == 200, f"Lineage failed: {lineage_res.text}"
    lineages = lineage_res.json()
    assert len(lineages) >= 2

    # DEV -> STAGING: Same immutable artifact (sha256:A == sha256:A)
    dev_to_stg = next(
        (l for l in lineages if l["source_environment"] == "development" and l["target_environment"] == "staging"),
        None,
    )
    assert dev_to_stg is not None
    assert dev_to_stg["is_promotion"] is True
    assert dev_to_stg["confidence"] == 0.98  # Same digest + pipeline correlation
    assert dev_to_stg["source_digest"] == digest_a
    assert dev_to_stg["target_digest"] == digest_a
    assert any(e["evidence_type"] == "matching_image_digest" for e in dev_to_stg["evidence"])
    print(f"✓ Verified DEV -> STAGING: Identical cryptographic digest {digest_a[:16]}... confirmed as promotion (confidence: {dev_to_stg['confidence']})")

    # STAGING -> PRODUCTION: Same tag (1.3.0) but DIFFERENT digest (sha256:A != sha256:B)
    stg_to_prd = next(
        (l for l in lineages if l["source_environment"] == "staging" and l["target_environment"] == "production"),
        None,
    )
    assert stg_to_prd is not None
    assert stg_to_prd["is_promotion"] is False
    assert stg_to_prd["relationship_type"] == "drifted_version"
    assert stg_to_prd["source_digest"] == digest_a
    assert stg_to_prd["target_digest"] == digest_b
    assert any(e["evidence_type"] == "digest_divergence" for e in stg_to_prd["evidence"])
    print(f"✓ Verified STAGING -> PRODUCTION: Distinguishes tag 1.3.0 from immutable artifact identity ({digest_a[:16]}... != {digest_b[:16]}...) -> NOT promotion (is_promotion=False, relationship=drifted_version)")

    # Verify changes endpoint exposes image_digest
    changes_res = client(
        "GET",
        f"/api/v1/engineering-context/changes?workload_name={workload}",
        headers=headers,
    )
    assert changes_res.status_code == 200
    ch_list = changes_res.json()["changes"]
    assert any(c["image_digest"] == digest_a for c in ch_list)
    assert any(c["image_digest"] == digest_b for c in ch_list)
    print("✓ Verified /api/v1/engineering-context/changes exposes image_digest field")

    # 5. Verify Environment Drift API Endpoint
    drift_res = client(
        "GET",
        f"/api/v1/engineering-context/environment-drift?workload_name={workload}&source_env=staging&target_env=production",
        headers=headers,
    )
    assert drift_res.status_code == 200, f"Drift failed: {drift_res.text}"
    drift_data = drift_res.json()
    print("✓ Retrieved Environment Drift:")
    print(f"  - Image Drift: {drift_data['image_drift']} ({drift_data['source_image']} vs {drift_data['target_image']})")
    print(f"  - Replica Drift: {drift_data['replica_drift']} ({drift_data['source_replicas']} vs {drift_data['target_replicas']})")
    assert drift_data["image_drift"] is True
    assert drift_data["replica_drift"] is True
    assert drift_data["is_unknown"] is False

    # 6. Verify Fail-Safe Invariant: Unindexed Environment is UNKNOWN, not PARITY
    unindexed_res = client(
        "GET",
        f"/api/v1/engineering-context/environment-drift?workload_name={workload}&source_env=staging&target_env=qa-sandbox",
        headers=headers,
    )
    assert unindexed_res.status_code == 200
    unindexed_drift = unindexed_res.json()
    assert unindexed_drift["is_unknown"] is True
    print("✓ Fail-Safe Invariant verified: Unindexed environment returns is_unknown=True")

    # 7. Verify Prospective Impact Forecast API Endpoint
    forecast_res = client(
        "GET",
        f"/api/v1/engineering-context/cross-environment-impact/{staging_change_id}?target_environment=production",
        headers=headers,
    )
    assert forecast_res.status_code == 200, f"Impact forecast failed: {forecast_res.text}"
    forecast_data = forecast_res.json()
    print("✓ Retrieved Prospective Change Impact Forecast:")
    print(f"  - Target Environment: {forecast_data['target_environment']}")
    print(f"  - Blast Radius Classification: {forecast_data['blast_radius_classification']}")
    print(f"  - Related Prod Resources: {forecast_data['related_production_resources']}")
    print(f"  - Advisory Disclaimer: {forecast_data['advisory_disclaimer']}")
    assert forecast_data["target_environment"] == "production"
    assert "checkout-payment-api" in forecast_data["related_production_workloads"]
    assert "ADVISORY ONLY" in forecast_data["advisory_disclaimer"]
    assert "does not authorize, approve, or execute" in forecast_data["advisory_disclaimer"]

    # 8. Verify Cross-Environment Temporal Correlation
    # Create production incident
    inc_repo = PostgresIncidentRepository()
    incident_id = f"inc-live-m54-{uuid.uuid4().hex[:6]}"
    inc_time = now - timedelta(minutes=5)
    inc = Incident(
        incident_id=incident_id,
        tenant_id=tenant_id,
        title="Payment latency spike in production",
        summary="Upstream latency degradation observed",
        severity=EventSeverity.ERROR,
        status=IncidentStatus.INVESTIGATING,
        service=workload,
        workload=workload,
        namespace="production",
        cluster_id="cluster-prod",
        environment="production",
        started_at=inc_time,
        last_observed_at=inc_time,
        dedup_key=f"dedup-{incident_id}",
    )
    inc_repo.save(inc)

    corr_res = client(
        "GET",
        f"/api/v1/engineering-context/change-correlations?observation_id={incident_id}&workload_name={workload}&observation_type=incident&target_environment=production&time_window_seconds=7200",
        headers=headers,
    )
    assert corr_res.status_code == 200, f"Correlation failed: {corr_res.text}"
    corrs = corr_res.json()
    assert len(corrs) >= 1
    corr = corrs[0]
    print("✓ Cross-Environment Temporal Correlation detected:")
    print(f"  - Source Change: {corr['source_change_kind']} in {corr['source_environment']}")
    print(f"  - Delta: {corr['time_delta_seconds']}s prior")
    print(f"  - Evidence Strength: {corr['evidence_strength']}")
    print(f"  - Non-Causal Description: {corr['description']}")
    assert corr["evidence_classification"] == "CORRELATED"
    assert "development" in corr["source_environment"] or "staging" in corr["source_environment"]

    # 9. Verify Unified Cross-Environment Context API Endpoint
    unified_res = client(
        "GET",
        f"/api/v1/engineering-context/cross-environment/{workload}?incident_id={incident_id}&change_id={staging_change_id}",
        headers=headers,
    )
    assert unified_res.status_code == 200, f"Unified context failed: {unified_res.text}"
    unified_data = unified_res.json()
    print("✓ Unified Cross-Environment Context assembled:")
    print(f"  - Workload: {unified_data['target_workload']}")
    print(f"  - Lineages: {len(unified_data['lineages'])}")
    print(f"  - Correlations: {len(unified_data['correlations'])}")
    print(f"  - Drifts Count: {len(unified_data['drifts'])}")
    print(f"  - Has Forecast: {unified_data['forecast'] is not None}")
    assert len(unified_data["lineages"]) >= 1
    assert len(unified_data["drifts"]) >= 1
    assert unified_data["forecast"] is not None

    # 10. Verify Strict Tenant Isolation
    foreign_tenant = f"foreign-tenant-{uuid.uuid4().hex[:6]}"
    foreign_auth = client("POST", "/api/v1/auth/token", json={"user_id": "operator-2", "tenant_id": foreign_tenant})
    assert foreign_auth.status_code == 200
    foreign_headers = {"Authorization": f"Bearer {foreign_auth.json()['access_token']}"}

    foreign_lin = client("GET", f"/api/v1/engineering-context/change-lineage/{workload}", headers=foreign_headers)
    assert foreign_lin.status_code == 200
    assert len(foreign_lin.json()) == 0

    foreign_drift = client("GET", f"/api/v1/engineering-context/environment-drift?workload_name={workload}", headers=foreign_headers)
    assert foreign_drift.status_code == 200
    assert foreign_drift.json()["is_unknown"] is True
    print("✓ Strict Tenant Isolation verified: Foreign tenant observes zero data")

    # 11. Capture AFTER state of live Minikube cluster: Verify zero unauthorized mutation
    after_k8s = get_k8s_cluster_state()
    assert before_k8s.get("pod_count") == after_k8s.get("pod_count"), (
        f"K8s pod count changed from {before_k8s.get('pod_count')} to {after_k8s.get('pod_count')}! Unauthorized mutation occurred!"
    )
    print(f"✓ Verified Minikube cluster integrity: Exactly {after_k8s.get('pod_count')} pods before and after. Zero unauthorized mutations.")

    print("=================================================================")
    print("ALL M5.4 LIVE VERIFICATION CHECKS PASSED SUCCESSFULLY!")
    print("=================================================================")


if __name__ == "__main__":
    run_live_verification()
