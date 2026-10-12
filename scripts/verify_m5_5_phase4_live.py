"""
Live verification script for M5.5 Phase 4 — Pre-Change Intelligence API + Web Console.

Validates against live FastAPI (127.0.0.1:8000), PostgreSQL, and Minikube:
1. Baseline Kubernetes pod capture (Zero Mutation tracking).
2. JWT Operator Authentication for default-tenant and tenant-beta.
3. POST /api/v1/pre-change/evaluate (deterministic pre-change assessment + authoritative M1 plan risk).
4. GET /api/v1/pre-change/assessments with query filters (workload_name, target_environment, limit).
5. GET /api/v1/pre-change/assessments/{assessment_id} retrieval.
6. Cross-tenant isolation enforcement (404 rejection across tenants).
7. Input validation (422 rejection on invalid digest or unsupported action).
8. Advisory disclaimers and non-autonomous boundaries preserved.
9. Final Kubernetes pod snapshot comparison (confirms zero unauthorized mutations).
"""

from datetime import datetime, timezone
import json
import os
import subprocess
import sys
import uuid
import requests

BASE_URL = "http://127.0.0.1:8000"


def get_k8s_pod_snapshot() -> list[str]:
    """Capture current Kubernetes pods to verify zero mutations."""
    res = subprocess.run(
        ["kubectl", "get", "pods", "-A", "-o", "custom-columns=NS:.metadata.namespace,NAME:.metadata.name", "--no-headers"],
        capture_output=True,
        text=True,
        check=True,
    )
    return sorted([p.strip() for p in res.stdout.strip().splitlines() if p.strip()])


def authenticate(username: str, tenant_id: str) -> str:
    """Authenticate and obtain JWT token for given tenant."""
    res = requests.post(
        f"{BASE_URL}/api/v1/auth/token",
        json={"username": username, "password": "password", "tenant_id": tenant_id},
        timeout=5.0,
    )
    assert res.status_code == 200, f"Auth failed ({res.status_code}): {res.text}"
    token = res.json().get("access_token")
    assert token, "No access_token returned"
    return token


def main():
    print("=================================================================")
    print("M5.5 PHASE 4 LIVE API VERIFICATION: PRE-CHANGE INTELLIGENCE")
    print("=================================================================")

    # 1. Baseline Pods Check
    print("1. Capturing baseline Kubernetes pods...")
    initial_pods = get_k8s_pod_snapshot()
    print(f"✓ Initial Kubernetes pods captured: {len(initial_pods)} pods across all namespaces")

    # 2. Authentication & Tenant Tokens
    print("\n2. Authenticating operators for multi-tenant isolation verification...")
    tenant_a = "default-tenant"
    tenant_b = f"tenant-beta-{uuid.uuid4().hex[:6]}"
    token_a = authenticate("operator-1", tenant_a)
    token_b = authenticate("operator-2", tenant_b)
    headers_a = {"Authorization": f"Bearer {token_a}"}
    headers_b = {"Authorization": f"Bearer {token_b}"}
    print(f"✓ Obtained JWT for Tenant A: {tenant_a}")
    print(f"✓ Obtained JWT for Tenant B: {tenant_b}")

    # 3. Evaluate Planned Change via POST /api/v1/pre-change/evaluate
    print("\n3. Testing POST /api/v1/pre-change/evaluate...")
    workload_name = f"cartservice-{uuid.uuid4().hex[:6]}"
    eval_payload = {
        "workload": workload_name,
        "target_environment": "production",
        "target_namespace": "default",
        "action_type": "kubernetes.deploy_workload",
        "image_repository": "gcr.io/jarvis/cartservice",
        "image_tag": "v2.1.0",
        "image_digest": f"sha256:{'a' * 64}",
        "planned_replicas": 2,
        "evaluate_authoritative_risk": True,
        "persist": True,
    }
    eval_res = requests.post(
        f"{BASE_URL}/api/v1/pre-change/evaluate",
        json=eval_payload,
        headers=headers_a,
        timeout=10.0,
    )
    assert eval_res.status_code == 200, f"Evaluation failed ({eval_res.status_code}): {eval_res.text}"
    pca_data = eval_res.json()

    assessment_id = pca_data.get("assessment_id")
    assert assessment_id, "Missing assessment_id in evaluation response"
    assert pca_data["workload"] == workload_name
    assert pca_data["target_environment"] == "production"
    assert "forecast_concern" in pca_data
    assert pca_data.get("authoritative_m1_plan_risk") is not None, "Missing authoritative_m1_plan_risk!"
    assert "artifact_provenance" in pca_data
    assert "predicted_impact" in pca_data
    assert "advisory_disclaimer" in pca_data
    assert "advisory" in pca_data["advisory_disclaimer"].lower()
    print(f"✓ Evaluation succeeded: assessment_id={assessment_id}")
    print(f"  Forecast Concern: {pca_data['forecast_concern']}")
    blast_rad = pca_data['predicted_impact'].get('blast_radius_classification') or pca_data.get('blast_radius')
    print(f"  Blast Radius: {blast_rad}")
    print(f"  Provenance Tier: {pca_data['artifact_provenance']['provenance_tier']}")

    # 4. List Assessments via GET /api/v1/pre-change/assessments
    print("\n4. Testing GET /api/v1/pre-change/assessments...")
    list_res = requests.get(
        f"{BASE_URL}/api/v1/pre-change/assessments",
        headers=headers_a,
        timeout=5.0,
    )
    assert list_res.status_code == 200, f"List failed ({list_res.status_code}): {list_res.text}"
    assessments = list_res.json().get("assessments", [])
    matching = [a for a in assessments if a["assessment_id"] == assessment_id]
    assert len(matching) == 1, "Created assessment not found in tenant list!"
    print(f"✓ Found assessment in list (total returned: {len(assessments)})")

    # Filter by workload
    list_filtered = requests.get(
        f"{BASE_URL}/api/v1/pre-change/assessments?workload_name={workload_name}",
        headers=headers_a,
        timeout=5.0,
    )
    assert list_filtered.status_code == 200
    filtered_items = list_filtered.json().get("assessments", [])
    assert all(a["workload"] == workload_name for a in filtered_items)
    print(f"✓ Filter by workload_name succeeded ({len(filtered_items)} item(s))")

    # Filter by environment
    list_env = requests.get(
        f"{BASE_URL}/api/v1/pre-change/assessments?target_environment=production&limit=10",
        headers=headers_a,
        timeout=5.0,
    )
    assert list_env.status_code == 200
    env_items = list_env.json().get("assessments", [])
    assert all(a["target_environment"] == "production" for a in env_items)
    print(f"✓ Filter by target_environment succeeded ({len(env_items)} item(s))")

    # 5. Retrieve Specific Assessment via GET /api/v1/pre-change/assessments/{assessment_id}
    print(f"\n5. Testing GET /api/v1/pre-change/assessments/{assessment_id}...")
    get_res = requests.get(
        f"{BASE_URL}/api/v1/pre-change/assessments/{assessment_id}",
        headers=headers_a,
        timeout=5.0,
    )
    assert get_res.status_code == 200, f"Get failed ({get_res.status_code}): {get_res.text}"
    retrieved = get_res.json()
    assert retrieved["assessment_id"] == assessment_id
    assert retrieved["workload"] == workload_name
    assert retrieved["forecast_concern"] == pca_data["forecast_concern"]
    assert retrieved["authoritative_m1_plan_risk"] == pca_data["authoritative_m1_plan_risk"]
    print("✓ Assessment retrieved successfully with matching metadata and risk evaluations")

    # 6. Tenant Isolation Verification
    print("\n6. Verifying strict tenant isolation...")
    cross_res = requests.get(
        f"{BASE_URL}/api/v1/pre-change/assessments/{assessment_id}",
        headers=headers_b,
        timeout=5.0,
    )
    assert cross_res.status_code == 404, f"Cross-tenant access should return 404, got {cross_res.status_code}"
    print("✓ Cross-tenant assessment access rejected with 404 Not Found")

    cross_list = requests.get(
        f"{BASE_URL}/api/v1/pre-change/assessments",
        headers=headers_b,
        timeout=5.0,
    )
    assert cross_list.status_code == 200
    tenant_b_items = cross_list.json().get("assessments", [])
    assert not any(a["assessment_id"] == assessment_id for a in tenant_b_items), "Tenant A data leaked into Tenant B list!"
    print("✓ Tenant A assessment is invisible to Tenant B listing")

    # 7. Validation Rejections
    print("\n7. Verifying input validation rules...")
    bad_digest_res = requests.post(
        f"{BASE_URL}/api/v1/pre-change/evaluate",
        json={"workload": "test-wl", "image_digest": "not-a-sha256"},
        headers=headers_a,
        timeout=5.0,
    )
    assert bad_digest_res.status_code == 422, f"Invalid digest should return 422, got {bad_digest_res.status_code}"
    print("✓ Malformed image digest rejected with 422 Unprocessable Entity")

    bad_action_res = requests.post(
        f"{BASE_URL}/api/v1/pre-change/evaluate",
        json={"workload": "test-wl", "action_type": "terminate_cluster"},
        headers=headers_a,
        timeout=5.0,
    )
    assert bad_action_res.status_code == 422, f"Invalid action should return 422, got {bad_action_res.status_code}"
    print("✓ Invalid action type rejected with 422 Unprocessable Entity")

    # 8. Unauthenticated Access Rejection
    unauth_res = requests.get(f"{BASE_URL}/api/v1/pre-change/assessments")
    assert unauth_res.status_code in (401, 403), f"Unauthenticated request should fail, got {unauth_res.status_code}"
    print("✓ Unauthenticated access rejected with 401/403")

    # 9. Kubernetes Zero Mutation Verification
    print("\n--- KUBERNETES ZERO MUTATION CHECK ---")
    final_pods = get_k8s_pod_snapshot()
    assert initial_pods == final_pods, f"Kubernetes mutation detected! Initial: {len(initial_pods)}, Final: {len(final_pods)}"
    print(f"✓ Zero Kubernetes mutations verified: initial pods ({len(initial_pods)}) == final pods ({len(final_pods)})")

    print("\n=================================================================")
    print("ALL M5.5 PHASE 4 LIVE API VERIFICATIONS PASSED SUCCESSFULLY!")
    print("=================================================================")


if __name__ == "__main__":
    main()
