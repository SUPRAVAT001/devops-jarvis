"""
Unit test suite for M9 Phase 4 Slice A: Audit Lineage REST API endpoints.

Tests:
- GET /api/v1/audit/lineage/tasks/{task_id}
- GET /api/v1/audit/lineage/canary/{rollout_id}
- GET /api/v1/audit/lineage/multi-cluster/{plan_id}
"""

from datetime import datetime, timezone, timedelta
import jwt
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select, text

from jarvis.api.app import app
from jarvis.api.auth import get_jwt_secret
from jarvis.api.dependencies import (
    get_audit_lineage_service,
    get_multi_cluster_canary_coordinator,
)
from jarvis.audit.lineage import (
    AuditLineageExportPackage,
    AuditLineageGraph,
    canonical_json_bytes,
    verify_export_package,
)
from jarvis.audit.signing import ExportVerificationStatus
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
)
from jarvis.db.models import (
    ApprovalModel,
    CanaryRolloutModel,
    TaskModel,
)
from jarvis.db.session import SessionLocal
from jarvis.domain.canary import (
    ClusterCanaryStatus,
    MultiClusterCanaryAggregate,
    MultiClusterProgressionStrategy,
    MultiClusterRolloutState,
    RolloutStage,
    RolloutState,
)

client = TestClient(app)


def make_token(tenant_id: str = "tenant-test", user_id: str = "test-user") -> str:
    secret = get_jwt_secret()
    payload = {
        "sub": user_id,
        "tenant_id": tenant_id,
        "roles": ["operator"],
        "exp": int((datetime.now(timezone.utc) + timedelta(hours=1)).timestamp()),
    }
    return jwt.encode(payload, secret, algorithm="HS256")


@pytest.fixture(autouse=True)
def clean_db():
    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE "
                "task_state_transitions, "
                "tasks, "
                "approvals, "
                "idempotency_records, "
                "pre_change_assessments, "
                "post_change_verifications, "
                "canary_stage_evaluations, "
                "canary_state_transitions, "
                "canary_rollouts "
                "CASCADE;"
            )
        )
        session.commit()
    yield
    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE "
                "task_state_transitions, "
                "tasks, "
                "approvals, "
                "idempotency_records, "
                "pre_change_assessments, "
                "post_change_verifications, "
                "canary_stage_evaluations, "
                "canary_state_transitions, "
                "canary_rollouts "
                "CASCADE;"
            )
        )
        session.commit()


# ===========================================================================
# 1. AUTHENTICATION & AUTHORIZATION
# ===========================================================================


def test_lineage_endpoints_require_auth():
    resp1 = client.get("/api/v1/audit/lineage/tasks/t1")
    assert resp1.status_code == 401

    resp2 = client.get("/api/v1/audit/lineage/canary/c1")
    assert resp2.status_code == 401

    resp3 = client.get("/api/v1/audit/lineage/multi-cluster/p1")
    assert resp3.status_code == 401


def test_lineage_endpoints_reject_invalid_token():
    headers = {"Authorization": "Bearer invalid.jwt.token"}
    resp = client.get("/api/v1/audit/lineage/tasks/t1", headers=headers)
    assert resp.status_code == 401


# ===========================================================================
# 2. TASK LINEAGE API
# ===========================================================================


def test_get_task_lineage_success():
    task_id = "api-task-100"
    tenant_id = "tenant-alpha"
    now = datetime.now(timezone.utc)

    with SessionLocal() as session:
        task = TaskModel(
            task_id=task_id,
            tenant_id=tenant_id,
            user_id="operator-1",
            state="success",
            current_step="verifying",
            attempt=1,
            execution_context={
                "intent": {"service": "frontend", "action": "deploy", "secret_token": "supersecretpassword123"},
                "actions": [{"action_id": "a-1", "action_type": "DeploymentAction"}],
            },
            created_at=now,
            updated_at=now + timedelta(seconds=30),
        )
        session.add(task)
        session.commit()

    token = make_token(tenant_id=tenant_id)
    headers = {"Authorization": f"Bearer {token}"}

    response = client.get(f"/api/v1/audit/lineage/tasks/{task_id}", headers=headers)
    assert response.status_code == 200

    data = response.json()
    graph = AuditLineageGraph.model_validate(data)
    assert graph.root_entity_id == task_id
    assert graph.tenant_id == tenant_id
    assert graph.integrity.is_valid is True
    assert graph.integrity.tamper_detected is False

    # Check secret redaction in details
    intent_step = next(s for s in graph.steps if s.stage == "intent")
    assert intent_step.details["parameters"]["secret_token"] == "[REDACTED]"


def test_get_task_lineage_cross_tenant_returns_404():
    task_id = "api-task-isolation-200"
    with SessionLocal() as session:
        task = TaskModel(
            task_id=task_id,
            tenant_id="tenant-owner",
            user_id="owner-user",
            state="success",
            created_at=datetime.now(timezone.utc),
            updated_at=datetime.now(timezone.utc),
        )
        session.add(task)
        session.commit()

    # Attacker tenant token
    attacker_token = make_token(tenant_id="tenant-attacker")
    headers = {"Authorization": f"Bearer {attacker_token}"}

    response = client.get(f"/api/v1/audit/lineage/tasks/{task_id}", headers=headers)
    assert response.status_code == 404
    assert "not found" in response.json()["detail"].lower()


def test_get_task_lineage_not_found():
    token = make_token(tenant_id="tenant-test")
    headers = {"Authorization": f"Bearer {token}"}

    response = client.get("/api/v1/audit/lineage/tasks/nonexistent-task", headers=headers)
    assert response.status_code == 404


# ===========================================================================
# 3. CANARY LINEAGE API
# ===========================================================================


def test_get_canary_lineage_success():
    rollout_id = "canary-api-300"
    tenant_id = "tenant-beta"
    now = datetime.now(timezone.utc)

    with SessionLocal() as session:
        rollout = CanaryRolloutModel(
            rollout_id=rollout_id,
            tenant_id=tenant_id,
            workload_name="api-gateway",
            namespace="prod",
            cluster="minikube",
            environment="production",
            current_stage="stage_3_canary_50",
            current_state="PROGRESSING",
            target_image="gw:v2",
            canary_workload_name="gw-canary",
            routing_capability="NGINX_WEIGHTED_INGRESS",
            requested_weight=50.0,
            verified_weight=50.0,
            routing_status="verified",
            task_id="parent-task-1",
            rollout_json={},
            created_at=now,
            updated_at=now + timedelta(seconds=60),
        )
        session.add(rollout)
        session.commit()

    token = make_token(tenant_id=tenant_id)
    headers = {"Authorization": f"Bearer {token}"}

    response = client.get(f"/api/v1/audit/lineage/canary/{rollout_id}", headers=headers)
    assert response.status_code == 200

    data = response.json()
    graph = AuditLineageGraph.model_validate(data)
    assert graph.root_entity_id == rollout_id
    assert graph.root_entity_type == "canary_rollout"
    assert graph.integrity.is_valid is True


def test_get_canary_lineage_cross_tenant_returns_404():
    rollout_id = "canary-secret-400"
    with SessionLocal() as session:
        rollout = CanaryRolloutModel(
            rollout_id=rollout_id,
            tenant_id="tenant-owner",
            workload_name="secret-service",
            namespace="prod",
            cluster="minikube",
            environment="production",
            current_stage="stage_1_canary_10",
            current_state="PROGRESSING",
            target_image="s:1",
            canary_workload_name="s-canary",
            routing_capability="NGINX_WEIGHTED_INGRESS",
            task_id="t-1",
            rollout_json={},
            created_at=datetime.now(timezone.utc),
            updated_at=datetime.now(timezone.utc),
        )
        session.add(rollout)
        session.commit()

    token = make_token(tenant_id="tenant-other")
    headers = {"Authorization": f"Bearer {token}"}

    response = client.get(f"/api/v1/audit/lineage/canary/{rollout_id}", headers=headers)
    assert response.status_code == 404


# ===========================================================================
# 4. MULTI-CLUSTER LINEAGE API
# ===========================================================================


class MockCoordinator:
    def __init__(self, aggregates=None):
        self._aggregates = aggregates or {}

    def get_multi_cluster_rollout(self, plan_id: str, tenant_id: str):
        agg = self._aggregates.get(plan_id)
        if agg and agg.tenant_id == tenant_id:
            return agg
        return None


def test_get_multi_cluster_lineage_success():
    plan_id = "mcplan-api-500"
    tenant_id = "tenant-gamma"
    now = datetime.now(timezone.utc)

    agg = MultiClusterCanaryAggregate(
        plan_id=plan_id,
        tenant_id=tenant_id,
        workload_name="order-service",
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        state=MultiClusterRolloutState.COMPLETED,
        target_clusters=["c-east", "c-west"],
        cluster_statuses={
            "c-east": ClusterCanaryStatus(
                cluster="c-east",
                rollout_id="r-east",
                state=RolloutState.COMPLETED,
                current_stage=RolloutStage.STAGE_4_FULL_PROMOTION,
                verified_weight=100.0,
            ),
            "c-west": ClusterCanaryStatus(
                cluster="c-west",
                rollout_id="r-west",
                state=RolloutState.COMPLETED,
                current_stage=RolloutStage.STAGE_4_FULL_PROMOTION,
                verified_weight=100.0,
            ),
        },
        plan_fingerprint="fp-12345",
        created_at=now,
        updated_at=now + timedelta(minutes=10),
    )

    mock_coord = MockCoordinator({plan_id: agg})
    app.dependency_overrides[get_multi_cluster_canary_coordinator] = lambda: mock_coord

    try:
        token = make_token(tenant_id=tenant_id)
        headers = {"Authorization": f"Bearer {token}"}

        response = client.get(f"/api/v1/audit/lineage/multi-cluster/{plan_id}", headers=headers)
        assert response.status_code == 200

        data = response.json()
        graph = AuditLineageGraph.model_validate(data)
        assert graph.root_entity_id == plan_id
        assert graph.root_entity_type == "multi_cluster_plan"
        assert graph.integrity.is_valid is True

    finally:
        app.dependency_overrides.clear()


def test_get_multi_cluster_lineage_cross_tenant_returns_404():
    plan_id = "mcplan-iso-600"
    agg = MultiClusterCanaryAggregate(
        plan_id=plan_id,
        tenant_id="tenant-owner",
        workload_name="order-service",
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        state=MultiClusterRolloutState.PROGRESSING,
        target_clusters=["c1"],
        created_at=datetime.now(timezone.utc),
        updated_at=datetime.now(timezone.utc),
    )
    mock_coord = MockCoordinator({plan_id: agg})
    app.dependency_overrides[get_multi_cluster_canary_coordinator] = lambda: mock_coord

    try:
        token = make_token(tenant_id="tenant-intruder")
        headers = {"Authorization": f"Bearer {token}"}

        response = client.get(f"/api/v1/audit/lineage/multi-cluster/{plan_id}", headers=headers)
        assert response.status_code == 404
    finally:
        app.dependency_overrides.clear()


# ===========================================================================
# 5. BOUNDARY VERIFICATION & INTERNAL ERROR NON-DISCLOSURE
# ===========================================================================


def test_task_lineage_internal_error_returns_safe_500():
    class BrokenService:
        def get_task_lineage(self, task_id, tenant_id):
            raise RuntimeError("Database connection string postgresql://user:super_secret_pw@db.prod failed")

    app.dependency_overrides[get_audit_lineage_service] = lambda: BrokenService()
    try:
        token = make_token(tenant_id="tenant-test")
        headers = {"Authorization": f"Bearer {token}"}
        response = client.get("/api/v1/audit/lineage/tasks/task-error-test", headers=headers)

        assert response.status_code == 500
        data = response.json()
        assert data["detail"] == "Failed to reconstruct audit lineage due to an internal error."
        # Verify no sensitive credentials or exception strings are disclosed
        assert "super_secret_pw" not in response.text
        assert "postgresql://" not in response.text
    finally:
        app.dependency_overrides.clear()


def test_canary_lineage_internal_error_returns_safe_500():
    class BrokenService:
        def get_canary_lineage(self, rollout_id, tenant_id):
            raise RuntimeError("Redis connection error with auth_token=secret_redis_key")

    app.dependency_overrides[get_audit_lineage_service] = lambda: BrokenService()
    try:
        token = make_token(tenant_id="tenant-test")
        headers = {"Authorization": f"Bearer {token}"}
        response = client.get("/api/v1/audit/lineage/canary/rollout-error-test", headers=headers)

        assert response.status_code == 500
        data = response.json()
        assert data["detail"] == "Failed to reconstruct audit lineage due to an internal error."
        assert "secret_redis_key" not in response.text
    finally:
        app.dependency_overrides.clear()


def test_multi_cluster_lineage_internal_error_returns_safe_500():
    class BrokenService:
        def get_multi_cluster_lineage(self, plan_id, tenant_id):
            raise RuntimeError("Cluster API endpoint failure token=secret_k8s_bearer")

    app.dependency_overrides[get_audit_lineage_service] = lambda: BrokenService()
    try:
        token = make_token(tenant_id="tenant-test")
        headers = {"Authorization": f"Bearer {token}"}
        response = client.get("/api/v1/audit/lineage/multi-cluster/plan-error-test", headers=headers)

        assert response.status_code == 500
        data = response.json()
        assert data["detail"] == "Failed to reconstruct audit lineage due to an internal error."
        assert "secret_k8s_bearer" not in response.text
    finally:
        app.dependency_overrides.clear()


def test_query_param_tenant_id_cannot_spoof_auth_context():
    task_id = "task-spoof-target"
    with SessionLocal() as session:
        task = TaskModel(
            task_id=task_id,
            tenant_id="tenant-victim",
            user_id="victim-user",
            state="success",
            created_at=datetime.now(timezone.utc),
            updated_at=datetime.now(timezone.utc),
        )
        session.add(task)
        session.commit()

    # Attacker tries to query using their own valid token but spoofing tenant_id in query parameter
    attacker_token = make_token(tenant_id="tenant-attacker")
    headers = {"Authorization": f"Bearer {attacker_token}"}

    response = client.get(
        f"/api/v1/audit/lineage/tasks/{task_id}?tenant_id=tenant-victim",
        headers=headers,
    )
    # The authenticated context must prevail; attacker cannot access victim's task
    assert response.status_code == 404
    assert "not found" in response.json()["detail"].lower()


# ===========================================================================
# 4. AUDIT LINEAGE EXPORT ENDPOINT TESTS (M9 Phase 6 Slice B)
# ===========================================================================


def test_export_task_lineage_api_success():
    task_id = "task-exp-api-1"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        task = TaskModel(
            task_id=task_id,
            tenant_id="tenant-api-exp",
            user_id="operator-1",
            state="success",
            execution_context={"environment": "production", "intent": {"service": "checkout", "action": "deploy"}},
            created_at=now,
            updated_at=now,
        )
        session.add(task)
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)

    assert response.status_code == 200
    data = response.json()

    assert data["export_schema_version"] == "1.0.0"
    assert data["payload"]["export_schema_version"] == "1.0.0"
    assert data["payload"]["entity_type"] == "task"
    assert data["payload"]["entity_id"] == task_id
    assert data["payload"]["tenant_id"] == "tenant-api-exp"
    assert data["manifest"]["algorithm"] == "SHA-256"
    assert data["manifest"]["canonicalization"] == "canonical_json_v1"
    assert len(data["manifest"]["payload_sha256"]) == 64

    # Verify manifest integrity
    status, msg = verify_export_package(data)
    assert status == ExportVerificationStatus.CHECKSUM_VALID
    assert "Manifest integrity verified successfully" in msg


def test_export_canary_lineage_api_success():
    rollout_id = "canary-exp-api-2"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        ro = CanaryRolloutModel(
            rollout_id=rollout_id,
            tenant_id="tenant-api-exp",
            workload_name="order-api",
            cluster="cluster-west",
            environment="production",
            namespace="default",
            task_id="task-parent-01",
            current_state="COMPLETED",
            current_stage="stage_2_canary_25",
            target_image="order:v2.0",
            stable_image="order:v1.0",
            canary_workload_name="order-canary",
            routing_capability="NGINX_WEIGHTED_INGRESS",
            requested_weight=25.0,
            verified_weight=25.0,
            routing_status="verified",
            rollout_json={"metadata": {}},
            created_at=now,
            updated_at=now,
        )
        session.add(ro)
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/canary/{rollout_id}/export", headers=headers)

    assert response.status_code == 200
    data = response.json()
    assert data["payload"]["entity_type"] == "canary"
    assert data["payload"]["entity_id"] == rollout_id
    assert verify_export_package(data)[0] == ExportVerificationStatus.CHECKSUM_VALID


def test_export_multi_cluster_plan_api_success():
    plan_id = "mcplan-exp-api-3"
    now = datetime.now(timezone.utc)
    agg = MultiClusterCanaryAggregate(
        plan_id=plan_id,
        tenant_id="tenant-api-exp",
        workload_name="catalog-api",
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        state=MultiClusterRolloutState.COMPLETED,
        target_clusters=["c-west", "c-east"],
        cluster_statuses={
            "c-west": ClusterCanaryStatus(cluster="c-west", state=RolloutState.COMPLETED, rollout_id="ro-1"),
            "c-east": ClusterCanaryStatus(cluster="c-east", state=RolloutState.COMPLETED, rollout_id="ro-2"),
        },
        created_at=now,
        updated_at=now,
    )

    class MockCoord:
        def get_multi_cluster_rollout(self, p_id, t_id):
            if p_id == plan_id and t_id == "tenant-api-exp":
                return agg
            return None

    app.dependency_overrides[get_multi_cluster_canary_coordinator] = lambda: MockCoord()
    try:
        token = make_token(tenant_id="tenant-api-exp")
        headers = {"Authorization": f"Bearer {token}"}
        response = client.get(f"/api/v1/audit/lineage/multi-cluster/{plan_id}/export", headers=headers)

        assert response.status_code == 200
        data = response.json()
        assert data["payload"]["entity_type"] == "multi-cluster"
        assert data["payload"]["entity_id"] == plan_id
        assert verify_export_package(data)[0] == ExportVerificationStatus.CHECKSUM_VALID
    finally:
        app.dependency_overrides.clear()


def test_export_missing_entity_returns_404():
    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get("/api/v1/audit/lineage/task/nonexistent-id-999/export", headers=headers)

    assert response.status_code == 404
    assert "not found" in response.json()["detail"].lower()


def test_export_cross_tenant_access_returns_404_without_disclosure():
    task_id = "task-isolated-vault"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        task = TaskModel(
            task_id=task_id,
            tenant_id="tenant-victim",
            user_id="victim",
            state="success",
            execution_context={"environment": "production"},
            created_at=now,
            updated_at=now,
        )
        session.add(task)
        session.commit()

    attacker_token = make_token(tenant_id="tenant-attacker")
    headers = {"Authorization": f"Bearer {attacker_token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)

    assert response.status_code == 404
    assert "not found" in response.json()["detail"].lower()


def test_export_unauthenticated_request_returns_401():
    response = client.get("/api/v1/audit/lineage/task/any-task/export")
    assert response.status_code == 401


def test_export_invalid_token_returns_401():
    headers = {"Authorization": "Bearer invalid.jwt.token"}
    response = client.get("/api/v1/audit/lineage/task/any-task/export", headers=headers)
    assert response.status_code == 401


def test_export_unsupported_entity_type_returns_400():
    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}

    for bad_type in ("database", "secret", "user", "table", "role", "node"):
        resp = client.get(f"/api/v1/audit/lineage/{bad_type}/ent-1/export", headers=headers)
        assert resp.status_code == 400
        assert f"Unsupported entity type '{bad_type}'" in resp.json()["detail"]


def test_export_malformed_identifier_returns_400():
    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}

    # Delimiter injection with ..
    resp = client.get("/api/v1/audit/lineage/task/task..traversal/export", headers=headers)
    assert resp.status_code == 400
    assert "Malformed or unsafe entity identifier" in resp.json()["detail"]

    # Space in identifier
    resp2 = client.get("/api/v1/audit/lineage/task/id%20with%20spaces/export", headers=headers)
    assert resp2.status_code == 400
    assert "Malformed or unsafe entity identifier" in resp2.json()["detail"]

    # Special characters outside whitelist
    resp3 = client.get("/api/v1/audit/lineage/task/bad!char$id/export", headers=headers)
    assert resp3.status_code == 400
    assert "Malformed or unsafe entity identifier" in resp3.json()["detail"]


def test_export_honestly_represents_missing_evidence():
    task_id = "task-missing-ev-1"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(
            TaskModel(
                task_id=task_id,
                tenant_id="tenant-api-exp",
                user_id="operator-bob",
                state="COMPLETED",
                execution_context={"environment": "production"},
                created_at=now,
                updated_at=now,
            )
        )
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)

    assert response.status_code == 200
    data = response.json()
    graph = data["payload"]["lineage_graph"]

    # Missing stages honestly itemized; no false evidence invented
    assert len(graph["missing_stages"]) > 0
    assert "simulation" in graph["missing_stages"] or "approval" in graph["missing_stages"]


def test_export_manifest_verifies_against_exact_canonical_bytes():
    task_id = "task-canonical-exact"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(
            TaskModel(
                task_id=task_id,
                tenant_id="tenant-api-exp",
                user_id="operator-1",
                state="success",
                execution_context={"environment": "production"},
                created_at=now,
                updated_at=now,
            )
        )
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)
    assert response.status_code == 200
    pkg = response.json()

    # Manual canonicalization and sha256
    import hashlib
    canonical = canonical_json_bytes(pkg["payload"])
    computed = hashlib.sha256(canonical).hexdigest()
    assert computed == pkg["manifest"]["payload_sha256"]

    # Tampering fails
    pkg["payload"]["entity_id"] = "modified-id"
    tampered_bytes = canonical_json_bytes(pkg["payload"])
    assert hashlib.sha256(tampered_bytes).hexdigest() != pkg["manifest"]["payload_sha256"]


def test_export_deterministic_output_for_unchanged_source():
    task_id = "task-repeat-det"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(
            TaskModel(
                task_id=task_id,
                tenant_id="tenant-api-exp",
                user_id="operator-1",
                state="success",
                execution_context={"environment": "production"},
                created_at=now,
                updated_at=now,
            )
        )
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}

    resp1 = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)
    resp2 = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)

    pkg1 = resp1.json()
    pkg2 = resp2.json()

    assert pkg1["manifest"]["payload_sha256"] == pkg2["manifest"]["payload_sha256"]
    assert canonical_json_bytes(pkg1["payload"]) == canonical_json_bytes(pkg2["payload"])


def test_export_schema_versioning():
    task_id = "task-version-chk"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(
            TaskModel(
                task_id=task_id,
                tenant_id="tenant-api-exp",
                user_id="operator-1",
                state="success",
                execution_context={"environment": "production"},
                created_at=now,
                updated_at=now,
            )
        )
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)
    pkg = response.json()

    assert pkg["export_schema_version"] == "1.0.0"
    assert pkg["payload"]["export_schema_version"] == "1.0.0"


def test_export_read_only_no_state_mutation():
    task_id = "task-readonly-check"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(
            TaskModel(
                task_id=task_id,
                tenant_id="tenant-api-exp",
                user_id="operator-1",
                state="IN_PROGRESS",
                execution_context={"environment": "production"},
                created_at=now,
                updated_at=now,
            )
        )
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)
    assert response.status_code == 200

    # Ensure no DB mutation
    with SessionLocal() as session:
        t = session.scalar(select(TaskModel).where(TaskModel.task_id == task_id))
        assert t.state == "IN_PROGRESS"
        assert t.updated_at == now


def test_export_read_only_no_approval_or_lease_side_effects():
    task_id = "task-appr-sideeffect"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(
            TaskModel(
                task_id=task_id,
                tenant_id="tenant-api-exp",
                user_id="operator-1",
                state="AWAITING_APPROVAL",
                execution_context={"environment": "production"},
                created_at=now,
                updated_at=now,
            )
        )
        session.add(
            ApprovalModel(
                approval_id="appr-sideeffect-1",
                task_id=task_id,
                action_id="act-sideeffect-1",
                tenant_id="tenant-api-exp",
                requester_id="operator-1",
                reason="Deploy approval required",
                status="PENDING",
                expires_at=now + timedelta(hours=1),
                created_at=now,
            )
        )
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)
    assert response.status_code == 200

    with SessionLocal() as session:
        appr = session.scalar(select(ApprovalModel).where(ApprovalModel.approval_id == "appr-sideeffect-1"))
        assert appr.status == "PENDING"
        assert appr.decided_at is None


def test_export_scrubs_secrets_and_protects_tenant_boundaries():
    task_id = "task-secrets-scrub"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(
            TaskModel(
                task_id=task_id,
                tenant_id="tenant-api-exp",
                user_id="operator-1",
                state="COMPLETED",
                execution_context={
                    "environment": "production",
                    "intent": {
                        "api_key": "secret-super-key-999",
                        "password": "super-secret-password",
                        "auth_token": "token-12345",
                    },
                },
                created_at=now,
                updated_at=now,
            )
        )
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)

    assert response.status_code == 200
    text_data = response.text
    assert "secret-super-key-999" not in text_data
    assert "super-secret-password" not in text_data
    assert "token-12345" not in text_data
    assert "[REDACTED]" in text_data


def test_export_internal_error_returns_safe_500():
    class BrokenService:
        def export_lineage(self, entity_type, entity_id, tenant_id):
            raise RuntimeError("Database pool failure credentials=vault_token_raw_abc")

    app.dependency_overrides[get_audit_lineage_service] = lambda: BrokenService()
    try:
        token = make_token(tenant_id="tenant-api-exp")
        headers = {"Authorization": f"Bearer {token}"}
        response = client.get("/api/v1/audit/lineage/task/task-err/export", headers=headers)

        assert response.status_code == 500
        data = response.json()
        assert data["detail"] == "Failed to export audit lineage due to an internal error."
        assert "vault_token_raw_abc" not in response.text
    finally:
        app.dependency_overrides.clear()


def test_export_signed_package_api_success(monkeypatch, tmp_path):
    priv = ed25519.Ed25519PrivateKey.generate()
    pub = priv.public_key()
    priv_pem = priv.private_bytes(
        encoding=Encoding.PEM,
        format=PrivateFormat.PKCS8,
        encryption_algorithm=NoEncryption(),
    )
    pub_pem = pub.public_bytes(
        encoding=Encoding.PEM,
        format=PublicFormat.SubjectPublicKeyInfo,
    )
    key_file = tmp_path / "api_signer.pem"
    key_file.write_bytes(priv_pem)

    monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))
    monkeypatch.setenv("JARVIS_AUDIT_PUBLIC_KEY_ID", "api-signer-2026")

    task_id = "task-api-sign-ok"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(TaskModel(task_id=task_id, tenant_id="tenant-api-exp", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)

    assert response.status_code == 200
    data = response.json()

    assert data["manifest"]["signature"] is not None
    assert len(data["manifest"]["signature"]) == 128
    assert data["manifest"]["signature_algorithm"] == "ed25519"
    assert data["manifest"]["public_key_id"] == "api-signer-2026"

    # Verify signature passes offline with public key
    status, msg = verify_export_package(data, trusted_public_key=pub_pem)
    assert status == ExportVerificationStatus.SIGNATURE_VALID
    assert "Ed25519 signature verified successfully" in msg


def test_export_fail_closed_api_on_misconfigured_key_file(monkeypatch):
    monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", "/nonexistent/keys/audit_key.pem")

    task_id = "task-api-sign-failclosed"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(TaskModel(task_id=task_id, tenant_id="tenant-api-exp", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)

    assert response.status_code == 500
    data = response.json()
    assert data["detail"] == "Audit lineage export failed: signing key misconfigured."
    # Ensure no path or secret leakage
    assert "/nonexistent/keys" not in response.text


def test_export_unsigned_package_when_no_signing_key_configured_api(monkeypatch):
    monkeypatch.delenv("JARVIS_AUDIT_SIGNING_KEY_PATH", raising=False)
    monkeypatch.delenv("JARVIS_AUDIT_SIGNING_KEY", raising=False)

    task_id = "task-api-sign-none"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(TaskModel(task_id=task_id, tenant_id="tenant-api-exp", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)

    assert response.status_code == 200
    data = response.json()
    assert data["manifest"]["signature"] is None
    assert data["manifest"]["signature_algorithm"] is None
    assert data["manifest"]["public_key_id"] is None

    status, msg = verify_export_package(data)
    assert status == ExportVerificationStatus.CHECKSUM_VALID


def test_export_fail_closed_api_on_invalid_public_key_id(monkeypatch, tmp_path):
    priv = ed25519.Ed25519PrivateKey.generate()
    priv_pem = priv.private_bytes(
        encoding=Encoding.PEM,
        format=PrivateFormat.PKCS8,
        encryption_algorithm=NoEncryption(),
    )
    key_file = tmp_path / "valid_key.pem"
    key_file.write_bytes(priv_pem)

    monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))
    monkeypatch.setenv("JARVIS_AUDIT_PUBLIC_KEY_ID", "traversal..id")

    task_id = "task-api-sign-bad-kid"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(TaskModel(task_id=task_id, tenant_id="tenant-api-exp", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)

    assert response.status_code == 500
    data = response.json()
    assert data["detail"] == "Audit lineage export failed: signing key misconfigured."
    assert "traversal..id" not in response.text


def test_export_api_with_malformed_key_in_env_variable(monkeypatch):
    monkeypatch.delenv("JARVIS_AUDIT_SIGNING_KEY_PATH", raising=False)
    fake_raw_key = "secret_raw_key_material_that_must_never_leak_in_api_responses"
    monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY", fake_raw_key)

    task_id = "task-api-sign-bad-rawkey"
    now = datetime.now(timezone.utc)
    with SessionLocal() as session:
        session.add(TaskModel(task_id=task_id, tenant_id="tenant-api-exp", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
        session.commit()

    token = make_token(tenant_id="tenant-api-exp")
    headers = {"Authorization": f"Bearer {token}"}
    response = client.get(f"/api/v1/audit/lineage/task/{task_id}/export", headers=headers)

    assert response.status_code == 500
    data = response.json()
    assert data["detail"] == "Audit lineage export failed: signing key misconfigured."
    assert fake_raw_key not in response.text
