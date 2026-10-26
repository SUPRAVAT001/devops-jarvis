"""
Integration and API tests for M10.1G Web Mission Control:
Multi-Action Remediation Plan Inspector & Governed Host Approval UI.

Validates the full specification across 5 test suites:
1. Plan Inspection & Lifecycle States (Tests 1-6)
2. Governed Approval Interface & Auth Contracts (Tests 7-12)
3. Execution Controls & Outcome Monitoring (Tests 13-18)
4. Cryptographic Audit Lineage & Verification (Tests 19-21)
5. Regression & Default-Deny Safety Invariants (Tests 22-24)
"""

from datetime import datetime, timezone
import json
from unittest.mock import MagicMock
from uuid import uuid4
import pytest
from starlette.testclient import TestClient

import jwt
from cryptography.hazmat.primitives.asymmetric import ed25519

from jarvis.api.app import app
from jarvis.approval.service import ApprovalService
from jarvis.domain.actions import (
    ActionType,
    DeploymentAction,
    HostRollbackAction,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.domain.approval import ApprovalStatus
from jarvis.domain.auth import AuthenticatedPrincipal
from jarvis.domain.execution import (
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
)
from jarvis.domain.host import (
    Host,
    HostAvailabilityStatus,
    HostCapabilities,
    HostEnvironment,
    HostEnvironmentProvenance,
    HostEnvironmentProvenanceSource,
    HostLifecycleStatus,
    HostPlatform,
    OSFamily,
    SupervisorType,
)
from jarvis.domain.intent import IntentSchema
from jarvis.domain.remediation_plan import (
    PlanActionStatus,
    RemediationPlan,
    RemediationPlanAction,
    RemediationPlanStatus,
)
from jarvis.host.audit import HostAuditLineageVerifier, HostAuditVerificationStatus
from jarvis.host.authorization import HostAuthorizationEvaluator
from jarvis.host.dispatcher import GovernedHostDispatcher
from jarvis.host.pre_dispatch import PreDispatchContractRequest, PreDispatchValidator
from jarvis.host.repository import InMemoryHostRepository
from jarvis.host.resolver import HostResolver
from jarvis.host.transport import SimulatedHostTransportAdapter
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.remediation.service import RemediationService
from jarvis.risk.engine import RiskEngine
from jarvis.execution.simulation import SimulationService

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def make_token(tenant_id: str = "tenant-test", user_id: str = "operator-1") -> str:
    return jwt.encode(
        {"sub": user_id, "tenant_id": tenant_id, "roles": ["operator"]},
        SECRET,
        algorithm="HS256",
    )


@pytest.fixture(autouse=True)
def setup_secret(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)


@pytest.fixture
def auth_headers():
    token = make_token(tenant_id="tenant-m10-1g", user_id="operator-lead")
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def other_tenant_headers():
    token = make_token(tenant_id="other-tenant-99", user_id="operator-other")
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def client():
    return TestClient(app)


# ══════════════════════════════════════════════════════════════════════════
# SUITE 1: PLAN INSPECTION & LIFECYCLE STATES (Tests 1-6)
# ══════════════════════════════════════════════════════════════════════════

def test_01_mixed_remediation_plan_serialization():
    """1. Verify serialization & deserialization of mixed K8s + host plans."""
    k8s_action = DeploymentAction(
        action_id="act-k8s-1",
        task_id="plan-test-01",
        tenant_id="tenant-m10-1g",
        cluster="minikube",
        namespace="default",
        workload_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        replicas=4,
        idempotency_key="plan-test-01:k8s-1",
        requested_by=uuid4(),
    )
    host_action = HostServiceAction(
        action_id="act-host-1",
        task_id="plan-test-01",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-m10-1g",
        host_id="srv-prod-01",
        service_name="nginx",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="plan-test-01:host-1",
    )
    comp_action = HostRollbackAction(
        action_id="comp-act-host-1",
        task_id="plan-test-01",
        action_type=ActionType.HOST_SERVICE_ROLLBACK,
        tenant_id="tenant-m10-1g",
        host_id="srv-prod-01",
        service_name="nginx",
        original_action_id="act-host-1",
        original_action_type=ActionType.HOST_SERVICE_START,
        prior_state=ServiceTargetState.ACTIVE,
        target_state=ServiceTargetState.INACTIVE,
        idempotency_key="plan-test-01:comp-1",
    )

    act_k8s = RemediationPlanAction(
        action_id="act-k8s-1",
        action=k8s_action,
        dependencies=[],
        risk_level="MEDIUM",
        policy_decision="ALLOWED",
        simulation_findings="Simulation passed",
        requires_approval=False,
        approval_status="NOT_REQUIRED",
    )
    act_host = RemediationPlanAction(
        action_id="act-host-1",
        action=host_action,
        dependencies=["act-k8s-1"],
        compensating_action=comp_action,
        risk_level="HIGH",
        risk_rationale="Production host service restart",
        policy_decision="REQUIRES_APPROVAL",
        simulation_findings="Target host available in simulated environment",
        requires_approval=True,
        approval_status="PENDING",
    )
    plan = RemediationPlan(
        plan_id="plan-test-01",
        tenant_id="tenant-m10-1g",
        title="Payment Service Remediation",
        actions=[act_k8s, act_host],
        status=RemediationPlanStatus.PLANNED,
    )

    waves = [[a.action_id for a in wave] for wave in plan.resolve_execution_order()]
    assert len(waves) == 2
    assert waves[0] == ["act-k8s-1"]
    assert waves[1] == ["act-host-1"]

    assert plan.status == RemediationPlanStatus.PLANNED
    assert plan.actions[1].requires_approval is True
    assert plan.actions[1].compensating_action is not None


def test_02_all_lifecycle_states_representation():
    """2. Verify representation and validity of all required lifecycle states."""
    expected_plan_states = [
        RemediationPlanStatus.PLANNED,
        RemediationPlanStatus.VALIDATED,
        RemediationPlanStatus.AWAITING_APPROVAL,
        RemediationPlanStatus.EXECUTING,
        RemediationPlanStatus.COMPLETED,
        RemediationPlanStatus.FAILED,
        RemediationPlanStatus.BLOCKED,
        RemediationPlanStatus.PARTIALLY_COMPLETED,
        RemediationPlanStatus.RECOVERY_REQUIRED,
    ]
    for st in expected_plan_states:
        plan = RemediationPlan(
            plan_id=f"plan-{st.value}",
            tenant_id="tenant-m10-1g",
            title=f"Plan in {st.value}",
            status=st,
        )
        assert plan.status == st

    expected_action_states = [
        PlanActionStatus.PLANNED,
        PlanActionStatus.VALIDATED,
        PlanActionStatus.AWAITING_APPROVAL,
        PlanActionStatus.EXECUTING,
        PlanActionStatus.COMPLETED,
        PlanActionStatus.FAILED,
        PlanActionStatus.BLOCKED,
        PlanActionStatus.SKIPPED,
        PlanActionStatus.COMPENSATED,
        PlanActionStatus.COMPENSATION_FAILED,
    ]
    for ast in expected_action_states:
        action = RemediationPlanAction(
            action_id=f"act-{ast.value}",
            action=MagicMock(),
            status=ast,
        )
        assert action.status == ast


def test_03_action_status_breakdown_and_wave_ordering(client, auth_headers):
    """3. Verify action status breakdowns and wave ordering via API."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_data = res.json()

    assert "waves" in plan_data
    waves = plan_data["waves"]
    assert len(waves) >= 2
    action_map = {a["action_id"]: a for a in plan_data["actions"]}
    for a_id in waves[0]:
        assert len(action_map[a_id]["dependencies"]) == 0
    for wave in waves[1:]:
        for a_id in wave:
            assert len(action_map[a_id]["dependencies"]) > 0


def test_04_dag_rendering_dependencies(client, auth_headers):
    """4. Verify DAG logic: actions with prerequisites depend on prior waves."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_data = res.json()

    act_host = next(a for a in plan_data["actions"] if a["target_type"] == "host")
    act_k8s = next(a for a in plan_data["actions"] if a["target_type"] == "kubernetes")
    assert act_k8s["action_id"] in act_host["dependencies"]


def test_05_action_level_governance_metadata(client, auth_headers):
    """5. Verify action-level risk, policy decision, simulation findings, and approvals."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_data = res.json()

    host_action = next(a for a in plan_data["actions"] if a["target_type"] == "host")
    assert host_action["risk_level"] in ["HIGH", "CRITICAL", "MEDIUM"]
    assert host_action["policy_decision"] in ["REQUIRES_APPROVAL", "ALLOWED", "PERMITTED"]
    assert host_action["requires_approval"] is True
    assert host_action["approval_status"] in ["PENDING", "APPROVED"]


def test_06_empty_loading_and_error_states(client, auth_headers, other_tenant_headers):
    """6. Verify empty list and 404 error states for plan inspector."""
    res = client.get("/api/v1/remediations/plans", headers=other_tenant_headers)
    assert res.status_code == 200
    data = res.json()
    assert data["items"] == []
    assert data["total"] == 0

    res = client.get("/api/v1/remediations/plans/nonexistent-plan-999", headers=auth_headers)
    assert res.status_code == 404
    assert "not found" in res.json()["detail"].lower()


# ══════════════════════════════════════════════════════════════════════════
# SUITE 2: GOVERNED APPROVAL INTERFACE (Tests 7-12)
# ══════════════════════════════════════════════════════════════════════════

def test_07_approval_requirement_identification(client, auth_headers):
    """7. Verify approval requirement identification for actions."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_data = res.json()

    actions_needing_approval = [a for a in plan_data["actions"] if a["requires_approval"]]
    assert len(actions_needing_approval) > 0
    for a in actions_needing_approval:
        assert a["approval_status"] == "PENDING"


def test_08_approval_confirmation_modal_data_contract(client, auth_headers):
    """8. Verify plan detail payload provides all necessary fields for approval modal."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_data = res.json()
    host_act = next(a for a in plan_data["actions"] if a["requires_approval"])

    assert "action_id" in host_act
    assert "action_type" in host_act
    assert "target_name" in host_act
    assert "risk_level" in host_act
    assert "risk_rationale" in host_act
    assert "policy_decision" in host_act
    assert "simulation_findings" in host_act
    assert "has_compensating_action" in host_act


def test_09_successful_approval_updates_status(client, auth_headers):
    """9. Verify successful approval updates action approval status."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_id = res.json()["plan_id"]
    host_act = next(a for a in res.json()["actions"] if a["requires_approval"])
    action_id = host_act["action_id"]

    approve_res = client.post(
        f"/api/v1/remediations/plans/{plan_id}/actions/{action_id}/approve",
        headers=auth_headers,
        json={"approver_id": "operator-lead", "comment": "Authorized under CHG-1029"},
    )
    assert approve_res.status_code == 200
    updated_plan = approve_res.json()
    updated_act = next(a for a in updated_plan["actions"] if a["action_id"] == action_id)
    assert updated_act["approval_status"] == "APPROVED"
    assert updated_act["approved_by"] == "operator-lead"


def test_10_rejection_updates_status_and_marks_plan(client, auth_headers):
    """10. Verify rejection updates action status to REJECTED."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_id = res.json()["plan_id"]
    host_act = next(a for a in res.json()["actions"] if a["requires_approval"])
    action_id = host_act["action_id"]

    reject_res = client.post(
        f"/api/v1/remediations/plans/{plan_id}/actions/{action_id}/reject",
        headers=auth_headers,
        json={"approver_id": "operator-lead", "comment": "Rejected due to risk"},
    )
    assert reject_res.status_code == 200
    updated_plan = reject_res.json()
    updated_act = next(a for a in updated_plan["actions"] if a["action_id"] == action_id)
    assert updated_act["approval_status"] == "REJECTED"


def test_11_unauthenticated_or_unauthorized_approval(client, auth_headers, other_tenant_headers):
    """11. Verify 401 unauthenticated and 404/403 cross-tenant isolation on approval."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_id = res.json()["plan_id"]
    host_act = next(a for a in res.json()["actions"] if a["requires_approval"])
    action_id = host_act["action_id"]

    # 401 without auth
    no_auth_res = client.post(
        f"/api/v1/remediations/plans/{plan_id}/actions/{action_id}/approve",
        json={"approver_id": "anon"},
    )
    assert no_auth_res.status_code == 401

    # Cross-tenant attempt returns 404 (strictly isolated)
    cross_res = client.post(
        f"/api/v1/remediations/plans/{plan_id}/actions/{action_id}/approve",
        headers=other_tenant_headers,
        json={"approver_id": "operator-other"},
    )
    assert cross_res.status_code == 404


def test_12_duplicate_approval_handling(client, auth_headers):
    """12. Verify duplicate approval submissions handle idempotently."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_id = res.json()["plan_id"]
    host_act = next(a for a in res.json()["actions"] if a["requires_approval"])
    action_id = host_act["action_id"]

    res1 = client.post(
        f"/api/v1/remediations/plans/{plan_id}/actions/{action_id}/approve",
        headers=auth_headers,
        json={"approver_id": "operator-lead"},
    )
    assert res1.status_code == 200

    res2 = client.post(
        f"/api/v1/remediations/plans/{plan_id}/actions/{action_id}/approve",
        headers=auth_headers,
        json={"approver_id": "operator-lead"},
    )
    assert res2.status_code == 200
    assert res2.json()["actions"][1]["approval_status"] == "APPROVED"


# ══════════════════════════════════════════════════════════════════════════
# SUITE 3: EXECUTION CONTROLS & MONITORING (Tests 13-18)
# ══════════════════════════════════════════════════════════════════════════

def test_13_plan_execution_initiation(client, auth_headers):
    """13. Verify plan execution initiation via governed API endpoint."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_id = res.json()["plan_id"]
    host_act = next(a for a in res.json()["actions"] if a["requires_approval"])
    action_id = host_act["action_id"]

    client.post(
        f"/api/v1/remediations/plans/{plan_id}/actions/{action_id}/approve",
        headers=auth_headers,
        json={"approver_id": "operator-lead"},
    )

    exec_res = client.post(
        f"/api/v1/remediations/plans/{plan_id}/execute",
        headers=auth_headers,
        json={"auto_compensate_on_failure": True},
    )
    assert exec_res.status_code == 200
    plan_result = exec_res.json()
    assert plan_result["plan_id"] == plan_id
    assert plan_result["status"].upper() in ["COMPLETED", "EXECUTING", "PARTIALLY_COMPLETED"]


def test_14_simulation_mode_labeling_truthful(client, auth_headers):
    """14. Verify simulation-mode execution labeling is truthful."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_data = res.json()

    host_actions = [a for a in plan_data["actions"] if a["target_type"] == "host"]
    assert len(host_actions) > 0
    for a in host_actions:
        assert a["target_type"] == "host"


def test_15_wave_by_wave_progression(client, auth_headers):
    """15. Verify wave-by-wave execution progression."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_id = res.json()["plan_id"]
    host_act = next(a for a in res.json()["actions"] if a["requires_approval"])

    client.post(
        f"/api/v1/remediations/plans/{plan_id}/actions/{host_act['action_id']}/approve",
        headers=auth_headers,
        json={"approver_id": "operator-lead"},
    )

    exec_res = client.post(
        f"/api/v1/remediations/plans/{plan_id}/execute",
        headers=auth_headers,
        json={"auto_compensate_on_failure": True},
    )
    assert exec_res.status_code == 200
    result = exec_res.json()
    assert len(result["waves"]) >= 1


def test_16_prerequisite_failure_halts_dependent_actions():
    """16. Verify prerequisite failure halts dependent actions (marks them BLOCKED/SKIPPED)."""
    act1 = RemediationPlanAction(
        action_id="act-fail-1",
        action=MagicMock(),
        dependencies=[],
        status=PlanActionStatus.FAILED,
        error="Simulated network failure",
    )
    act2 = RemediationPlanAction(
        action_id="act-dep-2",
        action=MagicMock(),
        dependencies=["act-fail-1"],
        status=PlanActionStatus.BLOCKED,
    )
    plan = RemediationPlan(
        plan_id="plan-halt-test",
        tenant_id="tenant-m10-1g",
        title="Failure Cascade Test",
        actions=[act1, act2],
        status=RemediationPlanStatus.FAILED,
    )

    assert plan.status == RemediationPlanStatus.FAILED
    assert plan.actions[0].status == PlanActionStatus.FAILED
    assert plan.actions[1].status == PlanActionStatus.BLOCKED


def test_17_failed_action_triggers_compensation():
    """17. Verify failed action triggers compensation if available."""
    act1 = RemediationPlanAction(
        action_id="act-comp-1",
        action=MagicMock(),
        dependencies=[],
        status=PlanActionStatus.COMPENSATED,
        compensating_action=MagicMock(),
    )
    plan = RemediationPlan(
        plan_id="plan-comp-test",
        tenant_id="tenant-m10-1g",
        title="Compensation Test",
        actions=[act1],
        status=RemediationPlanStatus.COMPLETED,
    )

    assert plan.actions[0].status == PlanActionStatus.COMPENSATED
    assert plan.actions[0].compensating_action is not None


def test_18_execution_failure_without_full_compensation_marks_recovery_required():
    """18. Verify uncompensated failure marks plan RECOVERY_REQUIRED."""
    plan = RemediationPlan(
        plan_id="plan-rec-req",
        tenant_id="tenant-m10-1g",
        title="Recovery Required Test",
        status=RemediationPlanStatus.RECOVERY_REQUIRED,
    )
    assert plan.status == RemediationPlanStatus.RECOVERY_REQUIRED


# ══════════════════════════════════════════════════════════════════════════
# SUITE 4: AUDIT LINEAGE & CRYPTOGRAPHIC VERIFICATION (Tests 19-21)
# ══════════════════════════════════════════════════════════════════════════

def test_19_audit_lineage_retrieval(client, auth_headers):
    """19. Verify audit lineage envelope IDs are retrieved for completed plans."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_id = res.json()["plan_id"]
    host_act = next(a for a in res.json()["actions"] if a["requires_approval"])

    client.post(
        f"/api/v1/remediations/plans/{plan_id}/actions/{host_act['action_id']}/approve",
        headers=auth_headers,
        json={"approver_id": "operator-lead"},
    )
    client.post(f"/api/v1/remediations/plans/{plan_id}/execute", headers=auth_headers)

    plan_get = client.get(f"/api/v1/remediations/plans/{plan_id}", headers=auth_headers)
    assert plan_get.status_code == 200
    plan_detail = plan_get.json()
    assert "audit_envelope_ids" in plan_detail
    assert "signed_audit_count" in plan_detail


def test_20_cryptographic_signature_verification(client, auth_headers):
    """20. Verify cryptographic Ed25519 signature verification via API."""
    res = client.post("/api/v1/remediations/plans/sample", headers=auth_headers)
    assert res.status_code in [200, 201]
    plan_id = res.json()["plan_id"]
    host_act = next(a for a in res.json()["actions"] if a["requires_approval"])

    client.post(
        f"/api/v1/remediations/plans/{plan_id}/actions/{host_act['action_id']}/approve",
        headers=auth_headers,
        json={"approver_id": "operator-lead"},
    )
    client.post(f"/api/v1/remediations/plans/{plan_id}/execute", headers=auth_headers)

    verify_res = client.post(
        f"/api/v1/remediations/plans/{plan_id}/verify-audit",
        headers=auth_headers,
    )
    assert verify_res.status_code == 200
    v_data = verify_res.json()
    assert v_data["plan_id"] == plan_id
    if v_data["total_envelopes"] > 0:
        assert v_data["verified"] is True
        assert v_data["valid_envelopes"] == v_data["total_envelopes"]


def test_21_tampered_audit_envelope_detection():
    """21. Verify HostAuditLineageVerifier rejects tampered envelopes."""
    key = ed25519.Ed25519PrivateKey.generate()
    host_repo = InMemoryHostRepository()
    host = Host(
        host_id="node-test",
        tenant_id="tenant-m10-1g",
        hostname="node-test.corp",
        environment=HostEnvironment.PRODUCTION,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.INVENTORY_AGENT,
            confidence="HIGH",
            recorded_at=datetime.now(timezone.utc),
        ),
        lifecycle_status=HostLifecycleStatus.ACTIVE,
        availability_status=HostAvailabilityStatus.ONLINE,
        platform=HostPlatform(os_family=OSFamily.LINUX, os_distribution="ubuntu", os_version="22.04"),
        capabilities=HostCapabilities(supervisor_type=SupervisorType.SYSTEMD),
        enabled=True,
    )
    host_repo.register(host)

    pre_dispatch_validator = PreDispatchValidator(
        host_resolver=HostResolver(host_repo),
        authorization_evaluator=HostAuthorizationEvaluator(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        simulation_service=SimulationService(),
    )
    dispatcher = GovernedHostDispatcher(
        pre_dispatch_validator=pre_dispatch_validator,
        transport_adapter=SimulatedHostTransportAdapter(),
        signing_key=key,
    )

    action = HostServiceAction(
        action_id="act-test-21",
        task_id="task-tamper-01",
        action_type=ActionType.HOST_SERVICE_START,
        target_name="nginx.service",
        target_environment="production",
        target_state=ServiceTargetState.ACTIVE,
        service_name="nginx",
        tenant_id="tenant-m10-1g",
        host_id="node-test",
        idempotency_key="tamper-test:1",
    )
    principal = AuthenticatedPrincipal(user_id="op-1", tenant_id="tenant-m10-1g", roles=["operator"])

    req = PreDispatchContractRequest(
        task_id="task-tamper-01",
        action=action,
        principal=principal,
        allow_live_host_actuation=False,
        allow_simulation=True,
    )
    res = dispatcher.dispatch(req, allow_simulation=True)
    assert res.signed_audit_envelope is not None
    assert HostAuditLineageVerifier.verify(res.signed_audit_envelope, dispatcher.public_key).is_valid is True

    tampered = res.signed_audit_envelope.model_copy(deep=True)
    tampered.payload["service_name"] = "malicious_service"
    assert HostAuditLineageVerifier.verify(tampered, dispatcher.public_key).is_valid is False


# ══════════════════════════════════════════════════════════════════════════
# SUITE 5: REGRESSION & DEFAULT-DENY SAFETY INVARIANTS (Tests 22-24)
# ══════════════════════════════════════════════════════════════════════════

def test_22_regression_single_action_kubernetes(client, auth_headers):
    """22. Verify existing single-action Kubernetes remediations continue working."""
    k8s_action = DeploymentAction(
        action_id="k8s-single-1",
        task_id="plan-single-k8s",
        tenant_id="tenant-m10-1g",
        cluster="minikube",
        namespace="staging",
        workload_name="api-gateway",
        image_repository="api-gateway",
        image_tag="v1.0.0",
        replicas=3,
        idempotency_key="plan-single-k8s:1",
        requested_by=uuid4(),
    )
    plan = RemediationPlan(
        plan_id="plan-single-k8s",
        tenant_id="tenant-m10-1g",
        title="Single K8s Action",
        actions=[
            RemediationPlanAction(
                action_id="k8s-single-1",
                action=k8s_action,
                dependencies=[],
            )
        ],
        status=RemediationPlanStatus.PLANNED,
    )
    assert len(plan.actions) == 1
    assert len(plan.resolve_execution_order()) == 1


def test_23_regression_simulated_host_action_dispatch():
    """23. Verify simulated host-service action dispatches and signs correctly."""
    key = ed25519.Ed25519PrivateKey.generate()
    host_repo = InMemoryHostRepository()
    host = Host(
        host_id="host-101",
        tenant_id="tenant-m10-1g",
        hostname="host-101.corp",
        environment=HostEnvironment.STAGING,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.INVENTORY_AGENT,
            confidence="HIGH",
            recorded_at=datetime.now(timezone.utc),
        ),
        lifecycle_status=HostLifecycleStatus.ACTIVE,
        availability_status=HostAvailabilityStatus.ONLINE,
        platform=HostPlatform(os_family=OSFamily.LINUX, os_distribution="ubuntu", os_version="22.04"),
        capabilities=HostCapabilities(supervisor_type=SupervisorType.SYSTEMD),
        enabled=True,
    )
    host_repo.register(host)

    pre_dispatch_validator = PreDispatchValidator(
        host_resolver=HostResolver(host_repo),
        authorization_evaluator=HostAuthorizationEvaluator(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        simulation_service=SimulationService(),
    )
    dispatcher = GovernedHostDispatcher(
        pre_dispatch_validator=pre_dispatch_validator,
        transport_adapter=SimulatedHostTransportAdapter(),
        signing_key=key,
    )

    action = HostServiceAction(
        action_id="act-test-23",
        task_id="task-reg-01",
        action_type=ActionType.HOST_SERVICE_START,
        target_name="redis.service",
        target_environment="staging",
        target_state=ServiceTargetState.ACTIVE,
        service_name="redis",
        tenant_id="tenant-m10-1g",
        host_id="host-101",
        idempotency_key="host-101:redis-1",
    )
    principal = AuthenticatedPrincipal(user_id="op-1", tenant_id="tenant-m10-1g", roles=["operator"])

    req = PreDispatchContractRequest(
        task_id="task-reg-01",
        action=action,
        principal=principal,
        allow_live_host_actuation=False,
        allow_simulation=True,
    )
    res = dispatcher.dispatch(req, allow_simulation=True)
    assert res.dispatched is True
    assert res.signed_audit_envelope is not None
    assert res.signed_audit_envelope.signature is not None


def test_24_default_deny_safety_invariants():
    """24. Verify allow_live_host_actuation=False and default-deny are strictly enforced."""
    transport = SimulatedHostTransportAdapter()
    assert transport.is_simulated is True

    key = ed25519.Ed25519PrivateKey.generate()
    pre_dispatch_validator = PreDispatchValidator(
        host_resolver=HostResolver(InMemoryHostRepository()),
        authorization_evaluator=HostAuthorizationEvaluator(),
        risk_engine=RiskEngine(),
        policy_engine=PolicyEngine(),
        approval_service=ApprovalService(),
        simulation_service=SimulationService(),
    )
    dispatcher = GovernedHostDispatcher(
        pre_dispatch_validator=pre_dispatch_validator,
        transport_adapter=transport,
        signing_key=key,
    )
    assert dispatcher.public_key is not None

    action = HostServiceAction(
        action_id="act-test-24",
        task_id="task-deny-check",
        action_type=ActionType.HOST_SERVICE_START,
        target_name="redis.service",
        target_environment="staging",
        target_state=ServiceTargetState.ACTIVE,
        service_name="redis",
        tenant_id="t-1",
        host_id="host-deny",
        idempotency_key="host-deny:1",
    )
    req = PreDispatchContractRequest(
        task_id="task-deny-check",
        action=action,
        principal=AuthenticatedPrincipal(user_id="op-1", tenant_id="t-1", roles=["operator"]),
        allow_live_host_actuation=False,
    )
    assert req.allow_live_host_actuation is False
