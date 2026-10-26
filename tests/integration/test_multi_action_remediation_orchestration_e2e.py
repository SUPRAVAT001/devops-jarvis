"""
End-to-End Integration Validation for Multi-Action Remediation Orchestration (M10.1F).

Validates the coordination of multi-action remediation plans combining
supported Kubernetes actions with governed simulated host service actions:

1. Successful multi-action Kubernetes and simulated-host remediation plan.
2. Correct dependency ordering.
3. Independent actions where existing contracts permit parallel execution.
4. Dependent-action blocking after prerequisite failure.
5. Partial completion followed by failure.
6. Missing or expired approval for a host action.
7. Tenant isolation across actions.
8. Protected-service rejection.
9. Risk or policy denial.
10. Simulated transport timeout.
11. Unknown execution outcome.
12. Action-level idempotency during plan retries.
13. Eligible rollback or compensation.
14. Compensation failure and recovery-required outcomes.
15. Correct parent-plan and child-action audit lineage.
16. Prevention of direct transport bypass.
17. Preservation of existing Kubernetes behavior.
18. Default-deny host and canary actuation.
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
from uuid import uuid4
import pytest
from cryptography.hazmat.primitives.asymmetric import ed25519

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
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.simulation import SimulationService
from jarvis.host.audit import HostAuditLineageVerifier, HostAuditVerificationStatus
from jarvis.host.authorization import HostAuthorizationEvaluator
from jarvis.host.dispatcher import GovernedHostDispatcher
from jarvis.host.pre_dispatch import PreDispatchValidator
from jarvis.host.repository import InMemoryHostRepository
from jarvis.host.resolver import HostResolver
from jarvis.host.transport import (
    HostTransportStatus,
    ObservedServiceState,
    SimulatedHostTransportAdapter,
)
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.remediation.service import RemediationService
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.repository import InMemoryTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


@pytest.fixture
def key_pair() -> tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey]:
    private_key = ed25519.Ed25519PrivateKey.generate()
    public_key = private_key.public_key()
    return private_key, public_key


@pytest.fixture
def host_repository() -> InMemoryHostRepository:
    repo = InMemoryHostRepository()

    prod_host = Host(
        host_id="prod-srv-01",
        tenant_id="tenant-acme",
        hostname="srv-prod-01.corp",
        platform=HostPlatform(
            os_family=OSFamily.LINUX,
            os_distribution="ubuntu",
            os_version="22.04",
        ),
        environment=HostEnvironment.PRODUCTION,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.CMDB,
            confidence="HIGH",
        ),
        lifecycle_status=HostLifecycleStatus.ACTIVE,
        availability_status=HostAvailabilityStatus.ONLINE,
        capabilities=HostCapabilities(
            supervisor_type=SupervisorType.SYSTEMD,
        ),
        enabled=True,
    )
    repo.register(prod_host)

    dev_host = Host(
        host_id="dev-srv-01",
        tenant_id="tenant-acme",
        hostname="srv-dev-01.corp",
        platform=HostPlatform(
            os_family=OSFamily.LINUX,
            os_distribution="ubuntu",
            os_version="22.04",
        ),
        environment=HostEnvironment.DEVELOPMENT,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.INVENTORY_AGENT,
            confidence="MEDIUM",
        ),
        lifecycle_status=HostLifecycleStatus.ACTIVE,
        availability_status=HostAvailabilityStatus.ONLINE,
        capabilities=HostCapabilities(
            supervisor_type=SupervisorType.SYSTEMD,
        ),
        enabled=True,
    )
    repo.register(dev_host)
    return repo


@pytest.fixture
def transport_adapter() -> SimulatedHostTransportAdapter:
    return SimulatedHostTransportAdapter()


@pytest.fixture
def orchestration_fixture(
    key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    host_repository: InMemoryHostRepository,
    transport_adapter: SimulatedHostTransportAdapter,
):
    private_key, public_key = key_pair
    host_resolver = HostResolver(host_repository)
    auth_evaluator = HostAuthorizationEvaluator()
    risk_engine = RiskEngine()
    policy_engine = PolicyEngine()
    approval_service = ApprovalService()
    simulation_service = SimulationService()
    task_repository = InMemoryTaskRepository()
    idempotency_store = InMemoryIdempotencyStore()

    pre_dispatch_validator = PreDispatchValidator(
        host_resolver=host_resolver,
        authorization_evaluator=auth_evaluator,
        risk_engine=risk_engine,
        policy_engine=policy_engine,
        approval_service=approval_service,
        simulation_service=simulation_service,
    )

    host_dispatcher = GovernedHostDispatcher(
        pre_dispatch_validator=pre_dispatch_validator,
        transport_adapter=transport_adapter,
        signing_key=private_key,
        public_key_id="key-2026-ops",
    )

    k8s_executor = MagicMock()
    k8s_executor.execute.return_value = ExecutionResult(
        task_id="k8s-task-01",
        action_id="k8s-action-01",
        tenant_id="tenant-acme",
        status=ExecutionStatus.SUCCEEDED,
        message="Kubernetes deployment updated successfully.",
        is_simulated=False,
    )

    execution_controller = ExecutionController(
        k8s_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repository,
        host_dispatcher=host_dispatcher,
        allow_simulated_host_execution=True,
    )

    task_state_machine = TaskStateMachine(task_repository)

    service = M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=risk_engine,
        policy_engine=policy_engine,
        approval_service=approval_service,
        execution_controller=execution_controller,
        task_state_machine=task_state_machine,
        simulation_service=simulation_service,
    )

    return {
        "service": service,
        "k8s_executor": k8s_executor,
        "host_dispatcher": host_dispatcher,
        "transport_adapter": transport_adapter,
        "approval_service": approval_service,
        "public_key": public_key,
        "task_repository": task_repository,
        "idempotency_store": idempotency_store,
    }


def make_operator_principal() -> AuthenticatedPrincipal:
    return AuthenticatedPrincipal(
        user_id="user-ops-01",
        tenant_id="tenant-acme",
        roles=["operator"],
    )


# ---------------------------------------------------------------------------
# 1. Successful multi-action Kubernetes and simulated-host remediation plan
# ---------------------------------------------------------------------------
def test_multi_action_successful_k8s_and_simulated_host_plan(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()

    k8s_action = DeploymentAction(
        action_id="act-k8s-01",
        task_id="plan-001",
        tenant_id="tenant-acme",
        cluster="minikube",
        namespace="development",
        workload_name="payment-service",
        image_repository="payment-service",
        image_tag="v1.0.0",
        replicas=2,
        idempotency_key="plan-1:k8s-01",
        requested_by=uuid4(),
    )

    host_action = HostServiceAction(
        action_id="act-host-01",
        task_id="plan-001",
        action_type=ActionType.HOST_SERVICE_RESTART,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="plan-1:host-01",
    )

    plan = RemediationPlan(
        plan_id="plan-001",
        tenant_id="tenant-acme",
        title="Deploy API Gateway and Restart Backend Worker",
        actions=[
            RemediationPlanAction(
                action_id="act-k8s-01",
                action=k8s_action,
                principal=principal,
            ),
            RemediationPlanAction(
                action_id="act-host-01",
                action=host_action,
                dependencies=["act-k8s-01"],
                principal=principal,
            ),
        ],
    )

    result = service.execute_remediation_plan(plan)

    assert result.status == RemediationPlanStatus.COMPLETED
    assert len(result.completed_actions) == 2
    assert "act-k8s-01" in result.completed_actions
    assert "act-host-01" in result.completed_actions
    assert len(result.failed_actions) == 0
    assert len(result.blocked_actions) == 0
    assert "act-host-01" in result.signed_audit_envelopes


# ---------------------------------------------------------------------------
# 2. Correct dependency ordering
# ---------------------------------------------------------------------------
def test_multi_action_correct_dependency_ordering(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()
    execution_order = []

    orig_execute = service._execution_controller.execute

    def tracking_execute(req, **kwargs):
        execution_order.append(getattr(req.action, "action_id", None))
        return orig_execute(req, **kwargs)

    service._execution_controller.execute = tracking_execute

    act1 = HostServiceAction(
        action_id="step-1-start",
        task_id="plan-order",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="cache-service",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="dep-test:1",
    )
    act2 = HostServiceAction(
        action_id="step-2-start",
        task_id="plan-order",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="dep-test:2",
    )

    plan = RemediationPlan(
        plan_id="plan-order",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="step-2-start", action=act2, dependencies=["step-1-start"], principal=principal),
            RemediationPlanAction(action_id="step-1-start", action=act1, dependencies=[], principal=principal),
        ],
    )

    result = service.execute_remediation_plan(plan)
    assert result.status == RemediationPlanStatus.COMPLETED
    assert execution_order == ["step-1-start", "step-2-start"]


# ---------------------------------------------------------------------------
# 3. Independent actions where existing contracts permit parallel execution
# ---------------------------------------------------------------------------
def test_multi_action_independent_actions_execution(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()

    act_a = HostServiceAction(
        action_id="indep-a",
        task_id="plan-independent",
        action_type=ActionType.HOST_SERVICE_STATUS,
        tenant_id="tenant-acme",
        host_id="prod-srv-01",
        service_name="api-worker",
        idempotency_key="indep:a",
    )
    act_b = HostServiceAction(
        action_id="indep-b",
        task_id="plan-independent",
        action_type=ActionType.HOST_SERVICE_STATUS,
        tenant_id="tenant-acme",
        host_id="prod-srv-01",
        service_name="payment-service",
        idempotency_key="indep:b",
    )

    plan = RemediationPlan(
        plan_id="plan-independent",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="indep-a", action=act_a, principal=principal),
            RemediationPlanAction(action_id="indep-b", action=act_b, principal=principal),
        ],
    )

    waves = plan.resolve_execution_order()
    assert len(waves) == 1
    assert len(waves[0]) == 2

    result = service.execute_remediation_plan(plan)
    assert result.status == RemediationPlanStatus.COMPLETED
    assert len(result.completed_actions) == 2


# ---------------------------------------------------------------------------
# 4. Dependent-action blocking after prerequisite failure
# ---------------------------------------------------------------------------
def test_multi_action_dependent_action_blocking_after_prerequisite_failure(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()
    adapter = orchestration_fixture["transport_adapter"]
    adapter.inject_failure("root-action")

    act1 = HostServiceAction(
        action_id="root-action",
        task_id="plan-blocking",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="prod-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="block-test:1",
    )
    act2 = HostServiceAction(
        action_id="dependent-action",
        task_id="plan-blocking",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="prod-srv-01",
        service_name="payment-service",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="block-test:2",
    )

    plan = RemediationPlan(
        plan_id="plan-blocking",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="root-action", action=act1, principal=principal),
            RemediationPlanAction(action_id="dependent-action", action=act2, dependencies=["root-action"], principal=principal),
        ],
    )

    result = service.execute_remediation_plan(plan)
    assert result.status == RemediationPlanStatus.FAILED
    assert "root-action" in result.failed_actions
    assert "dependent-action" in result.blocked_actions
    assert plan.actions[1].status == PlanActionStatus.BLOCKED


# ---------------------------------------------------------------------------
# 5. Partial completion followed by failure
# ---------------------------------------------------------------------------
def test_multi_action_partial_completion_followed_by_failure(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()
    adapter = orchestration_fixture["transport_adapter"]
    adapter.inject_failure("second-fails")

    act1 = HostServiceAction(
        action_id="first-succeeds",
        task_id="plan-partial",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="cache-service",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="partial-test:1",
    )
    act2 = HostServiceAction(
        action_id="second-fails",
        task_id="plan-partial",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="partial-test:2",
    )

    plan = RemediationPlan(
        plan_id="plan-partial",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="first-succeeds", action=act1, principal=principal),
            RemediationPlanAction(action_id="second-fails", action=act2, dependencies=["first-succeeds"], principal=principal),
        ],
    )

    # Disable auto-compensation to inspect PARTIALLY_COMPLETED outcome
    result = service.execute_remediation_plan(plan, auto_compensate_on_failure=False)
    assert result.status == RemediationPlanStatus.PARTIALLY_COMPLETED
    assert "first-succeeds" in result.completed_actions
    assert "second-fails" in result.failed_actions


# ---------------------------------------------------------------------------
# 6. Missing or expired approval for a host action
# ---------------------------------------------------------------------------
def test_multi_action_missing_or_expired_approval_for_host_action(orchestration_fixture):
    service = orchestration_fixture["service"]
    approval_svc = orchestration_fixture["approval_service"]
    principal = make_operator_principal()

    act = HostServiceAction(
        action_id="approval-act",
        task_id="plan-no-approval-id",
        action_type=ActionType.HOST_SERVICE_STOP,
        tenant_id="tenant-acme",
        host_id="prod-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.INACTIVE,
        idempotency_key="appr-test:1",
    )

    # Case A: requires approval but approval_id is None -> AWAITING_APPROVAL
    plan_no_id = RemediationPlan(
        plan_id="plan-no-approval-id",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="approval-act", action=act, requires_approval=True, approval_id=None, principal=principal),
        ],
    )
    res_no_id = service.execute_remediation_plan(plan_no_id)
    assert res_no_id.status == RemediationPlanStatus.AWAITING_APPROVAL

    # Case B: approval expired
    expired_appr = approval_svc.create_request(
        task_id="task-expired",
        action_id="approval-act-exp",
        tenant_id="tenant-acme",
        requester_id="operator",
        reason="Test expired approval",
    )
    expired_appr.status = ApprovalStatus.APPROVED
    expired_appr.expires_at = datetime.now(timezone.utc) - timedelta(minutes=10)

    act_exp = HostServiceAction(
        action_id="approval-act-exp",
        task_id="plan-expired-appr",
        action_type=ActionType.HOST_SERVICE_STOP,
        tenant_id="tenant-acme",
        host_id="prod-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.INACTIVE,
        idempotency_key="appr-test:2",
    )

    plan_expired = RemediationPlan(
        plan_id="plan-expired-appr",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="approval-act-exp", action=act_exp, requires_approval=True, approval_id=expired_appr.approval_id, principal=principal),
        ],
    )
    res_expired = service.execute_remediation_plan(plan_expired)
    assert res_expired.status == RemediationPlanStatus.AWAITING_APPROVAL


# ---------------------------------------------------------------------------
# 7. Tenant isolation across actions
# ---------------------------------------------------------------------------
def test_multi_action_tenant_isolation_across_actions(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()

    host_action = HostServiceAction(
        action_id="cross-tenant-act",
        task_id="plan-cross-tenant",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-attacker",  # Mismatch against plan tenant-acme
        host_id="prod-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="cross-tenant:1",
    )

    plan = RemediationPlan(
        plan_id="plan-cross-tenant",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="cross-tenant-act", action=host_action, principal=principal),
        ],
    )

    result = service.execute_remediation_plan(plan)
    assert result.status == RemediationPlanStatus.FAILED
    assert "Tenant isolation violation" in result.message


# ---------------------------------------------------------------------------
# 8. Protected-service rejection
# ---------------------------------------------------------------------------
def test_multi_action_protected_service_rejection(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()

    protected_act = HostServiceAction(
        action_id="act-protected",
        task_id="plan-protected",
        action_type=ActionType.HOST_SERVICE_STOP,
        tenant_id="tenant-acme",
        host_id="prod-srv-01",
        service_name="sshd",  # Protected system service
        target_state=ServiceTargetState.INACTIVE,
        idempotency_key="protected:1",
    )

    dependent_act = HostServiceAction(
        action_id="act-dependent",
        task_id="plan-protected",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="prod-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="protected:2",
    )

    plan = RemediationPlan(
        plan_id="plan-protected",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="act-protected", action=protected_act, principal=principal),
            RemediationPlanAction(action_id="act-dependent", action=dependent_act, dependencies=["act-protected"], principal=principal),
        ],
    )

    result = service.execute_remediation_plan(plan)
    assert result.status == RemediationPlanStatus.FAILED
    assert "act-protected" in result.failed_actions
    assert "act-dependent" in result.blocked_actions


# ---------------------------------------------------------------------------
# 9. Risk or policy denial
# ---------------------------------------------------------------------------
def test_multi_action_risk_or_policy_denial(orchestration_fixture):
    service = orchestration_fixture["service"]
    viewer_principal = AuthenticatedPrincipal(
        user_id="user-viewer",
        tenant_id="tenant-acme",
        roles=["viewer"],
    )

    act = HostServiceAction(
        action_id="act-denied",
        task_id="plan-policy-denial",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="prod-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="denial:1",
    )

    plan = RemediationPlan(
        plan_id="plan-policy-denial",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="act-denied", action=act, principal=viewer_principal),
        ],
    )

    result = service.execute_remediation_plan(plan)
    assert result.status == RemediationPlanStatus.FAILED
    assert "act-denied" in result.failed_actions
    assert "Pre-dispatch governance checks failed" in plan.actions[0].error


# ---------------------------------------------------------------------------
# 10. Simulated transport timeout
# ---------------------------------------------------------------------------
def test_multi_action_simulated_transport_timeout(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()
    adapter = orchestration_fixture["transport_adapter"]
    adapter.inject_timeout("act-timeout")

    act = HostServiceAction(
        action_id="act-timeout",
        task_id="plan-timeout",
        action_type=ActionType.HOST_SERVICE_RESTART,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="timeout:1",
    )

    plan = RemediationPlan(
        plan_id="plan-timeout",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="act-timeout", action=act, principal=principal),
        ],
    )

    result = service.execute_remediation_plan(plan)
    assert result.status == RemediationPlanStatus.FAILED
    assert "act-timeout" in result.failed_actions
    res = result.execution_results["act-timeout"]
    assert res.timed_out is True


# ---------------------------------------------------------------------------
# 11. Unknown execution outcome
# ---------------------------------------------------------------------------
def test_multi_action_unknown_execution_outcome(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()
    adapter = orchestration_fixture["transport_adapter"]
    adapter.inject_unknown("act-unknown")

    act1 = HostServiceAction(
        action_id="act-unknown",
        task_id="plan-unknown",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="unknown:1",
    )
    act2 = HostServiceAction(
        action_id="act-blocked",
        task_id="plan-unknown",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="payment-service",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="unknown:2",
    )

    plan = RemediationPlan(
        plan_id="plan-unknown",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="act-unknown", action=act1, principal=principal),
            RemediationPlanAction(action_id="act-blocked", action=act2, dependencies=["act-unknown"], principal=principal),
        ],
    )

    result = service.execute_remediation_plan(plan)
    assert result.status == RemediationPlanStatus.FAILED
    assert "act-unknown" in result.failed_actions
    assert "act-blocked" in result.blocked_actions


# ---------------------------------------------------------------------------
# 12. Action-level idempotency during plan retries
# ---------------------------------------------------------------------------
def test_multi_action_idempotency_during_plan_retries(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()
    adapter = orchestration_fixture["transport_adapter"]

    act = HostServiceAction(
        action_id="act-idemp",
        task_id="plan-run-1",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="idemp-key-shared",
    )

    plan1 = RemediationPlan(
        plan_id="plan-run-1",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="act-idemp", action=act, principal=principal),
        ],
    )

    res1 = service.execute_remediation_plan(plan1)
    assert res1.status == RemediationPlanStatus.COMPLETED

    # Inject failure to verify that idempotency cache prevents transport invocation
    adapter.inject_failure("act-idemp")

    plan2 = RemediationPlan(
        plan_id="plan-run-2",
        tenant_id="tenant-acme",
        task_id="plan-run-1",  # Same task / key scope
        actions=[
            RemediationPlanAction(action_id="act-idemp", action=act, principal=principal),
        ],
    )

    res2 = service.execute_remediation_plan(plan2)
    assert res2.status == RemediationPlanStatus.COMPLETED
    assert res2.execution_results["act-idemp"].status == ExecutionStatus.SUCCEEDED


# ---------------------------------------------------------------------------
# 13. Eligible rollback or compensation
# ---------------------------------------------------------------------------
def test_multi_action_eligible_rollback_or_compensation(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()
    adapter = orchestration_fixture["transport_adapter"]
    adapter.inject_failure("act-failing")

    forward_act = HostServiceAction(
        action_id="act-fwd",
        task_id="plan-compensation",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="comp:1",
    )

    comp_act = HostRollbackAction(
        action_id="act-comp",
        task_id="plan-compensation",
        action_type=ActionType.HOST_SERVICE_ROLLBACK,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="api-worker",
        original_action_id="act-fwd",
        original_action_type=ActionType.HOST_SERVICE_START,
        prior_state=ServiceTargetState.ACTIVE,
        target_state=ServiceTargetState.INACTIVE,
        idempotency_key="comp:rollback:1",
    )

    failing_act = HostServiceAction(
        action_id="act-failing",
        task_id="plan-compensation",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="payment-service",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="comp:2",
    )

    plan = RemediationPlan(
        plan_id="plan-compensation",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(
                action_id="act-fwd",
                action=forward_act,
                compensating_action=comp_act,
                principal=principal,
            ),
            RemediationPlanAction(
                action_id="act-failing",
                action=failing_act,
                dependencies=["act-fwd"],
                principal=principal,
            ),
        ],
    )

    result = service.execute_remediation_plan(plan, auto_compensate_on_failure=True)
    assert "act-fwd" in result.compensated_actions
    assert plan.actions[0].status == PlanActionStatus.COMPENSATED
    assert plan.actions[1].status == PlanActionStatus.FAILED


# ---------------------------------------------------------------------------
# 14. Compensation failure and recovery-required outcomes
# ---------------------------------------------------------------------------
def test_multi_action_compensation_failure_recovery_required(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()
    adapter = orchestration_fixture["transport_adapter"]
    adapter.inject_failure("act-failing-2")
    adapter.inject_failure("act-comp-2")

    forward_act = HostServiceAction(
        action_id="act-fwd-2",
        task_id="plan-comp-failed",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="comp-fail:1",
    )

    comp_act = HostRollbackAction(
        action_id="act-comp-2",
        task_id="plan-comp-failed",
        action_type=ActionType.HOST_SERVICE_ROLLBACK,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="api-worker",
        original_action_id="act-fwd-2",
        original_action_type=ActionType.HOST_SERVICE_START,
        prior_state=ServiceTargetState.ACTIVE,
        target_state=ServiceTargetState.INACTIVE,
        idempotency_key="comp-fail:rollback:1",
    )

    failing_act = HostServiceAction(
        action_id="act-failing-2",
        task_id="plan-comp-failed",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="payment-service",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="comp-fail:2",
    )

    plan = RemediationPlan(
        plan_id="plan-comp-failed",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(
                action_id="act-fwd-2",
                action=forward_act,
                compensating_action=comp_act,
                principal=principal,
            ),
            RemediationPlanAction(
                action_id="act-failing-2",
                action=failing_act,
                dependencies=["act-fwd-2"],
                principal=principal,
            ),
        ],
    )

    result = service.execute_remediation_plan(plan, auto_compensate_on_failure=True)
    assert result.status == RemediationPlanStatus.RECOVERY_REQUIRED
    assert plan.actions[0].status == PlanActionStatus.COMPENSATION_FAILED


# ---------------------------------------------------------------------------
# 15. Correct parent-plan and child-action audit lineage
# ---------------------------------------------------------------------------
def test_multi_action_parent_plan_and_child_action_audit_lineage(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()
    public_key = orchestration_fixture["public_key"]

    act = HostServiceAction(
        action_id="act-lineage",
        task_id="task-parent-01",
        action_type=ActionType.HOST_SERVICE_STATUS,
        tenant_id="tenant-acme",
        host_id="prod-srv-01",
        service_name="api-worker",
        idempotency_key="lineage:1",
    )

    plan = RemediationPlan(
        plan_id="plan-lineage-01",
        tenant_id="tenant-acme",
        task_id="task-parent-01",
        actions=[
            RemediationPlanAction(action_id="act-lineage", action=act, principal=principal),
        ],
    )

    result = service.execute_remediation_plan(plan)
    assert result.status == RemediationPlanStatus.COMPLETED
    assert "act-lineage" in result.signed_audit_envelopes

    envelope = result.signed_audit_envelopes["act-lineage"]
    verification = HostAuditLineageVerifier.verify(envelope, public_key)
    assert verification.status == HostAuditVerificationStatus.VALID
    assert verification.is_valid is True
    assert envelope.payload["task_id"] == "task-parent-01"


# ---------------------------------------------------------------------------
# 16. Prevention of direct transport bypass
# ---------------------------------------------------------------------------
def test_multi_action_prevention_of_direct_transport_bypass(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()
    transport = orchestration_fixture["transport_adapter"]

    # Wrap transport.execute to verify callers
    orig_transport_exec = transport.execute
    transport_call_stack = []

    def wrapped_transport_exec(req):
        import inspect
        caller_frame = inspect.currentframe().f_back
        caller_name = caller_frame.f_code.co_name
        caller_module = caller_frame.f_globals.get("__name__", "")
        transport_call_stack.append((caller_module, caller_name))
        return orig_transport_exec(req)

    transport.execute = wrapped_transport_exec

    act = HostServiceAction(
        action_id="act-bypass-check",
        task_id="plan-bypass",
        action_type=ActionType.HOST_SERVICE_STATUS,
        tenant_id="tenant-acme",
        host_id="prod-srv-01",
        service_name="api-worker",
        idempotency_key="bypass:1",
    )

    plan = RemediationPlan(
        plan_id="plan-bypass",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="act-bypass-check", action=act, principal=principal),
        ],
    )

    result = service.execute_remediation_plan(plan)
    assert result.status == RemediationPlanStatus.COMPLETED

    # Verify transport was called ONLY from GovernedHostDispatcher, never from OrchestrationService
    for module, func in transport_call_stack:
        assert "orchestration" not in module.lower()
        assert module.startswith("jarvis.host.dispatcher")


# ---------------------------------------------------------------------------
# 17. Preservation of existing Kubernetes behavior
# ---------------------------------------------------------------------------
def test_multi_action_preservation_of_existing_kubernetes_behavior(orchestration_fixture):
    service = orchestration_fixture["service"]
    intent = IntentSchema(
        request_id="req-m1-compat",
        tenant_id="tenant-acme",
        user_id="user-01",
        action="deploy",
        service="payment-service",
        environment="development",
        version="v1.0.0",
        replicas=1,
    )

    result = service.process(intent)
    assert result.execution is not None
    assert result.execution.status == ExecutionStatus.SUCCEEDED
    assert result.execution_step is not None


# ---------------------------------------------------------------------------
# 18. Default-deny host and canary actuation
# ---------------------------------------------------------------------------
def test_multi_action_default_deny_host_and_canary_actuation(orchestration_fixture):
    service = orchestration_fixture["service"]
    principal = make_operator_principal()

    # Disable simulated host execution to test default-deny live actuation gate
    service._execution_controller._allow_simulated_host_execution = False

    act = HostServiceAction(
        action_id="act-deny-gate",
        task_id="plan-default-deny",
        action_type=ActionType.HOST_SERVICE_START,
        tenant_id="tenant-acme",
        host_id="dev-srv-01",
        service_name="api-worker",
        target_state=ServiceTargetState.ACTIVE,
        idempotency_key="gate:1",
    )

    plan = RemediationPlan(
        plan_id="plan-default-deny",
        tenant_id="tenant-acme",
        actions=[
            RemediationPlanAction(action_id="act-deny-gate", action=act, principal=principal),
        ],
    )

    result = service.execute_remediation_plan(plan)
    assert result.status == RemediationPlanStatus.FAILED
    assert "act-deny-gate" in result.failed_actions
    assert (
        "allow_live_host_actuation" in plan.actions[0].error
        or "default-deny" in plan.actions[0].error.lower()
    )
