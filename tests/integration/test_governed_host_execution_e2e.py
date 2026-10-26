"""
End-to-End Integration Validation for Governed Host Execution Pipeline (M10.1E).

Validates:
1. Complete host service lifecycle: START followed by STATUS, STOP followed by STATUS.
2. Valid rollback compensation for START (target: INACTIVE) and STOP (target: ACTIVE).
3. Non-reversibility of RESTART actions.
4. Protected-service mutation rejection (e.g. sshd).
5. Unauthorized principal rejection (e.g. viewer role).
6. Cross-tenant target rejection.
7. Unknown and stale host rejection.
8. Missing and expired approval rejection.
9. Risk and policy denial.
10. Disabled actuation gate enforcement (default-deny).
11. Transport timeout, transport failure, unknown outcome, and state divergence handling.
12. Cryptographically signed audit lineage generation and public-key verification.
13. Audit payload tampering rejection.
14. Host-aware idempotency caching.
15. Existing Kubernetes action execution contracts remain unaffected.
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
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
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.idempotency import InMemoryIdempotencyStore
from jarvis.execution.simulation import SimulationService
from jarvis.host.audit import HostAuditLineageVerifier, HostAuditVerificationStatus
from jarvis.host.dispatcher import GovernedHostDispatcher
from jarvis.host.pre_dispatch import (
    PreDispatchContractRequest,
    PreDispatchValidator,
)
from jarvis.host.repository import InMemoryHostRepository
from jarvis.host.resolver import HostResolver
from jarvis.host.transport import (
    HostTransportStatus,
    ObservedServiceState,
    SimulatedHostTransportAdapter,
)
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.repository import InMemoryTaskRepository


@pytest.fixture
def key_pair() -> tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey]:
    private_key = ed25519.Ed25519PrivateKey.generate()
    public_key = private_key.public_key()
    return private_key, public_key


@pytest.fixture
def host_repository() -> InMemoryHostRepository:
    repo = InMemoryHostRepository()

    # 1. Authoritative production host (tenant-acme)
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

    # 2. Authoritative development host (tenant-acme)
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

    # 3. Stale host (updated 2 days ago)
    stale_host = Host(
        host_id="stale-srv-01",
        tenant_id="tenant-acme",
        hostname="srv-stale-01.corp",
        platform=HostPlatform(os_family=OSFamily.LINUX),
        environment=HostEnvironment.PRODUCTION,
        lifecycle_status=HostLifecycleStatus.ACTIVE,
        availability_status=HostAvailabilityStatus.ONLINE,
        stale_threshold_seconds=86400,
        enabled=True,
    )
    reg_stale = repo.register(stale_host)
    repo._hosts[(reg_stale.tenant_id, reg_stale.host_id)] = reg_stale.model_copy(
        update={"updated_at": datetime.now(timezone.utc) - timedelta(hours=48)}
    )

    # 4. Cross-tenant host (tenant-other)
    other_host = Host(
        host_id="other-srv-01",
        tenant_id="tenant-other",
        hostname="srv-other-01.corp",
        platform=HostPlatform(os_family=OSFamily.LINUX),
        environment=HostEnvironment.PRODUCTION,
        lifecycle_status=HostLifecycleStatus.ACTIVE,
        availability_status=HostAvailabilityStatus.ONLINE,
        enabled=True,
    )
    repo.register(other_host)

    return repo


@pytest.fixture
def transport_adapter() -> SimulatedHostTransportAdapter:
    return SimulatedHostTransportAdapter()


@pytest.fixture
def governance_stack(
    host_repository: InMemoryHostRepository,
    transport_adapter: SimulatedHostTransportAdapter,
    key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
):
    private_key, public_key = key_pair
    resolver = HostResolver(host_repository)
    risk_engine = RiskEngine()
    policy_engine = PolicyEngine()
    approval_service = ApprovalService()
    simulation_service = SimulationService()

    pre_dispatch_validator = PreDispatchValidator(
        host_resolver=resolver,
        risk_engine=risk_engine,
        policy_engine=policy_engine,
        approval_service=approval_service,
        simulation_service=simulation_service,
    )

    dispatcher = GovernedHostDispatcher(
        pre_dispatch_validator=pre_dispatch_validator,
        transport_adapter=transport_adapter,
        signing_key=private_key,
        public_key_id="m10e-governed-key",
    )

    task_repo = InMemoryTaskRepository()
    idempotency_store = InMemoryIdempotencyStore()
    fake_k8s_executor = MagicMock()

    controller = ExecutionController(
        executor=fake_k8s_executor,
        idempotency_store=idempotency_store,
        task_repository=task_repo,
        host_dispatcher=dispatcher,
        allow_simulated_host_execution=True,
    )

    return {
        "controller": controller,
        "dispatcher": dispatcher,
        "validator": pre_dispatch_validator,
        "transport": transport_adapter,
        "approval_service": approval_service,
        "task_repo": task_repo,
        "idempotency_store": idempotency_store,
        "k8s_executor": fake_k8s_executor,
        "private_key": private_key,
        "public_key": public_key,
    }


def _setup_task(task_repo: InMemoryTaskRepository, task_id="task-01", tenant_id="tenant-acme", state=TaskState.EXECUTING) -> Task:
    task = Task(
        task_id=task_id,
        tenant_id=tenant_id,
        user_id="operator-dave",
        intent="governed host execution e2e",
        state=state,
    )
    task_repo.create(task)
    return task


def _make_operator(tenant_id="tenant-acme") -> AuthenticatedPrincipal:
    return AuthenticatedPrincipal(
        user_id="operator-dave",
        tenant_id=tenant_id,
        roles=["operator"],
    )


def _make_viewer(tenant_id="tenant-acme") -> AuthenticatedPrincipal:
    return AuthenticatedPrincipal(
        user_id="viewer-alice",
        tenant_id=tenant_id,
        roles=["viewer"],
    )


def _make_policy(decision=PolicyDecisionType.ALLOW, policy="governance-policy", reasons=None) -> PolicyDecision:
    return PolicyDecision(
        decision=decision,
        policy=policy,
        reasons=reasons or ["Policy allows operation."],
    )


class TestGovernedHostExecutionE2E:
    """End-to-end integration tests for the governed host execution pipeline."""

    def test_e2e_start_followed_by_status(self, governance_stack):
        """Lifecycle: START transitions service to active, followed by STATUS query."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        approval_service = governance_stack["approval_service"]
        transport = governance_stack["transport"]
        public_key = governance_stack["public_key"]

        _setup_task(task_repo, "task-lifecycle-01")
        operator = _make_operator()

        # 1. Execute START on production nginx
        start_action = HostServiceAction(
            action_id="act-start-01",
            task_id="task-lifecycle-01",
            idempotency_key="idemp-start-01",
            action_type=ActionType.HOST_SERVICE_START,
            host_id="prod-srv-01",
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id="tenant-acme",
        )

        appr = approval_service.create_request(
            task_id=start_action.task_id,
            action_id=start_action.action_id,
            tenant_id="tenant-acme",
            requester_id=operator.user_id,
            reason="Start nginx for production traffic",
        )
        approved = approval_service.approve(
            approval_id=appr.approval_id,
            approver_id="manager-bob",
            comment="OK",
            tenant_id="tenant-acme",
        )

        start_req = ExecutionRequest(
            task_id="task-lifecycle-01",
            tenant_id="tenant-acme",
            action=start_action,
            policy_decision=_make_policy(
                decision=PolicyDecisionType.REQUIRE_APPROVAL,
                policy="production-host-governance",
                reasons=["Production mutation mandates approval."],
            ),
            principal=operator,
            approval_id=approved.approval_id,
        )

        start_res = controller.execute(start_req, approval=approved, principal=operator)

        assert start_res.status == ExecutionStatus.SUCCEEDED
        assert start_res.observed_state == "active"
        assert start_res.is_simulated is True
        assert "[SIMULATED]" in start_res.message
        assert start_res.signed_audit_envelope is not None

        # Verify audit cryptographic signature
        ver = HostAuditLineageVerifier.verify(
            envelope=start_res.signed_audit_envelope,
            trusted_public_key=public_key,
            expected_key_id="m10e-governed-key",
        )
        assert ver.is_valid is True
        assert ver.status == HostAuditVerificationStatus.VALID
        assert start_res.signed_audit_envelope.payload["execution_outcome"]["status"] == "COMPLETED"
        assert start_res.signed_audit_envelope.payload["execution_outcome"]["is_simulated"] is True

        # 2. Execute STATUS query on the same service
        status_action = HostServiceAction(
            action_id="act-status-01",
            task_id="task-lifecycle-01",
            idempotency_key="idemp-status-01",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="prod-srv-01",
            service_name="nginx",
            tenant_id="tenant-acme",
        )
        status_req = ExecutionRequest(
            task_id="task-lifecycle-01",
            tenant_id="tenant-acme",
            action=status_action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        status_res = controller.execute(status_req, principal=operator)

        assert status_res.status == ExecutionStatus.SUCCEEDED
        assert status_res.observed_state == "active"
        assert status_res.is_simulated is True
        assert len(transport.invocation_log) == 2

    def test_e2e_stop_followed_by_status(self, governance_stack):
        """Lifecycle: STOP transitions service to inactive, followed by STATUS query observing inactive."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        approval_service = governance_stack["approval_service"]
        transport = governance_stack["transport"]

        _setup_task(task_repo, "task-lifecycle-02")
        operator = _make_operator()

        # 1. Execute STOP on production nginx
        stop_action = HostServiceAction(
            action_id="act-stop-01",
            task_id="task-lifecycle-02",
            idempotency_key="idemp-stop-01",
            action_type=ActionType.HOST_SERVICE_STOP,
            host_id="prod-srv-01",
            service_name="nginx",
            target_state=ServiceTargetState.INACTIVE,
            tenant_id="tenant-acme",
        )

        appr = approval_service.create_request(
            task_id=stop_action.task_id,
            action_id=stop_action.action_id,
            tenant_id="tenant-acme",
            requester_id=operator.user_id,
            reason="Stop nginx for maintenance",
        )
        approved = approval_service.approve(
            approval_id=appr.approval_id,
            approver_id="manager-bob",
            comment="Approved",
            tenant_id="tenant-acme",
        )

        stop_req = ExecutionRequest(
            task_id="task-lifecycle-02",
            tenant_id="tenant-acme",
            action=stop_action,
            policy_decision=_make_policy(
                decision=PolicyDecisionType.REQUIRE_APPROVAL,
                policy="production",
                reasons=["Production stop mandates approval."],
            ),
            principal=operator,
            approval_id=approved.approval_id,
        )

        stop_res = controller.execute(stop_req, approval=approved, principal=operator)

        assert stop_res.status == ExecutionStatus.SUCCEEDED
        assert stop_res.observed_state == "inactive"
        assert stop_res.is_simulated is True

        # 2. Execute STATUS query -> observes inactive
        status_action = HostServiceAction(
            action_id="act-status-02",
            task_id="task-lifecycle-02",
            idempotency_key="idemp-status-02",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="prod-srv-01",
            service_name="nginx",
            tenant_id="tenant-acme",
        )
        status_req = ExecutionRequest(
            task_id="task-lifecycle-02",
            tenant_id="tenant-acme",
            action=status_action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        status_res = controller.execute(status_req, principal=operator)

        assert status_res.status == ExecutionStatus.SUCCEEDED
        assert status_res.observed_state == "inactive"

    def test_e2e_valid_rollback_compensation_for_start(self, governance_stack):
        """Rollback compensation for START (target: INACTIVE) restores inactive steady-state."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        operator = _make_operator()

        # Task in ROLLING_BACK state
        _setup_task(task_repo, "task-rb-01", state=TaskState.ROLLING_BACK)

        rollback_action = HostRollbackAction(
            action_id="act-rb-start-01",
            task_id="task-rb-01",
            idempotency_key="idemp-rb-start-01",
            action_type=ActionType.HOST_SERVICE_ROLLBACK,
            original_action_id="act-fwd-start-01",
            original_action_type=ActionType.HOST_SERVICE_START,
            host_id="dev-srv-01",
            service_name="payment-processor",
            prior_state=ServiceTargetState.ACTIVE,
            target_state=ServiceTargetState.INACTIVE,
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-rb-01",
            tenant_id="tenant-acme",
            action=rollback_action,
            policy_decision=_make_policy(policy="rollback-safe"),
            principal=operator,
        )

        res = controller.execute(req, principal=operator)

        assert res.status == ExecutionStatus.SUCCEEDED
        assert res.observed_state == "inactive"
        assert res.is_simulated is True
        assert res.signed_audit_envelope is not None

        # Subsequent status query confirms inactive
        _setup_task(task_repo, "task-status-inspect", state=TaskState.EXECUTING)
        status_action = HostServiceAction(
            action_id="act-status-rb-01",
            task_id="task-status-inspect",
            idempotency_key="idemp-status-rb-01",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="dev-srv-01",
            service_name="payment-processor",
            tenant_id="tenant-acme",
        )
        status_req = ExecutionRequest(
            task_id="task-status-inspect",
            tenant_id="tenant-acme",
            action=status_action,
            policy_decision=_make_policy(),
            principal=operator,
        )
        status_res = controller.execute(status_req, principal=operator)
        assert status_res.observed_state == "inactive"

    def test_e2e_valid_rollback_compensation_for_stop(self, governance_stack):
        """Rollback compensation for STOP (target: ACTIVE) restores active steady-state."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        operator = _make_operator()

        _setup_task(task_repo, "task-rb-02", state=TaskState.ROLLING_BACK)

        rollback_action = HostRollbackAction(
            action_id="act-rb-stop-01",
            task_id="task-rb-02",
            idempotency_key="idemp-rb-stop-01",
            action_type=ActionType.HOST_SERVICE_ROLLBACK,
            original_action_id="act-fwd-stop-01",
            original_action_type=ActionType.HOST_SERVICE_STOP,
            host_id="dev-srv-01",
            service_name="payment-processor",
            prior_state=ServiceTargetState.INACTIVE,
            target_state=ServiceTargetState.ACTIVE,
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-rb-02",
            tenant_id="tenant-acme",
            action=rollback_action,
            policy_decision=_make_policy(policy="rollback-safe"),
            principal=operator,
        )

        res = controller.execute(req, principal=operator)

        assert res.status == ExecutionStatus.SUCCEEDED
        assert res.observed_state == "active"
        assert res.is_simulated is True

    def test_e2e_restart_not_automatically_reversible(self):
        """Verify that attempting to create a rollback for HOST_SERVICE_RESTART is rejected."""
        with pytest.raises(ValueError, match="HOST_SERVICE_RESTART is not automatically reversible"):
            HostRollbackAction(
                action_id="act-rb-restart",
                task_id="task-01",
                idempotency_key="key-rb-restart",
                action_type=ActionType.HOST_SERVICE_ROLLBACK,
                original_action_id="act-fwd-restart",
                original_action_type=ActionType.HOST_SERVICE_RESTART,
                host_id="dev-srv-01",
                service_name="nginx",
                prior_state=ServiceTargetState.ACTIVE,
                target_state=ServiceTargetState.INACTIVE,
                tenant_id="tenant-acme",
            )

    def test_e2e_protected_service_mutation_rejected(self, governance_stack):
        """Attempting to mutate sshd (canonical protected service) must be rejected."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        operator = _make_operator()

        _setup_task(task_repo, "task-prot-01")

        action = HostServiceAction(
            action_id="act-prot-01",
            task_id="task-prot-01",
            idempotency_key="idemp-prot-01",
            action_type=ActionType.HOST_SERVICE_STOP,
            host_id="dev-srv-01",
            service_name="sshd",
            target_state=ServiceTargetState.INACTIVE,
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-prot-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        with pytest.raises(PermissionError, match="protected system service"):
            controller.execute(req, principal=operator)

        assert len(transport.invocation_log) == 0

    def test_e2e_unauthorized_principal_rejected(self, governance_stack):
        """Viewer principal attempting service mutation must be rejected."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        viewer = _make_viewer()

        _setup_task(task_repo, "task-unauth-01")

        action = HostServiceAction(
            action_id="act-unauth-01",
            task_id="task-unauth-01",
            idempotency_key="idemp-unauth-01",
            action_type=ActionType.HOST_SERVICE_START,
            host_id="dev-srv-01",
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-unauth-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=viewer,
        )

        with pytest.raises(PermissionError, match="lacks required 'operator' or 'admin' role"):
            controller.execute(req, principal=viewer)

        assert len(transport.invocation_log) == 0

    def test_e2e_cross_tenant_target_rejected(self, governance_stack):
        """Principal from tenant-acme attempting action on tenant-other host must be rejected."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        operator = _make_operator(tenant_id="tenant-acme")

        _setup_task(task_repo, "task-cross-01", tenant_id="tenant-acme")

        # Action targets host belonging to tenant-other
        action = HostServiceAction(
            action_id="act-cross-01",
            task_id="task-cross-01",
            idempotency_key="idemp-cross-01",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="other-srv-01",
            service_name="nginx",
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-cross-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        with pytest.raises(PermissionError, match="Host 'other-srv-01' not found for tenant 'tenant-acme'"):
            controller.execute(req, principal=operator)

        assert len(transport.invocation_log) == 0

    def test_e2e_unknown_host_rejected(self, governance_stack):
        """Action targeting non-existent host ID must be rejected during resolution."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        operator = _make_operator()

        _setup_task(task_repo, "task-unknown-01")

        action = HostServiceAction(
            action_id="act-unknown-01",
            task_id="task-unknown-01",
            idempotency_key="idemp-unknown-01",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="ghost-srv-99",
            service_name="nginx",
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-unknown-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        with pytest.raises(PermissionError, match="not found for tenant"):
            controller.execute(req, principal=operator)

        assert len(transport.invocation_log) == 0

    def test_e2e_stale_host_rejected(self, governance_stack):
        """Action targeting stale inventory host must be rejected during pre-dispatch."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        operator = _make_operator()

        _setup_task(task_repo, "task-stale-01")

        action = HostServiceAction(
            action_id="act-stale-01",
            task_id="task-stale-01",
            idempotency_key="idemp-stale-01",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="stale-srv-01",
            service_name="nginx",
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-stale-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        with pytest.raises(PermissionError, match="inventory record is stale"):
            controller.execute(req, principal=operator)

        assert len(transport.invocation_log) == 0

    def test_e2e_missing_or_expired_approval_rejected(self, governance_stack):
        """Production service mutation without valid approval must be rejected."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        approval_service = governance_stack["approval_service"]
        transport = governance_stack["transport"]
        operator = _make_operator()

        _setup_task(task_repo, "task-appr-01")

        action = HostServiceAction(
            action_id="act-appr-01",
            task_id="task-appr-01",
            idempotency_key="idemp-appr-01",
            action_type=ActionType.HOST_SERVICE_STOP,
            host_id="prod-srv-01",
            service_name="nginx",
            target_state=ServiceTargetState.INACTIVE,
            tenant_id="tenant-acme",
        )

        # 1. Missing approval
        req_no_appr = ExecutionRequest(
            task_id="task-appr-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(
                decision=PolicyDecisionType.REQUIRE_APPROVAL,
                policy="prod-policy",
                reasons=["Production stop mandates approval."],
            ),
            principal=operator,
        )

        with pytest.raises(PermissionError, match="Execution requires approval"):
            controller.execute(req_no_appr, principal=operator)

        # 2. Expired approval
        appr = approval_service.create_request(
            task_id=action.task_id,
            action_id=action.action_id,
            tenant_id="tenant-acme",
            requester_id=operator.user_id,
            reason="Stop nginx",
        )
        # Directly expire the approval request
        object.__setattr__(appr, "expires_at", datetime.now(timezone.utc) - timedelta(hours=1))
        object.__setattr__(appr, "status", ApprovalStatus.APPROVED)

        req_expired = ExecutionRequest(
            task_id="task-appr-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(
                decision=PolicyDecisionType.REQUIRE_APPROVAL,
                policy="prod-policy",
                reasons=["Production stop mandates approval."],
            ),
            principal=operator,
            approval_id=appr.approval_id,
        )

        with pytest.raises(PermissionError, match="has expired"):
            controller.execute(req_expired, approval=appr, principal=operator)

        assert len(transport.invocation_log) == 0

    def test_e2e_risk_and_policy_denial(self, governance_stack):
        """Policy decision of DENY must halt operation immediately."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        operator = _make_operator()

        _setup_task(task_repo, "task-deny-01")

        action = HostServiceAction(
            action_id="act-deny-01",
            task_id="task-deny-01",
            idempotency_key="idemp-deny-01",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="dev-srv-01",
            service_name="nginx",
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-deny-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(
                decision=PolicyDecisionType.DENY,
                policy="strict-freeze",
                reasons=["Global infrastructure freeze active."],
            ),
            principal=operator,
        )

        with pytest.raises(PermissionError, match="Execution denied by policy"):
            controller.execute(req, principal=operator)

        assert len(transport.invocation_log) == 0

    def test_e2e_disabled_actuation_gate(self, governance_stack):
        """When allow_simulated_host_execution is False and allow_live_host_actuation is False, dispatch is prohibited."""
        base_controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        dispatcher = governance_stack["dispatcher"]
        operator = _make_operator()

        _setup_task(task_repo, "task-gate-01")

        # Create controller with simulation disabled (strict live test double where live gate is False)
        strict_controller = ExecutionController(
            executor=base_controller._executor,
            idempotency_store=base_controller._idempotency_store,
            task_repository=task_repo,
            host_dispatcher=dispatcher,
            allow_simulated_host_execution=False,  # Simulation disabled!
        )

        action = HostServiceAction(
            action_id="act-gate-01",
            task_id="task-gate-01",
            idempotency_key="idemp-gate-01",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="dev-srv-01",
            service_name="nginx",
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-gate-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        with pytest.raises(PermissionError, match="Actuation gate 'allow_live_host_actuation' is False"):
            strict_controller.execute(req, principal=operator)

        assert len(transport.invocation_log) == 0

    def test_e2e_transport_timeout_handling(self, governance_stack):
        """Transport timeout produces FAILED status with timed_out=True."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        operator = _make_operator()

        _setup_task(task_repo, "task-to-01")
        transport.inject_timeout("act-to-01")

        action = HostServiceAction(
            action_id="act-to-01",
            task_id="task-to-01",
            idempotency_key="idemp-to-01",
            action_type=ActionType.HOST_SERVICE_START,
            host_id="dev-srv-01",
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-to-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        res = controller.execute(req, principal=operator)

        assert res.status == ExecutionStatus.FAILED
        assert res.timed_out is True
        assert res.is_simulated is True
        assert "timed out" in res.message.lower()

    def test_e2e_transport_failure_handling(self, governance_stack):
        """Supervisor failure produces truthful FAILED status."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        operator = _make_operator()

        _setup_task(task_repo, "task-fail-01")
        transport.inject_failure("nginx")

        action = HostServiceAction(
            action_id="act-fail-01",
            task_id="task-fail-01",
            idempotency_key="idemp-fail-01",
            action_type=ActionType.HOST_SERVICE_START,
            host_id="dev-srv-01",
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-fail-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        res = controller.execute(req, principal=operator)

        assert res.status == ExecutionStatus.FAILED
        assert res.timed_out is False
        assert res.is_simulated is True
        assert "failed" in res.message.lower()

    def test_e2e_transport_unknown_outcome_handling(self, governance_stack):
        """Ambiguous connection drop / unknown outcome produces FAILED result without verified state."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        operator = _make_operator()

        _setup_task(task_repo, "task-unk-01")
        transport.inject_unknown("act-unk-01")

        action = HostServiceAction(
            action_id="act-unk-01",
            task_id="task-unk-01",
            idempotency_key="idemp-unk-01",
            action_type=ActionType.HOST_SERVICE_START,
            host_id="dev-srv-01",
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-unk-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        res = controller.execute(req, principal=operator)

        assert res.status == ExecutionStatus.FAILED
        assert res.is_simulated is True
        assert res.observed_state == "unknown"
        assert "unknown" in res.message.lower()

    def test_e2e_observed_state_inconsistent_handling(self, governance_stack):
        """Observed state diverging from requested target produces FAILED status."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        operator = _make_operator()

        _setup_task(task_repo, "task-div-01")
        # Inject divergence: requested ACTIVE, but supervisor observes DEGRADED
        transport.inject_state_divergence("nginx", ObservedServiceState.DEGRADED)

        action = HostServiceAction(
            action_id="act-div-01",
            task_id="task-div-01",
            idempotency_key="idemp-div-01",
            action_type=ActionType.HOST_SERVICE_START,
            host_id="dev-srv-01",
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-div-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        res = controller.execute(req, principal=operator)

        assert res.status == ExecutionStatus.FAILED
        assert res.observed_state == "degraded"
        assert res.is_simulated is True
        assert "does not match target" in res.message

    def test_e2e_signed_audit_verification_and_tampering_rejection(self, governance_stack):
        """Cryptographic audit lineage verification passes for authentic payloads and rejects tampered ones."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        public_key = governance_stack["public_key"]
        operator = _make_operator()

        _setup_task(task_repo, "task-audit-01")

        action = HostServiceAction(
            action_id="act-audit-01",
            task_id="task-audit-01",
            idempotency_key="idemp-audit-01",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="dev-srv-01",
            service_name="nginx",
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-audit-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        res = controller.execute(req, principal=operator)
        assert res.signed_audit_envelope is not None
        envelope = res.signed_audit_envelope

        # 1. Authentic envelope verifies successfully
        valid_ver = HostAuditLineageVerifier.verify(
            envelope=envelope,
            trusted_public_key=public_key,
            expected_key_id="m10e-governed-key",
        )
        assert valid_ver.is_valid is True
        assert valid_ver.status == HostAuditVerificationStatus.VALID

        # 2. Tampered envelope is strictly rejected
        tampered_payload = dict(envelope.payload)
        tampered_payload["action_id"] = "tampered-action-id"
        tampered_envelope = envelope.model_copy(update={"payload": tampered_payload})

        tampered_ver = HostAuditLineageVerifier.verify(
            envelope=tampered_envelope,
            trusted_public_key=public_key,
            expected_key_id="m10e-governed-key",
        )
        assert tampered_ver.is_valid is False
        assert tampered_ver.status in {
            HostAuditVerificationStatus.PAYLOAD_TAMPERED,
            HostAuditVerificationStatus.SIGNATURE_INVALID,
        }

    def test_e2e_idempotency_returns_cached_result(self, governance_stack):
        """Repeated identical execution requests return cached result and avoid duplicate simulation."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        transport = governance_stack["transport"]
        operator = _make_operator()

        _setup_task(task_repo, "task-idemp-01")

        action = HostServiceAction(
            action_id="act-idemp-01",
            task_id="task-idemp-01",
            idempotency_key="idemp-cache-key-01",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="dev-srv-01",
            service_name="nginx",
            tenant_id="tenant-acme",
        )

        req = ExecutionRequest(
            task_id="task-idemp-01",
            tenant_id="tenant-acme",
            action=action,
            policy_decision=_make_policy(),
            principal=operator,
        )

        res1 = controller.execute(req, principal=operator)
        res2 = controller.execute(req, principal=operator)

        assert res1.status == ExecutionStatus.SUCCEEDED
        assert res2.status == ExecutionStatus.SUCCEEDED
        assert len(transport.invocation_log) == 1  # Only executed once!

    def test_e2e_kubernetes_execution_unaffected(self, governance_stack):
        """Kubernetes deployment actions execute normally through k8s executor without host pipeline interaction."""
        controller = governance_stack["controller"]
        task_repo = governance_stack["task_repo"]
        k8s_executor = governance_stack["k8s_executor"]
        transport = governance_stack["transport"]

        _setup_task(task_repo, "task-k8s-01")

        k8s_executor.execute.return_value = ExecutionResult(
            task_id="task-k8s-01",
            action_id="act-k8s-01",
            status=ExecutionStatus.SUCCEEDED,
            message="Kubernetes deployment succeeded.",
        )

        k8s_action = DeploymentAction(
            action_id="act-k8s-01",
            task_id="task-k8s-01",
            idempotency_key="idemp-k8s-01",
            action_type=ActionType.DEPLOY_WORKLOAD,
            cluster="minikube",
            namespace="development",
            workload_name="web-app",
            image_repository="nginx",
            image_tag="1.25.0",
            replicas=2,
            tenant_id="tenant-acme",
            requested_by="00000000-0000-0000-0000-000000000001",
        )

        req = ExecutionRequest(
            task_id="task-k8s-01",
            tenant_id="tenant-acme",
            action=k8s_action,
            policy_decision=_make_policy(policy="k8s-policy"),
        )

        res = controller.execute(req)

        assert res.status == ExecutionStatus.SUCCEEDED
        assert k8s_executor.execute.call_count == 1
        assert len(transport.invocation_log) == 0  # Host transport untouched!
