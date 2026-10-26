"""
Unit tests for GovernedHostDispatcher and End-to-End Governance Execution (M10.1D).
"""

from datetime import datetime, timezone
import pytest
from cryptography.hazmat.primitives.asymmetric import ed25519

from jarvis.approval.service import ApprovalService
from jarvis.domain.actions import ActionType, HostServiceAction, ServiceTargetState
from jarvis.domain.auth import AuthenticatedPrincipal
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
from jarvis.host.audit import HostAuditLineageVerifier, HostAuditVerificationStatus
from jarvis.host.dispatcher import (
    GovernedHostDispatcher,
    GovernedHostExecutionResult,
)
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


@pytest.fixture
def key_pair() -> tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey]:
    private_key = ed25519.Ed25519PrivateKey.generate()
    public_key = private_key.public_key()
    return private_key, public_key


@pytest.fixture
def host_repository() -> InMemoryHostRepository:
    repo = InMemoryHostRepository()
    host = Host(
        host_id="prod-srv-99",
        tenant_id="tenant-gamma",
        hostname="srv-prod-99.internal",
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
    repo.register(host)
    return repo


@pytest.fixture
def pre_dispatch_validator(host_repository: InMemoryHostRepository) -> PreDispatchValidator:
    resolver = HostResolver(host_repository)
    risk_engine = RiskEngine()
    policy_engine = PolicyEngine()
    approval_service = ApprovalService()
    return PreDispatchValidator(
        host_resolver=resolver,
        risk_engine=risk_engine,
        policy_engine=policy_engine,
        approval_service=approval_service,
    )


@pytest.fixture
def operator_principal() -> AuthenticatedPrincipal:
    return AuthenticatedPrincipal(
        user_id="user-ops-dave",
        tenant_id="tenant-gamma",
        roles=["operator"],
    )


class TestGovernedHostDispatcher:
    def test_dispatcher_halts_when_pre_dispatch_fails(
        self,
        pre_dispatch_validator: PreDispatchValidator,
        operator_principal: AuthenticatedPrincipal,
    ):
        transport = SimulatedHostTransportAdapter()
        dispatcher = GovernedHostDispatcher(
            pre_dispatch_validator=pre_dispatch_validator,
            transport_adapter=transport,
        )

        # Action on unknown host
        action = HostServiceAction(
            action_id="act-disp-99",
            task_id="task-disp-99",
            idempotency_key="idemp-disp-99",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="unknown-host-id",
            service_name="nginx",
            tenant_id="tenant-gamma",
        )

        request = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=operator_principal,
            allow_live_host_actuation=True,
        )

        result = dispatcher.dispatch(request)
        assert result.dispatched is False
        assert result.transport_result is None
        assert "Pre-dispatch governance checks failed" in result.error
        assert len(transport.invocation_log) == 0

    def test_dispatcher_enforces_default_deny_safety_gate(
        self,
        pre_dispatch_validator: PreDispatchValidator,
        operator_principal: AuthenticatedPrincipal,
    ):
        transport = SimulatedHostTransportAdapter()
        dispatcher = GovernedHostDispatcher(
            pre_dispatch_validator=pre_dispatch_validator,
            transport_adapter=transport,
        )

        action = HostServiceAction(
            action_id="act-disp-100",
            task_id="task-disp-100",
            idempotency_key="idemp-disp-100",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="prod-srv-99",
            service_name="nginx",
            tenant_id="tenant-gamma",
        )

        request = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=operator_principal,
            allow_live_host_actuation=False,  # Default deny!
        )

        result = dispatcher.dispatch(request)
        assert result.dispatched is False
        assert result.transport_result is None
        assert "default-deny" in result.error
        assert len(transport.invocation_log) == 0

    def test_dispatcher_executes_transport_and_produces_signed_lineage(
        self,
        pre_dispatch_validator: PreDispatchValidator,
        operator_principal: AuthenticatedPrincipal,
        key_pair: tuple[ed25519.Ed25519PrivateKey, ed25519.Ed25519PublicKey],
    ):
        private_key, public_key = key_pair
        transport = SimulatedHostTransportAdapter()
        dispatcher = GovernedHostDispatcher(
            pre_dispatch_validator=pre_dispatch_validator,
            transport_adapter=transport,
            signing_key=private_key,
            public_key_id="jarvis-signer-m10d",
        )

        action = HostServiceAction(
            action_id="act-disp-101",
            task_id="task-disp-101",
            idempotency_key="idemp-disp-101",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="prod-srv-99",
            service_name="nginx",
            tenant_id="tenant-gamma",
        )

        request = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=operator_principal,
            allow_live_host_actuation=True,  # Explicitly enabled in test double
        )

        result = dispatcher.dispatch(request)

        # 1. Transport invoked
        assert result.dispatched is True
        assert result.transport_result is not None
        assert result.transport_result.status == HostTransportStatus.COMPLETED
        assert result.transport_result.observed_state == ObservedServiceState.ACTIVE
        assert result.transport_result.state_verified is True
        assert len(transport.invocation_log) == 1

        # 2. Signed lineage generated
        assert result.signed_audit_envelope is not None
        envelope = result.signed_audit_envelope
        assert envelope.public_key_id == "jarvis-signer-m10d"
        assert envelope.payload["execution_outcome"]["status"] == "COMPLETED"

        # 3. Cryptographic verification succeeds and binds to request
        verification = HostAuditLineageVerifier.verify(
            envelope=envelope,
            trusted_public_key=public_key,
            expected_key_id="jarvis-signer-m10d",
            expected_request=request,
        )
        assert verification.is_valid is True
        assert verification.status == HostAuditVerificationStatus.VALID
