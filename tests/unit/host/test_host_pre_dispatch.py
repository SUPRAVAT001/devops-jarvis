"""
Unit tests for Pre-Dispatch Governance and Authorization Contract (M10.1C).
"""

from datetime import datetime, timedelta, timezone
import pytest

from jarvis.approval.service import ApprovalService
from jarvis.domain.actions import (
    ActionType,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.domain.approval import ApprovalStatus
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
from jarvis.host.authorization import HostAuthorizationEvaluator
from jarvis.host.pre_dispatch import (
    PreDispatchContractRequest,
    PreDispatchValidator,
)
from jarvis.host.repository import InMemoryHostRepository
from jarvis.host.resolver import HostResolver
from jarvis.policy.engine import PolicyEngine
from jarvis.risk.engine import RiskEngine


@pytest.fixture
def host_repository() -> InMemoryHostRepository:
    repo = InMemoryHostRepository()
    host = Host(
        host_id="prod-srv-01",
        tenant_id="tenant-alpha",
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
        user_id="user-ops-charlie",
        tenant_id="tenant-alpha",
        roles=["operator"],
    )


class TestPreDispatchContracts:
    def test_default_deny_actuation_gate_prevents_dispatch(
        self,
        pre_dispatch_validator: PreDispatchValidator,
        operator_principal: AuthenticatedPrincipal,
    ):
        """
        Verify that even when all governance, resolution, risk, and approval checks pass,
        allow_live_host_actuation=False prevents dispatch.
        """
        action = HostServiceAction(
            action_id="act-disp-01",
            task_id="task-disp-01",
            idempotency_key="idemp-disp-01",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="prod-srv-01",
            service_name="nginx",
            tenant_id="tenant-alpha",
        )

        request = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=operator_principal,
            expected_environment="production",
            allow_live_host_actuation=False,  # Default deny!
        )

        result = pre_dispatch_validator.verify(request)

        assert result.verified is True
        assert result.actuation_gate_open is False
        assert result.dispatch_permitted is False
        assert any("safety gate 'allow_live_host_actuation' is False" in r for r in result.reasons)

    def test_explicit_opt_in_gate_permits_dispatch_when_verified(
        self,
        pre_dispatch_validator: PreDispatchValidator,
        operator_principal: AuthenticatedPrincipal,
    ):
        """Verify that dispatch_permitted is True only when verified AND allow_live_host_actuation=True."""
        action = HostServiceAction(
            action_id="act-disp-02",
            task_id="task-disp-02",
            idempotency_key="idemp-disp-02",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="prod-srv-01",
            service_name="nginx",
            tenant_id="tenant-alpha",
        )

        request = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=operator_principal,
            expected_environment="production",
            allow_live_host_actuation=True,  # Explicitly opened in test
        )

        result = pre_dispatch_validator.verify(request)

        assert result.verified is True
        assert result.actuation_gate_open is True
        assert result.dispatch_permitted is True

    def test_pre_dispatch_fails_if_host_unknown(
        self,
        pre_dispatch_validator: PreDispatchValidator,
        operator_principal: AuthenticatedPrincipal,
    ):
        action = HostServiceAction(
            action_id="act-disp-03",
            task_id="task-disp-03",
            idempotency_key="idemp-disp-03",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="non-existent-host",
            service_name="nginx",
            tenant_id="tenant-alpha",
        )

        request = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=operator_principal,
            allow_live_host_actuation=False,
        )

        result = pre_dispatch_validator.verify(request)

        assert result.verified is False
        assert result.dispatch_permitted is False
        assert any("Pre-dispatch host resolution failed" in r for r in result.reasons)

    def test_pre_dispatch_fails_if_tenant_mismatched(
        self,
        pre_dispatch_validator: PreDispatchValidator,
    ):
        # Principal belongs to tenant-beta, action and host belong to tenant-alpha
        rogue_principal = AuthenticatedPrincipal(
            user_id="user-rogue",
            tenant_id="tenant-beta",
            roles=["operator"],
        )
        action = HostServiceAction(
            action_id="act-disp-04",
            task_id="task-disp-04",
            idempotency_key="idemp-disp-04",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="prod-srv-01",
            service_name="nginx",
            tenant_id="tenant-alpha",
        )

        request = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=rogue_principal,
            allow_live_host_actuation=False,
        )

        result = pre_dispatch_validator.verify(request)

        assert result.verified is False
        assert result.dispatch_permitted is False

    def test_pre_dispatch_requires_approval_for_production_mutation(
        self,
        pre_dispatch_validator: PreDispatchValidator,
        operator_principal: AuthenticatedPrincipal,
    ):
        action = HostServiceAction(
            action_id="act-disp-05",
            task_id="task-disp-05",
            idempotency_key="idemp-disp-05",
            action_type=ActionType.HOST_SERVICE_STOP,
            host_id="prod-srv-01",
            service_name="nginx",
            target_state=ServiceTargetState.INACTIVE,
            tenant_id="tenant-alpha",
        )

        # 1. No approval provided -> fails
        request_no_appr = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=operator_principal,
            allow_live_host_actuation=True,
        )
        result_no_appr = pre_dispatch_validator.verify(request_no_appr)
        assert result_no_appr.verified is False
        assert result_no_appr.dispatch_permitted is False
        assert any("no approval_id was provided" in r for r in result_no_appr.reasons)

        # 2. Valid approval provided -> passes
        approval_service = pre_dispatch_validator._approval_service
        approval_req = approval_service.create_request(
            task_id=action.task_id,
            action_id=action.action_id,
            tenant_id=action.tenant_id,
            requester_id=operator_principal.user_id,
            reason="Stop nginx for patch",
        )
        approval_service.approve(
            approval_id=approval_req.approval_id,
            approver_id="manager-dana",
            comment="Approved",
            tenant_id=action.tenant_id,
        )

        request_with_appr = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=operator_principal,
            approval_id=approval_req.approval_id,
            allow_live_host_actuation=True,
        )
        result_with_appr = pre_dispatch_validator.verify(request_with_appr)
        assert result_with_appr.verified is True
        assert result_with_appr.dispatch_permitted is True

    def test_pre_dispatch_fails_with_expired_approval(
        self,
        pre_dispatch_validator: PreDispatchValidator,
        operator_principal: AuthenticatedPrincipal,
    ):
        action = HostServiceAction(
            action_id="act-disp-06",
            task_id="task-disp-06",
            idempotency_key="idemp-disp-06",
            action_type=ActionType.HOST_SERVICE_RESTART,
            host_id="prod-srv-01",
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id="tenant-alpha",
        )

        approval_service = pre_dispatch_validator._approval_service
        approval_req = approval_service.create_request(
            task_id=action.task_id,
            action_id=action.action_id,
            tenant_id=action.tenant_id,
            requester_id=operator_principal.user_id,
            reason="Restart nginx",
        )
        approval_service.approve(
            approval_id=approval_req.approval_id,
            approver_id="manager-dana",
            comment="Approved",
            tenant_id=action.tenant_id,
        )
        # Force expiration
        approval_req.expires_at = datetime.now(timezone.utc) - timedelta(minutes=5)

        request = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=operator_principal,
            approval_id=approval_req.approval_id,
            allow_live_host_actuation=True,
        )
        result = pre_dispatch_validator.verify(request)
        assert result.verified is False
        assert any("expired" in r for r in result.reasons)

    def test_pre_dispatch_fails_with_action_id_mismatch_in_approval(
        self,
        pre_dispatch_validator: PreDispatchValidator,
        operator_principal: AuthenticatedPrincipal,
    ):
        action = HostServiceAction(
            action_id="act-disp-07",
            task_id="task-disp-07",
            idempotency_key="idemp-disp-07",
            action_type=ActionType.HOST_SERVICE_RESTART,
            host_id="prod-srv-01",
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id="tenant-alpha",
        )

        approval_service = pre_dispatch_validator._approval_service
        # Approval was created for a different action_id:
        approval_req = approval_service.create_request(
            task_id=action.task_id,
            action_id="act-different-action-id",
            tenant_id=action.tenant_id,
            requester_id=operator_principal.user_id,
            reason="Restart",
        )
        approval_service.approve(
            approval_id=approval_req.approval_id,
            approver_id="manager-dana",
            comment="Approved",
            tenant_id=action.tenant_id,
        )

        request = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=operator_principal,
            approval_id=approval_req.approval_id,
            allow_live_host_actuation=True,
        )
        result = pre_dispatch_validator.verify(request)
        assert result.verified is False
        assert any("does not match action_id" in r for r in result.reasons)

    def test_audit_lineage_payload_is_complete(
        self,
        pre_dispatch_validator: PreDispatchValidator,
        operator_principal: AuthenticatedPrincipal,
    ):
        action = HostServiceAction(
            action_id="act-audit-01",
            task_id="task-audit-01",
            idempotency_key="idemp-audit-01",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id="prod-srv-01",
            service_name="nginx",
            tenant_id="tenant-alpha",
        )

        request = PreDispatchContractRequest(
            task_id=action.task_id,
            action=action,
            principal=operator_principal,
            allow_live_host_actuation=False,
        )

        result = pre_dispatch_validator.verify(request)
        payload = result.audit_lineage_payload

        assert payload["schema_version"] == "jarvis-host-audit-v1"
        assert payload["task_id"] == "task-audit-01"
        assert payload["action_id"] == "act-audit-01"
        assert payload["action_type"] == "host.service_status"
        assert payload["tenant_id"] == "tenant-alpha"
        assert payload["principal"]["user_id"] == "user-ops-charlie"
        assert payload["resolved_host"]["host_id"] == "prod-srv-01"
        assert payload["resolved_host"]["environment"] == "production"
        assert payload["resolved_host"]["provenance"]["source"] == "cmdb"
        assert payload["risk_assessment"]["level"] == "low"
        assert payload["policy_decision"]["decision"] == "allow"
        assert payload["actuation_gate"]["allow_live_host_actuation"] is False
        assert payload["pre_dispatch_status"] == "VERIFIED"
