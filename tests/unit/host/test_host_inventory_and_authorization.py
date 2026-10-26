"""
Unit tests for Host Identity, Inventory, Resolution, and Authorization (M10.1C).
"""

from datetime import datetime, timedelta, timezone
import pytest

from jarvis.domain.actions import (
    ActionType,
    HostServiceAction,
    ServiceTargetState,
)
from jarvis.domain.approval import ApprovalDecision, ApprovalRequest, ApprovalStatus
from jarvis.domain.auth import AuthenticatedPrincipal
from jarvis.domain.host import (
    Host,
    HostAvailabilityStatus,
    HostCapabilities,
    HostDisabledError,
    HostEnvironment,
    HostEnvironmentProvenance,
    HostEnvironmentProvenanceSource,
    HostLifecycleStatus,
    HostNotFoundError,
    HostPlatform,
    HostUnauthorizedError,
    HostUnavailableError,
    InvalidHostConfigurationError,
    OSFamily,
    StaleInventoryError,
    SupervisorType,
)
from jarvis.domain.risk import RiskAssessment, RiskLevel
from jarvis.host.authorization import (
    HostAuthorizationDecision,
    HostAuthorizationEvaluator,
    HostAuthorizationRequest,
)
from jarvis.host.repository import InMemoryHostRepository
from jarvis.host.resolver import (
    HostResolutionRequest,
    HostResolutionResult,
    HostResolver,
)
from jarvis.risk.engine import RiskEngine


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def linux_host() -> Host:
    return Host(
        host_id="prod-srv-linux-01",
        tenant_id="tenant-alpha",
        hostname="srv-linux-01.internal",
        fqdn="srv-linux-01.corp.example.com",
        ip_addresses=["10.0.1.15", "fe80::1"],
        platform=HostPlatform(
            os_family=OSFamily.LINUX,
            os_distribution="ubuntu",
            os_version="22.04",
            architecture="x86_64",
            provider="aws",
        ),
        environment=HostEnvironment.PRODUCTION,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.CMDB,
            confidence="HIGH",
            verified_by="cmdb-sync-worker",
        ),
        lifecycle_status=HostLifecycleStatus.ACTIVE,
        availability_status=HostAvailabilityStatus.ONLINE,
        capabilities=HostCapabilities(
            supervisor_type=SupervisorType.SYSTEMD,
            supports_rollback=True,
            supports_status=True,
        ),
        enabled=True,
    )


@pytest.fixture
def windows_host() -> Host:
    return Host(
        host_id="win-srv-02",
        tenant_id="tenant-alpha",
        hostname="win-app-02",
        platform=HostPlatform(
            os_family=OSFamily.WINDOWS,
            os_distribution="windows_server",
            os_version="2022",
            architecture="x86_64",
            provider="azure",
        ),
        environment=HostEnvironment.STAGING,
        environment_provenance=HostEnvironmentProvenance(
            source=HostEnvironmentProvenanceSource.CLOUD_PROVIDER,
            confidence="HIGH",
        ),
        lifecycle_status=HostLifecycleStatus.ACTIVE,
        availability_status=HostAvailabilityStatus.ONLINE,
        capabilities=HostCapabilities(
            supervisor_type=SupervisorType.WINDOWS_SERVICE,
            supports_rollback=True,
            supports_status=True,
        ),
        enabled=True,
    )


@pytest.fixture
def operator_principal() -> AuthenticatedPrincipal:
    return AuthenticatedPrincipal(
        user_id="user-ops-alice",
        tenant_id="tenant-alpha",
        roles=["operator"],
    )


# ---------------------------------------------------------------------------
# 1. Host Inventory Contracts
# ---------------------------------------------------------------------------

class TestHostInventoryContracts:
    def test_valid_linux_host_creation(self, linux_host: Host):
        assert linux_host.host_id == "prod-srv-linux-01"
        assert linux_host.platform.os_family == OSFamily.LINUX
        assert linux_host.environment == HostEnvironment.PRODUCTION
        assert linux_host.is_available_for_governed_operations() is True
        assert linux_host.is_stale() is False
        assert linux_host.is_action_supported(ActionType.HOST_SERVICE_START) is True

    def test_valid_windows_host_creation(self, windows_host: Host):
        assert windows_host.platform.os_family == OSFamily.WINDOWS
        assert windows_host.capabilities.supervisor_type == SupervisorType.WINDOWS_SERVICE
        assert windows_host.is_available_for_governed_operations() is True

    def test_invalid_host_id_rejected(self):
        with pytest.raises(ValueError, match="host_id must start with an alphanumeric"):
            Host(
                host_id="!invalid_id*",
                tenant_id="tenant-alpha",
                hostname="srv-01",
                environment="production",
            )

    def test_invalid_hostname_rejected(self):
        with pytest.raises(ValueError, match="hostname must be a valid RFC 1123 hostname"):
            Host(
                host_id="srv-01",
                tenant_id="tenant-alpha",
                hostname="invalid hostname with spaces",
                environment="production",
            )

    def test_staleness_calculation(self, linux_host: Host):
        # Fresh host is not stale
        assert linux_host.is_stale(max_age_seconds=3600) is False

        # Simulate aged host
        stale_host = linux_host.model_copy(
            update={"updated_at": datetime.now(timezone.utc) - timedelta(hours=25)}
        )
        assert stale_host.is_stale(max_age_seconds=86400) is True

    def test_in_memory_repository_tenant_isolation_and_uniqueness(self, linux_host: Host):
        repo = InMemoryHostRepository()
        registered = repo.register(linux_host)
        assert registered.inventory_version == 1

        # Retrieve for correct tenant
        retrieved = repo.get("prod-srv-linux-01", tenant_id="tenant-alpha")
        assert retrieved is not None
        assert retrieved.host_id == "prod-srv-linux-01"

        # Cross-tenant access is isolated (returns None)
        assert repo.get("prod-srv-linux-01", tenant_id="tenant-beta") is None

        # Re-registering duplicate hostname in same tenant raises InvalidHostConfigurationError
        duplicate_hostname = linux_host.model_copy(update={"host_id": "other-id-same-hostname"})
        with pytest.raises(InvalidHostConfigurationError, match="already registered"):
            repo.register(duplicate_hostname)

    def test_in_memory_repository_version_increment(self, linux_host: Host):
        repo = InMemoryHostRepository()
        repo.register(linux_host)
        updated = repo.update(linux_host.model_copy(update={"hostname": "srv-linux-renamed"}))
        assert updated.inventory_version == 2
        assert updated.hostname == "srv-linux-renamed"

    def test_in_memory_repository_outage_simulation(self, linux_host: Host):
        repo = InMemoryHostRepository()
        repo.register(linux_host)
        repo.set_backend_available(False)

        with pytest.raises(HostUnavailableError, match="backend is unavailable"):
            repo.get("prod-srv-linux-01", tenant_id="tenant-alpha")


# ---------------------------------------------------------------------------
# 2. Authoritative Host Resolution
# ---------------------------------------------------------------------------

class TestHostResolver:
    def test_resolve_valid_host_success(self, linux_host: Host):
        repo = InMemoryHostRepository()
        repo.register(linux_host)
        resolver = HostResolver(repo)

        result = resolver.resolve(
            HostResolutionRequest(
                tenant_id="tenant-alpha",
                host_id="prod-srv-linux-01",
                expected_environment="production",
            )
        )
        assert result.host.host_id == "prod-srv-linux-01"
        assert result.authoritative_environment == "production"
        assert result.provenance.source == HostEnvironmentProvenanceSource.CMDB

    def test_resolve_unknown_host_raises_not_found(self):
        repo = InMemoryHostRepository()
        resolver = HostResolver(repo)

        with pytest.raises(HostNotFoundError, match="not found for tenant"):
            resolver.resolve(
                HostResolutionRequest(
                    tenant_id="tenant-alpha",
                    host_id="unknown-host",
                )
            )

    def test_resolve_cross_tenant_access_rejected(self, linux_host: Host):
        repo = InMemoryHostRepository()
        repo.register(linux_host)
        resolver = HostResolver(repo)

        # tenant-beta cannot resolve tenant-alpha's host
        with pytest.raises(HostNotFoundError, match="not found for tenant 'tenant-beta'"):
            resolver.resolve(
                HostResolutionRequest(
                    tenant_id="tenant-beta",
                    host_id="prod-srv-linux-01",
                )
            )

    def test_resolve_disabled_host_raises_disabled_error(self, linux_host: Host):
        repo = InMemoryHostRepository()
        repo.register(linux_host.model_copy(update={"enabled": False}))
        resolver = HostResolver(repo)

        with pytest.raises(HostDisabledError, match="is disabled"):
            resolver.resolve(
                HostResolutionRequest(
                    tenant_id="tenant-alpha",
                    host_id="prod-srv-linux-01",
                )
            )

    def test_resolve_offline_host_raises_unavailable(self, linux_host: Host):
        repo = InMemoryHostRepository()
        repo.register(
            linux_host.model_copy(
                update={"availability_status": HostAvailabilityStatus.OFFLINE}
            )
        )
        resolver = HostResolver(repo)

        with pytest.raises(HostUnavailableError, match="availability status is 'OFFLINE'"):
            resolver.resolve(
                HostResolutionRequest(
                    tenant_id="tenant-alpha",
                    host_id="prod-srv-linux-01",
                    require_online=True,
                )
            )

    def test_resolve_stale_inventory_raises_stale_error(self, linux_host: Host):
        repo = InMemoryHostRepository()
        registered = repo.register(linux_host)
        # Manually age the registered host record in the repo
        stale_record = registered.model_copy(
            update={"updated_at": datetime.now(timezone.utc) - timedelta(hours=48)}
        )
        repo._hosts[(registered.tenant_id, registered.host_id)] = stale_record

        resolver = HostResolver(repo)

        with pytest.raises(StaleInventoryError, match="inventory record is stale"):
            resolver.resolve(
                HostResolutionRequest(
                    tenant_id="tenant-alpha",
                    host_id="prod-srv-linux-01",
                    max_inventory_age_seconds=86400,
                )
            )

    def test_resolve_caller_environment_mismatch_rejected(self, linux_host: Host):
        repo = InMemoryHostRepository()
        repo.register(linux_host)  # Authoritative is production
        resolver = HostResolver(repo)

        with pytest.raises(HostUnauthorizedError, match="does not match authoritative"):
            resolver.resolve(
                HostResolutionRequest(
                    tenant_id="tenant-alpha",
                    host_id="prod-srv-linux-01",
                    expected_environment="development",  # Untrusted caller claiming dev
                )
            )


# ---------------------------------------------------------------------------
# 3. Environment Provenance and RiskEngine Integration
# ---------------------------------------------------------------------------

class TestHostRiskEngineIntegration:
    def test_risk_uses_authoritative_resolved_host_environment(self, linux_host: Host):
        risk_engine = RiskEngine()
        action = HostServiceAction(
            action_id="act-01",
            task_id="task-01",
            idempotency_key="idemp-01",
            action_type=ActionType.HOST_SERVICE_RESTART,
            host_id=linux_host.host_id,
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id=linux_host.tenant_id,
        )

        # With resolved_host in production -> HIGH risk and requires approval
        assessment = risk_engine.assess_host_action(
            action,
            resolved_host=linux_host,
        )
        assert assessment.level == RiskLevel.HIGH
        assert assessment.requires_approval is True
        assert any("Resolved authoritative environment 'production'" in r for r in assessment.reasons)

    def test_caller_cannot_override_authoritative_environment(self, linux_host: Host):
        risk_engine = RiskEngine()
        action = HostServiceAction(
            action_id="act-02",
            task_id="task-02",
            idempotency_key="idemp-02",
            action_type=ActionType.HOST_SERVICE_RESTART,
            host_id=linux_host.host_id,
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id=linux_host.tenant_id,
        )

        # Caller claims development, but authoritative host is production
        assessment = risk_engine.assess_host_action(
            action,
            environment="development",
            resolved_host=linux_host,
        )
        # Authoritative production WINS:
        assert assessment.level == RiskLevel.HIGH
        assert assessment.requires_approval is True
        assert any("Caller-asserted environment 'development' contradicts" in r for r in assessment.reasons)

    def test_stale_host_falls_back_to_conservative_high_risk(self, linux_host: Host):
        risk_engine = RiskEngine()
        stale_host = linux_host.model_copy(
            update={"updated_at": datetime.now(timezone.utc) - timedelta(hours=48)}
        )
        action = HostServiceAction(
            action_id="act-03",
            task_id="task-03",
            idempotency_key="idemp-03",
            action_type=ActionType.HOST_SERVICE_RESTART,
            host_id=stale_host.host_id,
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id=stale_host.tenant_id,
        )

        assessment = risk_engine.assess_host_action(
            action,
            resolved_host=stale_host,
        )
        assert assessment.level == RiskLevel.HIGH
        assert assessment.requires_approval is True
        assert any("is stale" in r for r in assessment.reasons)

    def test_risk_assessment_with_host_resolver(self, linux_host: Host):
        repo = InMemoryHostRepository()
        repo.register(linux_host)
        resolver = HostResolver(repo)

        risk_engine = RiskEngine()
        action = HostServiceAction(
            action_id="act-04",
            task_id="task-04",
            idempotency_key="idemp-04",
            action_type=ActionType.HOST_SERVICE_STOP,
            host_id=linux_host.host_id,
            service_name="nginx",
            target_state=ServiceTargetState.INACTIVE,
            tenant_id=linux_host.tenant_id,
        )

        # STOP in production escalates to CRITICAL
        assessment = risk_engine.assess_host_action(
            action,
            host_resolver=resolver,
        )
        assert assessment.level == RiskLevel.CRITICAL
        assert assessment.requires_approval is True


# ---------------------------------------------------------------------------
# 4. Host Authorization Contracts
# ---------------------------------------------------------------------------

class TestHostAuthorizationContracts:
    def test_authorized_operator_passes(
        self,
        linux_host: Host,
        operator_principal: AuthenticatedPrincipal,
    ):
        evaluator = HostAuthorizationEvaluator()
        action = HostServiceAction(
            action_id="act-05",
            task_id="task-05",
            idempotency_key="idemp-05",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id=linux_host.host_id,
            service_name="nginx",
            tenant_id=linux_host.tenant_id,
        )
        risk = RiskAssessment(
            level=RiskLevel.LOW,
            reasons=["Status query is low risk."],
            requires_approval=False,
            block=False,
            autonomous_execution_allowed=True,
        )

        decision = evaluator.evaluate(
            HostAuthorizationRequest(
                principal=operator_principal,
                host=linux_host,
                action=action,
                risk_assessment=risk,
            )
        )
        assert decision.authorized is True
        assert decision.evaluated_checks["tenant_isolation"] is True
        assert decision.evaluated_checks["principal_role"] is True

    def test_unauthorized_principal_role_denied(
        self,
        linux_host: Host,
    ):
        viewer = AuthenticatedPrincipal(
            user_id="user-viewer",
            tenant_id=linux_host.tenant_id,
            roles=["viewer"],  # Lacks operator/admin
        )
        evaluator = HostAuthorizationEvaluator()
        action = HostServiceAction(
            action_id="act-06",
            task_id="task-06",
            idempotency_key="idemp-06",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id=linux_host.host_id,
            service_name="nginx",
            tenant_id=linux_host.tenant_id,
        )
        risk = RiskAssessment(
            level=RiskLevel.LOW,
            reasons=["Status query is low risk."],
            requires_approval=False,
            block=False,
            autonomous_execution_allowed=True,
        )

        decision = evaluator.evaluate(
            HostAuthorizationRequest(
                principal=viewer,
                host=linux_host,
                action=action,
                risk_assessment=risk,
            )
        )
        assert decision.authorized is False
        assert decision.evaluated_checks["principal_role"] is False
        assert any("lacks required 'operator' or 'admin' role" in r for r in decision.reasons)

    def test_tenant_mismatch_denied(
        self,
        linux_host: Host,
    ):
        cross_tenant_principal = AuthenticatedPrincipal(
            user_id="user-ops-bob",
            tenant_id="tenant-beta",  # Different tenant
            roles=["operator"],
        )
        evaluator = HostAuthorizationEvaluator()
        action = HostServiceAction(
            action_id="act-07",
            task_id="task-07",
            idempotency_key="idemp-07",
            action_type=ActionType.HOST_SERVICE_STATUS,
            host_id=linux_host.host_id,
            service_name="nginx",
            tenant_id=linux_host.tenant_id,
        )
        risk = RiskAssessment(
            level=RiskLevel.LOW,
            reasons=["Status query is low risk."],
            requires_approval=False,
            block=False,
            autonomous_execution_allowed=True,
        )

        decision = evaluator.evaluate(
            HostAuthorizationRequest(
                principal=cross_tenant_principal,
                host=linux_host,
                action=action,
                risk_assessment=risk,
            )
        )
        assert decision.authorized is False
        assert decision.evaluated_checks["tenant_isolation"] is False

    def test_protected_service_mutation_denied_even_if_approved(
        self,
        linux_host: Host,
        operator_principal: AuthenticatedPrincipal,
    ):
        evaluator = HostAuthorizationEvaluator()
        action = HostServiceAction(
            action_id="act-08",
            task_id="task-08",
            idempotency_key="idemp-08",
            action_type=ActionType.HOST_SERVICE_STOP,
            host_id=linux_host.host_id,
            service_name="sshd",  # Protected service!
            target_state=ServiceTargetState.INACTIVE,
            tenant_id=linux_host.tenant_id,
        )
        risk = RiskAssessment(
            level=RiskLevel.CRITICAL,
            reasons=["Protected service mutation blocked."],
            requires_approval=True,
            block=True,
            autonomous_execution_allowed=False,
        )

        fake_approval = ApprovalRequest(
            approval_id="appr-01",
            task_id=action.task_id,
            action_id=action.action_id,
            tenant_id=action.tenant_id,
            requester_id="user-1",
            reason="Emergency maintenance approval",
            status=ApprovalStatus.APPROVED,
            expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
        )

        decision = evaluator.evaluate(
            HostAuthorizationRequest(
                principal=operator_principal,
                host=linux_host,
                action=action,
                risk_assessment=risk,
                approval=fake_approval,
            )
        )
        # Protected service check must block mutation:
        assert decision.authorized is False
        assert decision.evaluated_checks["protected_service"] is False
        assert decision.evaluated_checks["risk_unblocked"] is False

    def test_approval_must_not_substitute_for_authorization(
        self,
        linux_host: Host,
    ):
        # Even with an APPROVED approval, if principal is unauthorized, operation is DENIED
        unauthorized_principal = AuthenticatedPrincipal(
            user_id="user-unauthorized",
            tenant_id=linux_host.tenant_id,
            roles=["viewer"],
        )
        action = HostServiceAction(
            action_id="act-09",
            task_id="task-09",
            idempotency_key="idemp-09",
            action_type=ActionType.HOST_SERVICE_RESTART,
            host_id=linux_host.host_id,
            service_name="nginx",
            target_state=ServiceTargetState.ACTIVE,
            tenant_id=linux_host.tenant_id,
        )
        risk = RiskAssessment(
            level=RiskLevel.HIGH,
            reasons=["Production restart requires approval."],
            requires_approval=True,
            block=False,
            autonomous_execution_allowed=False,
        )
        approval = ApprovalRequest(
            approval_id="appr-02",
            task_id=action.task_id,
            action_id=action.action_id,
            tenant_id=action.tenant_id,
            requester_id="user-1",
            reason="Restart approval",
            status=ApprovalStatus.APPROVED,
            expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
        )

        evaluator = HostAuthorizationEvaluator()
        decision = evaluator.evaluate(
            HostAuthorizationRequest(
                principal=unauthorized_principal,
                host=linux_host,
                action=action,
                risk_assessment=risk,
                approval=approval,
            )
        )
        assert decision.authorized is False
        assert decision.evaluated_checks["approval_satisfied"] is True
        assert decision.evaluated_checks["principal_role"] is False
