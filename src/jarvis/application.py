from cryptography.hazmat.primitives.asymmetric import ed25519

from jarvis.approval.postgres_repository import PostgresApprovalRepository
from jarvis.approval.service import ApprovalService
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
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.postgres_idempotency import PostgresIdempotencyStore
from jarvis.execution.postgres_rollback_state import PostgresRollbackStateStore
from jarvis.execution.simulation import SimulationService
from jarvis.host.authorization import HostAuthorizationEvaluator
from jarvis.host.dispatcher import GovernedHostDispatcher
from jarvis.host.pre_dispatch import PreDispatchValidator
from jarvis.host.repository import InMemoryHostRepository
from jarvis.host.resolver import HostResolver
from jarvis.host.transport import SimulatedHostTransportAdapter
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.planning.planner import DeterministicPlanner
from jarvis.policy.engine import PolicyEngine
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.risk.engine import RiskEngine
from jarvis.tasks.postgres_repository import PostgresTaskRepository
from jarvis.tasks.state_machine import TaskStateMachine


class AutoProvisioningHostRepository(InMemoryHostRepository):
    """In-memory host repository that provisions valid development hosts for testing and simulations."""

    def get(self, host_id: str, *, tenant_id: str) -> Host | None:
        h = super().get(host_id, tenant_id=tenant_id)
        if h is not None:
            return h
        auto_host = Host(
            host_id=host_id,
            tenant_id=tenant_id,
            hostname=f"{host_id}.corp",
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
        return self.register(auto_host)


def create_m1_service(host_repo: Any | None = None) -> M1OrchestrationService:
    rollback_state_store = PostgresRollbackStateStore()
    executor = KubernetesExecutor(
        rollback_state_store=rollback_state_store,
    )
    task_repository = PostgresTaskRepository()

    task_state_machine = TaskStateMachine(
        repository=task_repository,
    )
    simulation_service = SimulationService()
    risk_engine = RiskEngine()
    policy_engine = PolicyEngine()
    approval_service = ApprovalService(
        repository=PostgresApprovalRepository(),
    )

    if host_repo is None:
        import os
        repo_type = os.getenv("JARVIS_HOST_REPOSITORY_TYPE", "").lower()
        if repo_type == "postgres":
            try:
                from jarvis.host.postgres_repository import PostgresHostRepository
                host_repo = PostgresHostRepository()
            except Exception:
                host_repo = AutoProvisioningHostRepository()
        else:
            host_repo = AutoProvisioningHostRepository()

    host_resolver = HostResolver(host_repo)
    auth_evaluator = HostAuthorizationEvaluator()
    signing_key = ed25519.Ed25519PrivateKey.generate()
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
        transport_adapter=SimulatedHostTransportAdapter(),
        signing_key=signing_key,
        public_key_id="key-2026-ops",
    )

    controller = ExecutionController(
        executor,
        idempotency_store=PostgresIdempotencyStore(),
        task_repository=task_repository,
        host_dispatcher=host_dispatcher,
        allow_simulated_host_execution=True,
    )

    return M1OrchestrationService(
        planner=DeterministicPlanner(),
        risk_engine=risk_engine,
        policy_engine=policy_engine,
        approval_service=approval_service,
        execution_controller=controller,
        task_state_machine=task_state_machine,
        simulation_service=simulation_service,
        recovery_evaluator=RecoveryEvaluator(),
    )