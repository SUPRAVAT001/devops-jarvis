from jarvis.application import create_m1_service
from jarvis.approval.postgres_repository import PostgresApprovalRepository
from jarvis.execution.postgres_idempotency import PostgresIdempotencyStore
from jarvis.execution.postgres_rollback_state import PostgresRollbackStateStore
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.tasks.postgres_repository import PostgresTaskRepository


def test_production_factory_composes_durable_stores() -> None:
    """Verify that create_m1_service wires durable PostgreSQL implementations."""
    service = create_m1_service()

    assert isinstance(service, M1OrchestrationService)

    # 1. Task Repository
    assert isinstance(service.task_state_machine._repository, PostgresTaskRepository)

    # 2. Approval Repository
    assert isinstance(service._approval_service._repository, PostgresApprovalRepository)

    # 3. Idempotency Store
    assert isinstance(
        service._execution_controller._idempotency_store,
        PostgresIdempotencyStore,
    )

    # 4. Rollback State Store
    assert isinstance(
        service._execution_controller._executor._rollback_state_store,
        PostgresRollbackStateStore,
    )

    # 5. Task Repository on Controller
    assert isinstance(
        service._execution_controller._task_repository,
        PostgresTaskRepository,
    )
