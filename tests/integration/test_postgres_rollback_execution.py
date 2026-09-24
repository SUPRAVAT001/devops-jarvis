import pytest
from sqlalchemy import text
from unittest.mock import MagicMock, patch

from jarvis.domain.actions import RollbackAction
from jarvis.domain.execution import ExecutionStatus
from jarvis.execution.kubernetes_executor import KubernetesExecutor

from jarvis.db.session import SessionLocal
from jarvis.domain.rollback import RollbackState
from jarvis.execution.postgres_rollback_state import (
    PostgresRollbackStateStore,
)


@pytest.fixture(autouse=True)
def clean_database():
    with SessionLocal() as session:
        session.execute(text("TRUNCATE TABLE rollback_states CASCADE"))
        session.commit()

    yield

    with SessionLocal() as session:
        session.execute(text("TRUNCATE TABLE rollback_states CASCADE"))
        session.commit()


def test_rollback_state_survives_store_instance_boundary():
    state = RollbackState(
        state_ref="task-001:action-001:tenant-001:rollback-state",
        workload_existed=True,
        deployment={
            "metadata": {
                "name": "jarvis-demo",
            },
        },
    )

    first_store = PostgresRollbackStateStore()
    first_store.save(
        state,
        tenant_id="tenant-001",
    )

    second_store = PostgresRollbackStateStore()
    restored_state = second_store.get(
        state.state_ref,
        tenant_id="tenant-001",
    )

    assert restored_state == state


@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_rolls_back_using_persisted_postgres_state(
    mock_load_config,
):
    forward_state = RollbackState(
        state_ref="task-002:action-002:tenant-001:rollback-state",
        workload_existed=True,
        deployment={
            "metadata": {
                "name": "jarvis-demo",
            },
            "spec": {
                "replicas": 2,
            },
        },
    )

    # First executor represents the forward execution process.
    first_store = PostgresRollbackStateStore()
    first_store.save(
        forward_state,
        tenant_id="tenant-001",
    )

    # A new store represents a later process/execution boundary.
    second_store = PostgresRollbackStateStore()

    executor = KubernetesExecutor(
        rollback_state_store=second_store,
    )

    executor._core_api = MagicMock()
    executor._apps_api = MagicMock()

    rollback_action = RollbackAction(
        action_id="rollback-002",
        task_id="task-002",
        tenant_id="tenant-001",
        cluster="minikube",
        namespace="jarvis-test",
        workload_name="jarvis-demo",
        source_action_id="action-002",
        rollback_state_ref=forward_state.state_ref,
        idempotency_key="task-002:rollback-002",
    )

    result = executor.execute(rollback_action)

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "restored successfully" in result.message

    executor._apps_api.replace_namespaced_deployment.assert_called_once_with(
        name="jarvis-demo",
        namespace="jarvis-test",
        body=forward_state.deployment,
    )