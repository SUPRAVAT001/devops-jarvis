import pytest
from sqlalchemy import text

from jarvis.db.session import SessionLocal
from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.execution.postgres_idempotency import (
    PostgresIdempotencyStore,
)


@pytest.fixture(autouse=True)
def clean_database():
    with SessionLocal() as session:
        session.execute(text("TRUNCATE TABLE idempotency_records CASCADE"))
        session.commit()

    yield

    with SessionLocal() as session:
        session.execute(text("TRUNCATE TABLE idempotency_records CASCADE"))
        session.commit()


@pytest.fixture
def store():
    return PostgresIdempotencyStore()


def make_result() -> ExecutionResult:
    return ExecutionResult(
        task_id="task-001",
        action_id="action-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployment succeeded.",
    )


def test_save_and_get_result(store):
    result = make_result()

    store.save(
        "task-001:action-001",
        result,
        tenant_id="tenant-001",
    )

    stored = store.get(
        "task-001:action-001",
        tenant_id="tenant-001",
    )

    assert stored == result


def test_get_returns_none_for_missing_key(store):
    assert (
        store.get(
            "missing-key",
            tenant_id="tenant-001",
        )
        is None
    )


def test_get_rejects_wrong_tenant(store):
    result = make_result()

    store.save(
        "shared-key",
        result,
        tenant_id="tenant-001",
    )

    assert (
        store.get(
            "shared-key",
            tenant_id="tenant-002",
        )
        is None
    )


def test_result_survives_store_instance_boundary():
    result = make_result()

    first_store = PostgresIdempotencyStore()
    first_store.save(
        "persistent-key",
        result,
        tenant_id="tenant-001",
    )

    second_store = PostgresIdempotencyStore()

    stored = second_store.get(
        "persistent-key",
        tenant_id="tenant-001",
    )

    assert stored == result