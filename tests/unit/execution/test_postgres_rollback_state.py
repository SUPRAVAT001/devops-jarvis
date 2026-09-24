import pytest
from sqlalchemy import text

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


@pytest.fixture
def store():
    return PostgresRollbackStateStore()


def make_state(
    state_ref: str = "task-001:action-001:rollback-state",
) -> RollbackState:
    return RollbackState(
        state_ref=state_ref,
        workload_existed=True,
        deployment={
            "metadata": {
                "name": "jarvis-demo",
            },
        },
    )


def test_save_and_get_state(store):
    state = make_state()

    store.save(
        state,
        tenant_id="tenant-001",
    )

    stored = store.get(
        state.state_ref,
        tenant_id="tenant-001",
    )

    assert stored == state


def test_get_returns_none_for_missing_state(store):
    assert (
        store.get(
            "missing-state",
            tenant_id="tenant-001",
        )
        is None
    )


def test_get_rejects_wrong_tenant(store):
    state = make_state()

    store.save(
        state,
        tenant_id="tenant-001",
    )

    assert (
        store.get(
            state.state_ref,
            tenant_id="tenant-002",
        )
        is None
    )