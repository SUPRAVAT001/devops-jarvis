import pytest
from sqlalchemy import text

from jarvis.audit.repository import PostgresAuditRepository
from jarvis.db.session import SessionLocal
from jarvis.domain.task import Task, TaskState
from jarvis.tasks.postgres_repository import PostgresTaskRepository


@pytest.fixture(autouse=True)
def clean_database():
    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE task_state_transitions, tasks CASCADE"
            )
        )
        session.commit()

    yield

    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE task_state_transitions, tasks CASCADE"
            )
        )
        session.commit()


@pytest.fixture
def task_repository() -> PostgresTaskRepository:
    return PostgresTaskRepository()


@pytest.fixture
def audit_repository() -> PostgresAuditRepository:
    return PostgresAuditRepository()


def make_task() -> Task:
    return Task(
        task_id="audit-task-001",
        tenant_id="tenant-a",
        user_id="user-a",
    )


def test_get_task_events_returns_state_transition(
    task_repository: PostgresTaskRepository,
    audit_repository: PostgresAuditRepository,
) -> None:
    task = make_task()
    task_repository.create(task)

    task.transition_to(TaskState.PARSING_INTENT)

    task_repository.update(
        task,
        previous_state=TaskState.RECEIVED,
        reason="starting intent parsing",
    )

    events = audit_repository.get_task_events(
        task.task_id,
        tenant_id=task.tenant_id,
        actor=task.user_id,
    )

    assert len(events) == 1
    assert events[0].event_type == "task.state_transition"
    assert events[0].actor == "user-a"
    assert events[0].payload == {
        "from_state": "received",
        "to_state": "parsing_intent",
        "reason": "starting intent parsing",
    }


def test_get_task_events_returns_empty_for_no_history(
    task_repository: PostgresTaskRepository,
    audit_repository: PostgresAuditRepository,
) -> None:
    task = make_task()
    task_repository.create(task)

    events = audit_repository.get_task_events(
        task.task_id,
        tenant_id=task.tenant_id,
        actor=task.user_id,
    )

    assert events == []


def test_get_task_events_enforces_tenant_boundary(
    task_repository: PostgresTaskRepository,
    audit_repository: PostgresAuditRepository,
) -> None:
    task = make_task()
    task_repository.create(task)

    task.transition_to(TaskState.PARSING_INTENT)

    task_repository.update(
        task,
        previous_state=TaskState.RECEIVED,
    )

    events = audit_repository.get_task_events(
        task.task_id,
        tenant_id="tenant-b",
        actor="user-b",
    )

    assert events == []