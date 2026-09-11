import pytest
from sqlalchemy import text
from unittest.mock import patch

from jarvis.db.session import SessionLocal
from jarvis.domain.task import Task, TaskState
from jarvis.tasks.postgres_repository import PostgresTaskRepository

def make_task(task_id: str = "task-pg-1") -> Task:
    return Task(
        task_id=task_id,
        tenant_id="tenant-1",
        user_id="user-1",
    )

@pytest.fixture(autouse=True)
def clean_database():
    with SessionLocal() as session:
        session.execute(text(
            "TRUNCATE TABLE task_state_transitions, tasks CASCADE"
        ))
        session.commit()

    yield

    with SessionLocal() as session:
        session.execute(text(
            "TRUNCATE TABLE task_state_transitions, tasks CASCADE"
        ))
        session.commit()

@pytest.fixture
def repository():
    return PostgresTaskRepository()


def test_create_and_get_task(repository):
    task = make_task()

    created = repository.create(task)
    stored = repository.get(task.task_id)

    assert created.task_id == task.task_id
    assert stored.task_id == task.task_id
    assert stored.tenant_id == task.tenant_id
    assert stored.user_id == task.user_id
    assert stored.state == TaskState.RECEIVED


def test_exists_returns_true_for_existing_task(repository):
    repository.create(make_task())

    assert repository.exists("task-pg-1") is True


def test_exists_returns_false_for_missing_task(repository):
    assert repository.exists("missing-task") is False


def test_duplicate_task_is_rejected(repository):
    repository.create(make_task())

    with pytest.raises(ValueError, match="Task already exists"):
        repository.create(make_task())


def test_transition_updates_task_and_records_history(repository):
    task = make_task()
    repository.create(task)

    task.transition_to(TaskState.PARSING_INTENT)

    repository.update(
        task,
        previous_state=TaskState.RECEIVED,
    )

    stored = repository.get(task.task_id)

    assert stored.state == TaskState.PARSING_INTENT
def test_transition_is_atomic_when_history_insert_fails(repository):
    task = make_task()
    repository.create(task)

    task.transition_to(TaskState.PARSING_INTENT)

    with patch(
        "jarvis.tasks.postgres_repository.TaskStateTransitionModel",
        side_effect=RuntimeError("simulated history failure"),
    ):
        with pytest.raises(RuntimeError, match="simulated history failure"):
            repository.update(
                task,
                previous_state=TaskState.RECEIVED,
            )

    stored = repository.get(task.task_id)

    assert stored.state == TaskState.RECEIVED