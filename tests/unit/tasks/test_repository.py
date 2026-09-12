import pytest

from jarvis.domain.task import Task, TaskState
from jarvis.tasks.repository import InMemoryTaskRepository
from tests.unit.tasks.test_postgres_repository import repository


def make_task(task_id: str = "task-1") -> Task:
    return Task(
        task_id=task_id,
        tenant_id="tenant-1",
        user_id="user-1",
    )


def test_create_and_get_task():
    repository = InMemoryTaskRepository()
    task = make_task()

    created = repository.create(task)

    assert created is task
    assert repository.get("task-1", tenant_id="tenant-1") is task


def test_exists_returns_true_for_existing_task():
    repository = InMemoryTaskRepository()
    repository.create(make_task())

    assert repository.exists(
        "task-1",
        tenant_id="tenant-1",
    ) is True


def test_exists_returns_false_for_missing_task():
    repository = InMemoryTaskRepository()

    assert repository.exists(
        "missing-task",
        tenant_id="tenant-1",
    ) is False

def test_duplicate_task_is_rejected():
    repository = InMemoryTaskRepository()
    repository.create(make_task())

    with pytest.raises(ValueError, match="Task already exists"):
        repository.create(make_task())


def test_missing_task_raises_key_error():
    repository = InMemoryTaskRepository()

    with pytest.raises(KeyError, match="Task not found"):
        repository.get(
        "missing-task",
        tenant_id="tenant-1",
    )


def test_repository_preserves_task_state_changes():
    repository = InMemoryTaskRepository()
    task = make_task()

    repository.create(task)
    task.transition_to(TaskState.PARSING_INTENT)

    stored = repository.get(
        "task-1",
        tenant_id="tenant-1",
    )

    assert stored.state == TaskState.PARSING_INTENT


def test_repository_can_store_multiple_tasks():
    repository = InMemoryTaskRepository()

    repository.create(make_task("task-1"))
    repository.create(make_task("task-2"))

    assert repository.get(
        "task-1",
        tenant_id="tenant-1",
    ).task_id == "task-1"

    assert repository.get(
        "task-2",
        tenant_id="tenant-1",
    ).task_id == "task-2"

def test_task_cannot_be_retrieved_by_wrong_tenant():
    repository = InMemoryTaskRepository()
    repository.create(make_task())

    with pytest.raises(KeyError, match="Task not found: task-1 for tenant: tenant-2"):
        repository.get(
            "task-1",
            tenant_id="tenant-2",
        )