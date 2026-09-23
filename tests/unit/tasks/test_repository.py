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

def test_recoverable_tasks_excludes_waiting_and_terminal_tasks():
    repository = InMemoryTaskRepository()

    executing_task = make_task("task-executing")
    executing_task.state = TaskState.EXECUTING
    repository.create(executing_task)

    waiting_task = make_task("task-waiting")
    waiting_task.state = TaskState.AWAITING_APPROVAL
    repository.create(waiting_task)

    terminal_task = make_task("task-terminal")
    terminal_task.state = TaskState.CANCELLED
    repository.create(terminal_task)

    recoverable = repository.recoverable_tasks(
        tenant_id="tenant-1",
    )

    assert [task.task_id for task in recoverable] == ["task-executing"]

def test_recoverable_tasks_without_tenant_scope_returns_all_tenants():
    repository = InMemoryTaskRepository()

    task_a = make_task("task-tenant-a")
    task_a.tenant_id = "tenant-a"
    task_a.state = TaskState.EXECUTING
    repository.create(task_a)

    task_b = make_task("task-tenant-b")
    task_b.tenant_id = "tenant-b"
    task_b.state = TaskState.ROLLING_BACK
    repository.create(task_b)

    recovered = repository.recoverable_tasks()

    assert [task.task_id for task in recovered] == [
        "task-tenant-a",
        "task-tenant-b",
    ]