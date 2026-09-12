import pytest

from jarvis.domain.task import InvalidTaskTransition, TaskState
from jarvis.tasks.state_machine import (
    TaskNotFoundError,
    TaskStateMachine,
)


def make_state_machine() -> TaskStateMachine:
    return TaskStateMachine()


def test_create_task_starts_in_received_state():
    state_machine = make_state_machine()

    task = state_machine.create_task(
        task_id="task-001",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    assert task.task_id == "task-001"
    assert task.tenant_id == "tenant-001"
    assert task.user_id == "user-001"
    assert task.state == TaskState.RECEIVED


def test_created_task_can_be_retrieved():
    state_machine = make_state_machine()

    state_machine.create_task(
        task_id="task-001",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    task = state_machine.get_task("task-001", tenant_id="tenant-001")

    assert task.task_id == "task-001"
    assert task.tenant_id == "tenant-001"

    assert task.user_id == "user-001"


def test_missing_task_raises_error():
    state_machine = make_state_machine()

    with pytest.raises(TaskNotFoundError):
        state_machine.get_task("missing-task", tenant_id="tenant-001")



def test_duplicate_task_is_rejected():
    state_machine = make_state_machine()

    state_machine.create_task(
        task_id="task-001",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    with pytest.raises(ValueError):
        state_machine.create_task(
            task_id="task-001",
            tenant_id="tenant-001",
            user_id="user-001",
        )


def test_transition_updates_task_state():
    state_machine = make_state_machine()

    state_machine.create_task(
        task_id="task-001",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    task = state_machine.transition(
        "task-001",
        TaskState.PARSING_INTENT,
        tenant_id="tenant-001",

    )

    assert task.state == TaskState.PARSING_INTENT

    assert state_machine.get_task("task-001", tenant_id="tenant-001").state == TaskState.PARSING_INTENT


def test_invalid_transition_is_rejected():
    state_machine = make_state_machine()

    state_machine.create_task(
        task_id="task-001",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    with pytest.raises(InvalidTaskTransition):
        state_machine.transition(
            "task-001",
            TaskState.SUCCESS,

            tenant_id="tenant-001",
        )


def test_transition_missing_task_is_rejected():
    state_machine = make_state_machine()

    with pytest.raises(TaskNotFoundError):
        state_machine.transition(
            "missing-task",
            TaskState.PARSING_INTENT,

            tenant_id="tenant-001",
        )
