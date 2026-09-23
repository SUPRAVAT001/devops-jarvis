import pytest
from jarvis.tasks.repository import InMemoryTaskRepository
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
def test_crash_recovery_can_fail_executing_task():
    state_machine = make_state_machine()

    state_machine.create_task(
        task_id="task-001",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    state_machine.transition(
        "task-001",
        TaskState.PARSING_INTENT,
        tenant_id="tenant-001",
    )
    state_machine.transition(
        "task-001",
        TaskState.INTENT_PARSED,
        tenant_id="tenant-001",
    )
    state_machine.transition(
        "task-001",
        TaskState.ASSESSING_REQUEST_RISK,
        tenant_id="tenant-001",
    )
    state_machine.transition(
        "task-001",
        TaskState.REQUEST_RISK_ASSESSED,
        tenant_id="tenant-001",
    )
    state_machine.transition(
        "task-001",
        TaskState.PLANNING,
        tenant_id="tenant-001",
    )
    state_machine.transition(
        "task-001",
        TaskState.PLAN_READY,
        tenant_id="tenant-001",
    )
    state_machine.transition(
        "task-001",
        TaskState.ASSESSING_PLAN_RISK,
        tenant_id="tenant-001",
    )
    state_machine.transition(
        "task-001",
        TaskState.PLAN_RISK_ASSESSED,
        tenant_id="tenant-001",
    )
    state_machine.transition(
        "task-001",
        TaskState.CHECKING_POLICY,
        tenant_id="tenant-001",
    )
    state_machine.transition(
        "task-001",
        TaskState.POLICY_PASSED,
        tenant_id="tenant-001",
    )
    state_machine.transition(
        "task-001",
        TaskState.EXECUTING,
        tenant_id="tenant-001",
    )

    recovered = state_machine.transition(
        "task-001",
        TaskState.FAILED,
        tenant_id="tenant-001",
        reason="Task marked failed during crash recovery.",
    )

    assert recovered.state == TaskState.FAILED
    assert (
        state_machine.get_task(
            "task-001",
            tenant_id="tenant-001",
        ).state
        == TaskState.FAILED
    )


def test_crash_recovery_cannot_fail_rolling_back_task():
    state_machine = make_state_machine()

    state_machine.create_task(
        task_id="task-rollback",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    # Move through the minimum valid path to ROLLING_BACK.
    states = [
        TaskState.PARSING_INTENT,
        TaskState.INTENT_PARSED,
        TaskState.ASSESSING_REQUEST_RISK,
        TaskState.REQUEST_RISK_ASSESSED,
        TaskState.PLANNING,
        TaskState.PLAN_READY,
        TaskState.ASSESSING_PLAN_RISK,
        TaskState.PLAN_RISK_ASSESSED,
        TaskState.CHECKING_POLICY,
        TaskState.POLICY_PASSED,
        TaskState.EXECUTING,
        TaskState.ROLLING_BACK,
    ]

    for state in states:
        state_machine.transition(
            "task-rollback",
            state,
            tenant_id="tenant-001",
        )

    with pytest.raises(InvalidTaskTransition):
        state_machine.transition(
            "task-rollback",
            TaskState.FAILED,
            tenant_id="tenant-001",
            reason="Task marked failed during crash recovery.",
        )



def test_task_can_be_marked_failed_during_crash_recovery():
    state_machine = make_state_machine()

    state_machine.create_task(
        task_id="task-rollback",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    states = [
        TaskState.PARSING_INTENT,
        TaskState.INTENT_PARSED,
        TaskState.ASSESSING_REQUEST_RISK,
        TaskState.REQUEST_RISK_ASSESSED,
        TaskState.PLANNING,
        TaskState.PLAN_READY,
        TaskState.ASSESSING_PLAN_RISK,
        TaskState.PLAN_RISK_ASSESSED,
        TaskState.CHECKING_POLICY,
        TaskState.POLICY_PASSED,
        TaskState.EXECUTING,
        TaskState.ROLLING_BACK,
    ]

    for state in states:
        state_machine.transition(
            "task-rollback",
            state,
            tenant_id="tenant-001",
        )

    task = state_machine.get_task(
        "task-rollback",
        tenant_id="tenant-001",
    )

    task.mark_failed_during_recovery(
        "Task marked failed during crash recovery.",
    )

    assert task.state == TaskState.FAILED

def test_mark_failed_during_recovery_rejects_waiting_task():
    state_machine = make_state_machine()

    state_machine.create_task(
        task_id="task-waiting",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    task = state_machine.get_task(
        "task-waiting",
        tenant_id="tenant-001",
    )
    task.state = TaskState.AWAITING_APPROVAL

    with pytest.raises(InvalidTaskTransition):
        task.mark_failed_during_recovery(
            "Task marked failed during crash recovery.",
        )


def test_mark_failed_during_recovery_rejects_terminal_task():
    state_machine = make_state_machine()

    state_machine.create_task(
        task_id="task-terminal",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    task = state_machine.get_task(
        "task-terminal",
        tenant_id="tenant-001",
    )
    task.state = TaskState.CANCELLED

    with pytest.raises(InvalidTaskTransition):
        task.mark_failed_during_recovery(
            "Task marked failed during crash recovery.",
        )

def test_recover_interrupted_tasks_marks_recoverable_tasks_failed():
    repository = InMemoryTaskRepository()
    state_machine = TaskStateMachine(repository=repository)

    task = state_machine.create_task(
        task_id="task-interrupted",
        tenant_id="tenant-001",
        user_id="user-001",
    )

    task.state = TaskState.ROLLING_BACK

    recovered = state_machine.recover_interrupted_tasks(
        tenant_id="tenant-001",
    )

    assert [item.task_id for item in recovered] == ["task-interrupted"]

    stored = state_machine.get_task(
        "task-interrupted",
        tenant_id="tenant-001",
    )

    assert stored.state == TaskState.FAILED
    assert stored.error == "Task marked failed during crash recovery."