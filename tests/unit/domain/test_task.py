import pytest
from pydantic import ValidationError

from jarvis.domain.task import (
    InvalidTaskTransition,
    Task,
    TaskState,
)


def make_task() -> Task:
    return Task(
        task_id="task-001",
        tenant_id="tenant-001",
        user_id="user-001",
    )


def test_task_defaults_to_received():
    task = make_task()

    assert task.state == TaskState.RECEIVED
    assert task.attempt == 0
    assert task.current_step is None
    assert task.error is None


def test_task_can_transition_through_happy_path():
    task = make_task()

    task.transition_to(TaskState.PARSING_INTENT)
    task.transition_to(TaskState.INTENT_PARSED)
    task.transition_to(TaskState.ASSESSING_REQUEST_RISK)
    task.transition_to(TaskState.REQUEST_RISK_ASSESSED)
    task.transition_to(TaskState.PLANNING)
    task.transition_to(TaskState.PLAN_READY)
    task.transition_to(TaskState.ASSESSING_PLAN_RISK)
    task.transition_to(TaskState.PLAN_RISK_ASSESSED)
    task.transition_to(TaskState.CHECKING_POLICY)
    task.transition_to(TaskState.POLICY_PASSED)
    task.transition_to(TaskState.SIMULATING)
    task.transition_to(TaskState.SIMULATION_PASSED)
    task.transition_to(TaskState.EXECUTING)
    task.transition_to(TaskState.VERIFYING)
    task.transition_to(TaskState.SUCCESS)

    assert task.state == TaskState.SUCCESS


def test_task_rejects_invalid_transition():
    task = make_task()

    with pytest.raises(InvalidTaskTransition):
        task.transition_to(TaskState.SUCCESS)


def test_task_can_be_cancelled_before_execution():
    task = make_task()

    task.transition_to(TaskState.PARSING_INTENT)
    task.transition_to(TaskState.CANCELLED)

    assert task.state == TaskState.CANCELLED


def test_task_can_reach_intent_failed():
    task = make_task()

    task.transition_to(TaskState.PARSING_INTENT)
    task.transition_to(TaskState.INTENT_FAILED)

    assert task.state == TaskState.INTENT_FAILED


def test_task_can_reach_planning_failed():
    task = make_task()

    task.transition_to(TaskState.PARSING_INTENT)
    task.transition_to(TaskState.INTENT_PARSED)
    task.transition_to(TaskState.ASSESSING_REQUEST_RISK)
    task.transition_to(TaskState.REQUEST_RISK_ASSESSED)
    task.transition_to(TaskState.PLANNING)
    task.transition_to(TaskState.PLANNING_FAILED)

    assert task.state == TaskState.PLANNING_FAILED


def test_task_can_follow_approval_path():
    task = make_task()

    task.transition_to(TaskState.PARSING_INTENT)
    task.transition_to(TaskState.INTENT_PARSED)
    task.transition_to(TaskState.ASSESSING_REQUEST_RISK)
    task.transition_to(TaskState.REQUEST_RISK_ASSESSED)
    task.transition_to(TaskState.PLANNING)
    task.transition_to(TaskState.PLAN_READY)
    task.transition_to(TaskState.ASSESSING_PLAN_RISK)
    task.transition_to(TaskState.PLAN_RISK_ASSESSED)
    task.transition_to(TaskState.CHECKING_POLICY)
    task.transition_to(TaskState.POLICY_PASSED)
    task.transition_to(TaskState.AWAITING_APPROVAL)
    task.transition_to(TaskState.APPROVED)
    task.transition_to(TaskState.SIMULATING)

    assert task.state == TaskState.SIMULATING


def test_task_can_follow_rollback_path():
    task = make_task()

    task.transition_to(TaskState.PARSING_INTENT)
    task.transition_to(TaskState.INTENT_PARSED)
    task.transition_to(TaskState.ASSESSING_REQUEST_RISK)
    task.transition_to(TaskState.REQUEST_RISK_ASSESSED)
    task.transition_to(TaskState.PLANNING)
    task.transition_to(TaskState.PLAN_READY)
    task.transition_to(TaskState.ASSESSING_PLAN_RISK)
    task.transition_to(TaskState.PLAN_RISK_ASSESSED)
    task.transition_to(TaskState.CHECKING_POLICY)
    task.transition_to(TaskState.POLICY_PASSED)
    task.transition_to(TaskState.SIMULATING)
    task.transition_to(TaskState.SIMULATION_PASSED)
    task.transition_to(TaskState.EXECUTING)
    task.transition_to(TaskState.ROLLING_BACK)
    task.transition_to(TaskState.ROLLED_BACK)

    assert task.state == TaskState.ROLLED_BACK


def test_task_can_reach_execution_timeout_then_rollback():
    task = make_task()

    task.transition_to(TaskState.PARSING_INTENT)
    task.transition_to(TaskState.INTENT_PARSED)
    task.transition_to(TaskState.ASSESSING_REQUEST_RISK)
    task.transition_to(TaskState.REQUEST_RISK_ASSESSED)
    task.transition_to(TaskState.PLANNING)
    task.transition_to(TaskState.PLAN_READY)
    task.transition_to(TaskState.ASSESSING_PLAN_RISK)
    task.transition_to(TaskState.PLAN_RISK_ASSESSED)
    task.transition_to(TaskState.CHECKING_POLICY)
    task.transition_to(TaskState.POLICY_PASSED)
    task.transition_to(TaskState.SIMULATING)
    task.transition_to(TaskState.SIMULATION_PASSED)
    task.transition_to(TaskState.EXECUTING)
    task.transition_to(TaskState.EXECUTION_TIMED_OUT)
    task.transition_to(TaskState.ROLLING_BACK)
    task.transition_to(TaskState.ROLLBACK_FAILED)

    assert task.state == TaskState.ROLLBACK_FAILED


def test_task_requires_identity_fields():
    with pytest.raises(ValidationError):
        Task(
            task_id="task-001",
            tenant_id="tenant-001",
        )


def test_task_rejects_negative_attempt():
    with pytest.raises(ValidationError):
        Task(
            task_id="task-001",
            tenant_id="tenant-001",
            user_id="user-001",
            attempt=-1,
        )
