import pytest
from sqlalchemy import text
from unittest.mock import patch
from jarvis.tasks.state_machine import TaskStateMachine
from uuid import uuid4

from jarvis.domain.actions import DeploymentAction, RollbackAction , ActionSchema
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType

from jarvis.db.session import SessionLocal
from jarvis.domain.task import Task, TaskState
from jarvis.tasks.postgres_repository import PostgresTaskRepository

def make_task(task_id: str = "task-pg-1") -> Task :
    return Task(
        task_id=task_id,
        tenant_id="tenant-001",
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


def test_create_and_get_task(repository: PostgresTaskRepository):
    task = make_task()

    created = repository.create(task)
    stored = repository.get(task.task_id, tenant_id=task.tenant_id)

    assert created.task_id == task.task_id
    assert stored.task_id == task.task_id
    assert stored.tenant_id == task.tenant_id
    assert stored.user_id == task.user_id
    assert stored.state == TaskState.RECEIVED

def test_create_and_get_task_preserves_execution_context(
    repository: PostgresTaskRepository,
):
    task = make_task()

    action = DeploymentAction(
        action_id="action-deploy-1",
        task_id=task.task_id,
        tenant_id=task.tenant_id,
        idempotency_key="idem-deploy-1",
        cluster="minikube",
        namespace="development",
        workload_name="demo-service",
        image_repository="nginx",
        image_tag="1.27",
        requested_by=uuid4(),
    )

    rollback = RollbackAction(
        action_id="action-rollback-1",
        task_id=task.task_id,
        tenant_id=task.tenant_id,
        idempotency_key="idem-rollback-1",
        cluster="minikube",
        namespace="development",
        workload_name="demo-service",
        source_action_id=action.action_id,
        rollback_state_ref=(
            f"{task.task_id}:{action.action_id}:rollback-state"
        ),
    )

    policy = PolicyDecision(
        decision=PolicyDecisionType.REQUIRE_APPROVAL,
        reasons=["Production deployment requires approval."],
        policy="m1-production-approval",
    )

    task.execution_context = {
        "actions": [action],
        "rollback_plan": [rollback],
        "policy_decision": policy,
    }

    repository.create(task)

    fresh_repository = PostgresTaskRepository()
    stored = fresh_repository.get(
        task.task_id,
        tenant_id=task.tenant_id,
    )

    assert stored.execution_context is not None
    assert len(stored.execution_context.actions) == 1
    assert isinstance(
        stored.execution_context.actions[0],
        DeploymentAction,
    )
    assert stored.execution_context.actions[0].action_id == action.action_id

    assert stored.execution_context.rollback_plan is not None
    assert len(stored.execution_context.rollback_plan) == 1
    assert isinstance(
        stored.execution_context.rollback_plan[0],
        RollbackAction,
    )
    assert (
        stored.execution_context.rollback_plan[0].source_action_id
        == action.action_id
    )

    assert (
        stored.execution_context.policy_decision.decision
        == PolicyDecisionType.REQUIRE_APPROVAL
    )

def test_exists_returns_true_for_existing_task(repository: PostgresTaskRepository):
    repository.create(make_task())

    assert repository.exists("task-pg-1", tenant_id="tenant-001") is True


def test_exists_returns_false_for_missing_task(repository: PostgresTaskRepository):
    assert repository.exists("missing-task", tenant_id="tenant-001") is False


def test_get_rejects_wrong_tenant(repository):
    task = make_task()
    repository.create(task)

    with pytest.raises(KeyError, match="Task not found"):
        repository.get(
            task.task_id,
            tenant_id="tenant-002",
        )

def test_update_rejects_wrong_tenant(repository):
    task = make_task()
    repository.create(task)

    wrong_tenant_task = Task(
        task_id=task.task_id,
        tenant_id="tenant-002",
        user_id="user-2",
    )
    wrong_tenant_task.transition_to(TaskState.PARSING_INTENT)

    with pytest.raises(KeyError, match="Task not found"):
        repository.update(
            wrong_tenant_task,
            previous_state=TaskState.RECEIVED,
        )

def test_duplicate_task_is_rejected(repository: PostgresTaskRepository):
    repository.create(make_task())

    with pytest.raises(ValueError, match="Task already exists"):
        repository.create(make_task())


def test_transition_updates_task_and_records_history(repository: PostgresTaskRepository):
    task = make_task()
    repository.create(task)

    task.transition_to(TaskState.PARSING_INTENT)

    repository.update(
        task,
        previous_state=TaskState.RECEIVED,
    )

    stored = repository.get(task.task_id, tenant_id=task.tenant_id)

    assert stored.state == TaskState.PARSING_INTENT

def test_recoverable_tasks_excludes_waiting_and_terminal_tasks(
    repository: PostgresTaskRepository,
):
    executing_task = make_task("task-executing")
    repository.create(executing_task)
    executing_task.transition_to(TaskState.PARSING_INTENT)
    repository.update(
        executing_task,
        previous_state=TaskState.RECEIVED,
    )
    executing_task.transition_to(TaskState.INTENT_PARSED)
    repository.update(
        executing_task,
        previous_state=TaskState.PARSING_INTENT,
    )
    executing_task.transition_to(TaskState.ASSESSING_REQUEST_RISK)
    repository.update(
        executing_task,
        previous_state=TaskState.INTENT_PARSED,
    )
    executing_task.transition_to(TaskState.REQUEST_RISK_ASSESSED)
    repository.update(
        executing_task,
        previous_state=TaskState.ASSESSING_REQUEST_RISK,
    )
    executing_task.transition_to(TaskState.PLANNING)
    repository.update(
        executing_task,
        previous_state=TaskState.REQUEST_RISK_ASSESSED,
    )
    executing_task.transition_to(TaskState.PLAN_READY)
    repository.update(
        executing_task,
        previous_state=TaskState.PLANNING,
    )
    executing_task.transition_to(TaskState.ASSESSING_PLAN_RISK)
    repository.update(
        executing_task,
        previous_state=TaskState.PLAN_READY,
    )
    executing_task.transition_to(TaskState.PLAN_RISK_ASSESSED)
    repository.update(
        executing_task,
        previous_state=TaskState.ASSESSING_PLAN_RISK,
    )
    executing_task.transition_to(TaskState.CHECKING_POLICY)
    repository.update(
        executing_task,
        previous_state=TaskState.PLAN_RISK_ASSESSED,
    )
    executing_task.transition_to(TaskState.POLICY_PASSED)
    repository.update(
        executing_task,
        previous_state=TaskState.CHECKING_POLICY,
    )
    executing_task.transition_to(TaskState.EXECUTING)
    repository.update(
        executing_task,
        previous_state=TaskState.POLICY_PASSED,
    )

    waiting_task = make_task("task-waiting")
    repository.create(waiting_task)
    waiting_task.transition_to(TaskState.PARSING_INTENT)
    repository.update(
        waiting_task,
        previous_state=TaskState.RECEIVED,
    )
    waiting_task.transition_to(TaskState.INTENT_PARSED)
    repository.update(
        waiting_task,
        previous_state=TaskState.PARSING_INTENT,
    )
    waiting_task.transition_to(TaskState.ASSESSING_REQUEST_RISK)
    repository.update(
        waiting_task,
        previous_state=TaskState.INTENT_PARSED,
    )
    waiting_task.transition_to(TaskState.REQUEST_RISK_ASSESSED)
    repository.update(
        waiting_task,
        previous_state=TaskState.ASSESSING_REQUEST_RISK,
    )
    waiting_task.transition_to(TaskState.PLANNING)
    repository.update(
        waiting_task,
        previous_state=TaskState.REQUEST_RISK_ASSESSED,
    )
    waiting_task.transition_to(TaskState.PLAN_READY)
    repository.update(
        waiting_task,
        previous_state=TaskState.PLANNING,
    )
    waiting_task.transition_to(TaskState.ASSESSING_PLAN_RISK)
    repository.update(
        waiting_task,
        previous_state=TaskState.PLAN_READY,
    )
    waiting_task.transition_to(TaskState.PLAN_RISK_ASSESSED)
    repository.update(
        waiting_task,
        previous_state=TaskState.ASSESSING_PLAN_RISK,
    )
    waiting_task.transition_to(TaskState.CHECKING_POLICY)
    repository.update(
        waiting_task,
        previous_state=TaskState.PLAN_RISK_ASSESSED,
    )
    waiting_task.transition_to(TaskState.POLICY_PASSED)
    repository.update(
        waiting_task,
        previous_state=TaskState.CHECKING_POLICY,
    )
    waiting_task.transition_to(TaskState.AWAITING_APPROVAL)
    repository.update(
        waiting_task,
        previous_state=TaskState.POLICY_PASSED,
    )

    terminal_task = make_task("task-terminal")
    repository.create(terminal_task)
    terminal_task.transition_to(TaskState.CANCELLED)
    repository.update(
        terminal_task,
        previous_state=TaskState.RECEIVED,
    )

    recoverable = repository.recoverable_tasks(
        tenant_id="tenant-001",
    )

    assert [task.task_id for task in recoverable] == ["task-executing"]

def test_transition_is_atomic_when_history_insert_fails(repository: PostgresTaskRepository):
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

    stored = repository.get(task.task_id, tenant_id=task.tenant_id)

    assert stored.state == TaskState.RECEIVED

def test_crash_recovery_records_failure_transition(
    repository: PostgresTaskRepository,
):
    task = make_task("task-recovery-history")
    repository.create(task)

    task.transition_to(TaskState.PARSING_INTENT)
    repository.update(
        task,
        previous_state=TaskState.RECEIVED,
    )

    task.transition_to(TaskState.INTENT_PARSED)
    repository.update(
        task,
        previous_state=TaskState.PARSING_INTENT,
    )

    task.transition_to(TaskState.ASSESSING_REQUEST_RISK)
    repository.update(
        task,
        previous_state=TaskState.INTENT_PARSED,
    )

    task.transition_to(TaskState.REQUEST_RISK_ASSESSED)
    repository.update(
        task,
        previous_state=TaskState.ASSESSING_REQUEST_RISK,
    )

    task.transition_to(TaskState.PLANNING)
    repository.update(
        task,
        previous_state=TaskState.REQUEST_RISK_ASSESSED,
    )

    task.transition_to(TaskState.PLAN_READY)
    repository.update(
        task,
        previous_state=TaskState.PLANNING,
    )

    task.transition_to(TaskState.ASSESSING_PLAN_RISK)
    repository.update(
        task,
        previous_state=TaskState.PLAN_READY,
    )

    task.transition_to(TaskState.PLAN_RISK_ASSESSED)
    repository.update(
        task,
        previous_state=TaskState.ASSESSING_PLAN_RISK,
    )

    task.transition_to(TaskState.CHECKING_POLICY)
    repository.update(
        task,
        previous_state=TaskState.PLAN_RISK_ASSESSED,
    )

    task.transition_to(TaskState.POLICY_PASSED)
    repository.update(
        task,
        previous_state=TaskState.CHECKING_POLICY,
    )

    task.transition_to(TaskState.EXECUTING)
    repository.update(
        task,
        previous_state=TaskState.POLICY_PASSED,
    )

    recovery_reason = "Task marked failed during crash recovery."
    previous_state = task.state

    task.mark_failed_during_recovery(recovery_reason)

    repository.update(
        task,
        previous_state=previous_state,
        reason=recovery_reason,
    )

    stored = repository.get(
        task.task_id,
        tenant_id=task.tenant_id,
    )

    assert stored.state == TaskState.FAILED
    assert stored.error == recovery_reason

def test_state_machine_recovers_interrupted_postgres_task(
    repository: PostgresTaskRepository,
):
    state_machine = TaskStateMachine(repository=repository)

    task = state_machine.create_task(
        task_id="task-pg-recovery",
        tenant_id="tenant-001",
        user_id="user-1",
    )

    # Simulate a task that was interrupted during execution.
    task.state = TaskState.EXECUTING
    repository.update(
        task,
        previous_state=TaskState.RECEIVED,
    )

    recovered = state_machine.recover_interrupted_tasks(
        tenant_id="tenant-001",
    )

    assert [item.task_id for item in recovered] == [
        "task-pg-recovery",
    ]

    stored = repository.get(
        "task-pg-recovery",
        tenant_id="tenant-001",
    )

    assert stored.state == TaskState.FAILED
    assert stored.error == "Task marked failed during crash recovery."