import pytest
from pydantic import ValidationError

from jarvis.domain.rollback import RollbackState


def test_existing_workload_requires_deployment_snapshot():
    state = RollbackState(
        state_ref="task-001:action-001:rollback-state",
        workload_existed=True,
        deployment={
            "metadata": {
                "name": "jarvis-demo",
            },
            "spec": {
                "replicas": 2,
            },
        },
    )

    assert state.state_ref == "task-001:action-001:rollback-state"
    assert state.workload_existed is True
    assert state.deployment is not None


def test_nonexistent_workload_can_have_no_deployment_snapshot():
    state = RollbackState(
        state_ref="task-001:action-001:rollback-state",
        workload_existed=False,
        deployment=None,
    )

    assert state.workload_existed is False
    assert state.deployment is None


def test_rollback_state_requires_state_ref():
    with pytest.raises(ValidationError):
        RollbackState(
            workload_existed=False,
            deployment=None,
        )


def test_rollback_state_requires_non_empty_state_ref():
    with pytest.raises(ValidationError):
        RollbackState(
            state_ref="",
            workload_existed=False,
            deployment=None,
        )
