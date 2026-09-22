from jarvis.domain.rollback import RollbackState
from jarvis.execution.rollback_state import InMemoryRollbackStateStore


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


def test_missing_state_returns_none():
    store = InMemoryRollbackStateStore()

    assert store.get("missing-state") is None


def test_saved_state_can_be_retrieved():
    store = InMemoryRollbackStateStore()
    state = make_state()

    store.save(state)

    assert store.get(state.state_ref) == state


def test_different_state_refs_are_isolated():
    store = InMemoryRollbackStateStore()

    first = make_state("state-001")
    second = make_state("state-002")

    store.save(first)
    store.save(second)

    assert store.get("state-001") == first
    assert store.get("state-002") == second
