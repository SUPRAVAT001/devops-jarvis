from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.execution.idempotency import InMemoryIdempotencyStore


def make_result() -> ExecutionResult:
    return ExecutionResult(
        task_id="task-001",
        action_id="action-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployment succeeded.",
    )


def test_missing_key_returns_none():
    store = InMemoryIdempotencyStore()

    assert store.get("missing-key") is None


def test_saved_result_can_be_retrieved():
    store = InMemoryIdempotencyStore()
    result = make_result()

    store.save("task-001:deployment", result)

    assert store.get("task-001:deployment") == result


def test_different_keys_have_independent_results():
    store = InMemoryIdempotencyStore()
    result = make_result()

    store.save("key-001", result)

    assert store.get("key-001") == result
    assert store.get("key-002") is None