from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.execution.idempotency import InMemoryIdempotencyStore


def make_result() -> ExecutionResult:
    return ExecutionResult(
        task_id="task-001",
        action_id="action-001",
        tenant_id="tenant-001",
        status=ExecutionStatus.SUCCEEDED,
        message="Deployment succeeded.",
    )


def test_missing_key_returns_none():
    store = InMemoryIdempotencyStore()
    assert store.get("missing-key", tenant_id="tenant-001") is None


def test_saved_result_can_be_retrieved():
    store = InMemoryIdempotencyStore()
    result = make_result()

    store.save(
        "task-001:deployment",
        result,
        tenant_id="tenant-001",
    )

    assert store.get(
        "task-001:deployment",
        tenant_id="tenant-001",
    ) == result


def test_different_keys_have_independent_results():
    store = InMemoryIdempotencyStore()
    result = make_result()

    store.save(
        "key-001",
        result,
        tenant_id="tenant-001",
    )

    assert store.get(
        "key-001",
        tenant_id="tenant-001",
    ) == result

    assert store.get(
        "key-002",
        tenant_id="tenant-001",
    ) is None

def test_same_key_is_isolated_between_tenants():
    store = InMemoryIdempotencyStore()
    result = make_result()

    store.save(
        "shared-key",
        result,
        tenant_id="tenant-001",
    )

    assert store.get(
        "shared-key",
        tenant_id="tenant-001",
    ) == result

    assert store.get(
        "shared-key",
        tenant_id="tenant-002",
    ) is None

def test_same_key_is_isolated_between_tenants():
    store = InMemoryIdempotencyStore()
    result = make_result()

    store.save("shared-key", result, tenant_id="tenant-001")

    assert store.get("shared-key", tenant_id="tenant-001") == result
    assert store.get("shared-key", tenant_id="tenant-002") is None