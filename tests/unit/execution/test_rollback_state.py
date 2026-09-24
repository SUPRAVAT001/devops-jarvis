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

    assert store.get(
        "missing-state",
        tenant_id="tenant-a",
    ) is None


def test_saved_state_can_be_retrieved():
    store = InMemoryRollbackStateStore()
    state = make_state()

    store.save(
        state,
        tenant_id="tenant-a",
    )

    assert store.get(
        state.state_ref,
        tenant_id="tenant-a",
    ) == state


def test_different_state_refs_are_isolated():
    store = InMemoryRollbackStateStore()

    first = make_state("state-001")
    second = make_state("state-002")

    store.save(first, tenant_id="tenant-a")
    store.save(second, tenant_id="tenant-a")

    assert store.get("state-001", tenant_id="tenant-a") == first
    assert store.get("state-002", tenant_id="tenant-a") == second

def test_same_state_ref_isolated_by_tenant():
    store = InMemoryRollbackStateStore()

    tenant_a_state = make_state("shared-state-ref")
    tenant_b_state = make_state("shared-state-ref")

    store.save(tenant_a_state, tenant_id="tenant-a")
    store.save(tenant_b_state, tenant_id="tenant-b")

    assert store.get(
        "shared-state-ref",
        tenant_id="tenant-a",
    ) == tenant_a_state

    assert store.get(
        "shared-state-ref",
        tenant_id="tenant-b",
    ) == tenant_b_state

def test_tenant_cannot_read_another_tenants_state():
    store = InMemoryRollbackStateStore()
    state = make_state("shared-state-ref")

    store.save(
        state,
        tenant_id="tenant-a",
    )

    assert store.get(
        "shared-state-ref",
        tenant_id="tenant-b",
    ) is None