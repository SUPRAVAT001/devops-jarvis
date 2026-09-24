from typing import Protocol

from jarvis.domain.rollback import RollbackState


class RollbackStateStore(Protocol):
    
    """Storage interface for pre-execution rollback state."""

    def get(
        self,
        state_ref: str,
        *,
        tenant_id: str,
    ) -> RollbackState | None:
        """Return rollback state for a tenant and reference, if present."""
        ...

    def save(
        self,
        state: RollbackState,
        *,
        tenant_id: str,
    ) -> None:
        """Store rollback state for a tenant."""
        ...


class InMemoryRollbackStateStore:
    """In-memory rollback state store for development and testing."""

    def __init__(self) -> None:
        self._states: dict[tuple[str, str], RollbackState] = {}

    def get(
        self,
        state_ref: str,
        *,
        tenant_id: str,
    ) -> RollbackState | None:
        return self._states.get((tenant_id, state_ref))

    def save(
        self,
        state: RollbackState,
        *,
        tenant_id: str,
    ) -> None:
        self._states[(tenant_id, state.state_ref)] = state
