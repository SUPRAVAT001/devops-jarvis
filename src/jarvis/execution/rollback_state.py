from typing import Protocol

from jarvis.domain.rollback import RollbackState


class RollbackStateStore(Protocol):
    """Storage interface for pre-execution rollback state."""

    def get(self, state_ref: str) -> RollbackState | None:
        """Return rollback state for a reference, if present."""
        ...

    def save(self, state: RollbackState) -> None:
        """Store rollback state by its state reference."""
        ...


class InMemoryRollbackStateStore:
    """In-memory rollback state store for development and testing."""

    def __init__(self) -> None:
        self._states: dict[str, RollbackState] = {}

    def get(self, state_ref: str) -> RollbackState | None:
        return self._states.get(state_ref)

    def save(self, state: RollbackState) -> None:
        self._states[state.state_ref] = state
