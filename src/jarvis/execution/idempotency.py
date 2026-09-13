from typing import Protocol

from jarvis.domain.execution import ExecutionResult


class IdempotencyStore(Protocol):
    """Storage interface for execution idempotency results."""

    def get(self, key: str) -> ExecutionResult | None:
        """Return the cached result for a key, if present."""
        ...

    def save(self, key: str, result: ExecutionResult) -> None:
        """Store an execution result for a key."""
        ...


class InMemoryIdempotencyStore:
    """In-memory idempotency store for development and testing."""

    def __init__(self) -> None:
        self._results: dict[str, ExecutionResult] = {}

    def get(self, key: str) -> ExecutionResult | None:
        return self._results.get(key)

    def save(self, key: str, result: ExecutionResult) -> None:
        self._results[key] = result