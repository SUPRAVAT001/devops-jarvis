from typing import Protocol

from jarvis.domain.execution import ExecutionResult


class IdempotencyStore(Protocol):
    """Storage interface for execution idempotency results."""

    def get(
        self,
        key: str,
        *,
        tenant_id: str,
    ) -> ExecutionResult | None:
        """Return the cached result for a tenant/key pair, if present."""
        ...

    def save(
        self,
        key: str,
        result: ExecutionResult,
        *,
        tenant_id: str,
    ) -> None:
        """Store an execution result for a tenant/key pair."""
        ...


class InMemoryIdempotencyStore:
    """In-memory idempotency store for development and testing."""

    def __init__(self) -> None:
        self._results: dict[tuple[str, str], ExecutionResult] = {}

    def get(
        self,
        key: str,
        *,
        tenant_id: str,
    ) -> ExecutionResult | None:
        return self._results.get((tenant_id, key))

    def save(
        self,
        key: str,
        result: ExecutionResult,
        *,
        tenant_id: str,
    ) -> None:
        self._results[(tenant_id, key)] = result