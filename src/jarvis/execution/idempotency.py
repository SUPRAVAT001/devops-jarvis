from datetime import datetime, timedelta, timezone
import threading
from typing import Any, Protocol

from jarvis.domain.execution import (
    ConflictingIdempotencyPayloadError,
    ExecutionLease,
    ExecutionResult,
    LeaseAcquisitionResult,
    LeaseAcquisitionStatus,
    LeaseStatus,
    StaleFencingTokenError,
)


class IdempotencyStore(Protocol):
    """Storage interface for execution idempotency results and distributed leases."""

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

    def acquire_lease(
        self,
        key: str,
        *,
        tenant_id: str,
        owner_id: str,
        ttl_seconds: int = 60,
        payload_hash: str | None = None,
        task_id: str = "",
        action_id: str = "",
        action_type: str = "unknown",
    ) -> LeaseAcquisitionResult:
        """Atomically attempt to acquire or reclaim an execution lease."""
        ...

    def renew_lease(
        self,
        key: str,
        *,
        tenant_id: str,
        owner_id: str,
        fencing_token: int,
        ttl_seconds: int = 60,
    ) -> bool:
        """Extend lease duration if current owner and fencing token match."""
        ...

    def release_lease(
        self,
        key: str,
        *,
        tenant_id: str,
        owner_id: str,
        fencing_token: int,
    ) -> bool:
        """Release an in-progress lease if current owner and fencing token match."""
        ...

    def commit_result(
        self,
        key: str,
        result: ExecutionResult,
        *,
        tenant_id: str,
        owner_id: str,
        fencing_token: int,
        payload_hash: str | None = None,
    ) -> bool:
        """Persist execution outcome and complete lease if fencing token is valid."""
        ...

    def get_lease(
        self,
        key: str,
        *,
        tenant_id: str,
    ) -> ExecutionLease | None:
        """Return the active or historical lease for an operation."""
        ...

    def find_expired_leases(
        self,
        *,
        tenant_id: str | None = None,
        limit: int = 50,
    ) -> list[ExecutionLease]:
        """Find in-progress execution leases whose lease_expires_at has passed."""
        ...

    def find_active_leases(
        self,
        *,
        tenant_id: str | None = None,
        limit: int = 50,
    ) -> list[ExecutionLease]:
        """Find currently active (unexpired) in-progress execution leases."""
        ...


class InMemoryIdempotencyStore:
    """Thread-safe in-memory idempotency store with distributed lease simulation."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._results: dict[tuple[str, str], ExecutionResult] = {}
        self._leases: dict[tuple[str, str], ExecutionLease] = {}

    def get(
        self,
        key: str,
        *,
        tenant_id: str,
    ) -> ExecutionResult | None:
        with self._lock:
            return self._results.get((tenant_id, key))

    def save(
        self,
        key: str,
        result: ExecutionResult,
        *,
        tenant_id: str,
    ) -> None:
        with self._lock:
            now = datetime.now(timezone.utc)
            self._results[(tenant_id, key)] = result
            self._leases[(tenant_id, key)] = ExecutionLease(
                tenant_id=tenant_id,
                idempotency_key=key,
                owner_id="in-memory",
                fencing_token=1,
                status=LeaseStatus.COMPLETED,
                result=result,
                created_at=now,
                updated_at=now,
            )

    def acquire_lease(
        self,
        key: str,
        *,
        tenant_id: str,
        owner_id: str,
        ttl_seconds: int = 60,
        payload_hash: str | None = None,
        task_id: str = "",
        action_id: str = "",
        action_type: str = "unknown",
    ) -> LeaseAcquisitionResult:
        with self._lock:
            now = datetime.now(timezone.utc)
            expires_at = now + timedelta(seconds=ttl_seconds)
            k = (tenant_id, key)

            # Check if already completed
            if k in self._results:
                existing_lease = self._leases.get(k)
                if (
                    payload_hash
                    and existing_lease
                    and existing_lease.payload_hash
                    and existing_lease.payload_hash != payload_hash
                ):
                    return LeaseAcquisitionResult(
                        status=LeaseAcquisitionStatus.CONFLICT_PAYLOAD_MISMATCH,
                        lease=existing_lease,
                        message=f"Idempotency key '{key}' was already registered with a conflicting action payload.",
                    )
                return LeaseAcquisitionResult(
                    status=LeaseAcquisitionStatus.ALREADY_COMPLETED,
                    lease=existing_lease,
                    cached_result=self._results[k],
                    message="Operation already completed.",
                )

            # Check existing lease
            existing = self._leases.get(k)
            if existing is not None:
                if (
                    payload_hash
                    and existing.payload_hash
                    and existing.payload_hash != payload_hash
                ):
                    return LeaseAcquisitionResult(
                        status=LeaseAcquisitionStatus.CONFLICT_PAYLOAD_MISMATCH,
                        lease=existing,
                        message=f"Idempotency key '{key}' was already registered with a conflicting action payload.",
                    )

                if existing.status == LeaseStatus.COMPLETED and existing.result is not None:
                    self._results[k] = existing.result
                    return LeaseAcquisitionResult(
                        status=LeaseAcquisitionStatus.ALREADY_COMPLETED,
                        lease=existing,
                        cached_result=existing.result,
                        message="Operation already completed.",
                    )

                if existing.status == LeaseStatus.IN_PROGRESS and not existing.is_expired:
                    return LeaseAcquisitionResult(
                        status=LeaseAcquisitionStatus.CONFLICT_IN_PROGRESS,
                        lease=existing,
                        message=(
                            f"Operation '{key}' is currently leased by owner '{existing.owner_id}' "
                            f"until {existing.lease_expires_at.isoformat() if existing.lease_expires_at else 'unknown'}."
                        ),
                    )

                # Reclaim expired or failed lease
                new_token = existing.fencing_token + 1
                reclaimed = ExecutionLease(
                    tenant_id=tenant_id,
                    idempotency_key=key,
                    owner_id=owner_id,
                    fencing_token=new_token,
                    status=LeaseStatus.IN_PROGRESS,
                    lease_expires_at=expires_at,
                    payload_hash=payload_hash or existing.payload_hash,
                    created_at=existing.created_at,
                    updated_at=now,
                )
                self._leases[k] = reclaimed
                return LeaseAcquisitionResult(
                    status=LeaseAcquisitionStatus.ACQUIRED,
                    lease=reclaimed,
                    fencing_token=new_token,
                    message=f"Reclaimed expired lease with fencing token {new_token}.",
                )

            # Brand new lease
            new_lease = ExecutionLease(
                tenant_id=tenant_id,
                idempotency_key=key,
                owner_id=owner_id,
                fencing_token=1,
                status=LeaseStatus.IN_PROGRESS,
                lease_expires_at=expires_at,
                payload_hash=payload_hash,
                created_at=now,
                updated_at=now,
            )
            self._leases[k] = new_lease
            return LeaseAcquisitionResult(
                status=LeaseAcquisitionStatus.ACQUIRED,
                lease=new_lease,
                fencing_token=1,
                message="Lease acquired successfully.",
            )

    def renew_lease(
        self,
        key: str,
        *,
        tenant_id: str,
        owner_id: str,
        fencing_token: int,
        ttl_seconds: int = 60,
    ) -> bool:
        with self._lock:
            k = (tenant_id, key)
            lease = self._leases.get(k)
            if (
                lease is not None
                and lease.owner_id == owner_id
                and lease.fencing_token == fencing_token
                and lease.status == LeaseStatus.IN_PROGRESS
            ):
                now = datetime.now(timezone.utc)
                self._leases[k] = ExecutionLease(
                    tenant_id=tenant_id,
                    idempotency_key=key,
                    owner_id=owner_id,
                    fencing_token=fencing_token,
                    status=LeaseStatus.IN_PROGRESS,
                    lease_expires_at=now + timedelta(seconds=ttl_seconds),
                    payload_hash=lease.payload_hash,
                    created_at=lease.created_at,
                    updated_at=now,
                )
                return True
            return False

    def release_lease(
        self,
        key: str,
        *,
        tenant_id: str,
        owner_id: str,
        fencing_token: int,
    ) -> bool:
        with self._lock:
            k = (tenant_id, key)
            lease = self._leases.get(k)
            if (
                lease is not None
                and lease.owner_id == owner_id
                and lease.fencing_token == fencing_token
                and lease.status == LeaseStatus.IN_PROGRESS
            ):
                now = datetime.now(timezone.utc)
                self._leases[k] = ExecutionLease(
                    tenant_id=tenant_id,
                    idempotency_key=key,
                    owner_id=owner_id,
                    fencing_token=fencing_token,
                    status=LeaseStatus.FAILED,
                    lease_expires_at=now,
                    payload_hash=lease.payload_hash,
                    created_at=lease.created_at,
                    updated_at=now,
                )
                return True
            return False

    def commit_result(
        self,
        key: str,
        result: ExecutionResult,
        *,
        tenant_id: str,
        owner_id: str,
        fencing_token: int,
        payload_hash: str | None = None,
    ) -> bool:
        with self._lock:
            k = (tenant_id, key)
            lease = self._leases.get(k)
            if (
                lease is None
                or lease.owner_id != owner_id
                or lease.fencing_token != fencing_token
            ):
                raise StaleFencingTokenError(
                    f"Cannot commit result: lease for key '{key}' is no longer held by owner '{owner_id}' "
                    f"with fencing token {fencing_token}."
                )
            now = datetime.now(timezone.utc)
            self._results[k] = result
            self._leases[k] = ExecutionLease(
                tenant_id=tenant_id,
                idempotency_key=key,
                owner_id=owner_id,
                fencing_token=fencing_token,
                status=LeaseStatus.COMPLETED,
                result=result,
                payload_hash=payload_hash or lease.payload_hash,
                created_at=lease.created_at,
                updated_at=now,
            )
            return True

    def get_lease(
        self,
        key: str,
        *,
        tenant_id: str,
    ) -> ExecutionLease | None:
        with self._lock:
            return self._leases.get((tenant_id, key))

    def find_expired_leases(
        self,
        *,
        tenant_id: str | None = None,
        limit: int = 50,
    ) -> list[ExecutionLease]:
        now = datetime.now(timezone.utc)
        with self._lock:
            expired = []
            for (t_id, _), lease in self._leases.items():
                if tenant_id is not None and t_id != tenant_id:
                    continue
                if (
                    lease.status == LeaseStatus.IN_PROGRESS
                    and lease.lease_expires_at is not None
                    and lease.lease_expires_at < now
                ):
                    expired.append(lease)
                if len(expired) >= limit:
                    break
            return expired

    def find_active_leases(
        self,
        *,
        tenant_id: str | None = None,
        limit: int = 50,
    ) -> list[ExecutionLease]:
        now = datetime.now(timezone.utc)
        with self._lock:
            active = []
            for (t_id, _), lease in self._leases.items():
                if tenant_id is not None and t_id != tenant_id:
                    continue
                if (
                    lease.status == LeaseStatus.IN_PROGRESS
                    and lease.lease_expires_at is not None
                    and lease.lease_expires_at > now
                ):
                    active.append(lease)
                if len(active) >= limit:
                    break
            return active