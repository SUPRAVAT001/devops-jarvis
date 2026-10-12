from datetime import datetime, timedelta, timezone
import logging
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from jarvis.db.models import IdempotencyRecordModel
from jarvis.db.session import SessionLocal
from jarvis.domain.execution import (
    ExecutionLease,
    ExecutionLeaseError,
    ExecutionResult,
    LeaseAcquisitionResult,
    LeaseAcquisitionStatus,
    LeaseStatus,
    StaleFencingTokenError,
)

logger = logging.getLogger("jarvis.execution.postgres_idempotency")


class PostgresIdempotencyStore:
    """PostgreSQL-backed execution idempotency store and distributed lease manager."""

    @staticmethod
    def _to_domain(model: IdempotencyRecordModel) -> ExecutionLease:
        res = None
        if model.result is not None:
            try:
                res = ExecutionResult.model_validate(model.result)
            except Exception:
                res = None

        raw_status = (model.status or "COMPLETED").lower()
        try:
            status = LeaseStatus(raw_status)
        except ValueError:
            status = LeaseStatus.COMPLETED

        return ExecutionLease(
            tenant_id=model.tenant_id,
            idempotency_key=model.idempotency_key,
            owner_id=model.owner_id,
            fencing_token=model.fencing_token or 1,
            status=status,
            lease_expires_at=model.lease_expires_at,
            payload_hash=model.payload_hash,
            task_id=model.task_id,
            action_id=model.action_id,
            action_type=model.action_type,
            result=res,
            created_at=model.created_at,
            updated_at=model.updated_at,
        )

    def get(
        self,
        key: str,
        *,
        tenant_id: str,
    ) -> ExecutionResult | None:
        """Return the cached completed result for a tenant/key pair, if present."""
        with SessionLocal() as session:
            statement = select(IdempotencyRecordModel).where(
                IdempotencyRecordModel.idempotency_key == key,
                IdempotencyRecordModel.tenant_id == tenant_id,
            )

            model = session.execute(statement).scalar_one_or_none()

            if model is None or model.result is None:
                return None

            # Only return results for completed operations
            if model.status and model.status.lower() != LeaseStatus.COMPLETED.value:
                return None

            return ExecutionResult.model_validate(model.result)

    def save(
        self,
        key: str,
        result: ExecutionResult,
        *,
        tenant_id: str,
    ) -> None:
        """Store or update an execution result for a tenant/key pair."""
        now = datetime.now(timezone.utc)

        with SessionLocal() as session:
            statement = select(IdempotencyRecordModel).where(
                IdempotencyRecordModel.idempotency_key == key,
                IdempotencyRecordModel.tenant_id == tenant_id,
            ).with_for_update()

            model = session.execute(statement).scalar_one_or_none()
            if model is None:
                model = IdempotencyRecordModel(
                    idempotency_key=key,
                    tenant_id=tenant_id,
                    task_id=result.task_id,
                    action_id=result.action_id,
                    action_type="unknown",
                    status=LeaseStatus.COMPLETED.value,
                    owner_id="direct-save",
                    fencing_token=1,
                    lease_expires_at=None,
                    payload_hash=None,
                    result=result.model_dump(mode="json"),
                    created_at=now,
                    updated_at=now,
                )
                session.add(model)
            else:
                model.status = LeaseStatus.COMPLETED.value
                model.result = result.model_dump(mode="json")
                model.lease_expires_at = None
                model.updated_at = now

            session.commit()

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
        """
        Atomically acquire a distributed execution lease in PostgreSQL.

        Invariants:
        1. Atomic claim across competing workers using SELECT ... FOR UPDATE + INSERT on conflict.
        2. Payloads with the same key but conflicting payload_hash are rejected deterministically.
        3. Completed executions return ALREADY_COMPLETED with cached result.
        4. Active unexpired leases return CONFLICT_IN_PROGRESS.
        5. Expired leases are safely reclaimed with an incremented monotonic fencing token.
        6. Fail closed on database errors.
        """
        now = datetime.now(timezone.utc)
        expires_at = now + timedelta(seconds=ttl_seconds)

        try:
            with SessionLocal() as session:
                stmt = select(IdempotencyRecordModel).where(
                    IdempotencyRecordModel.idempotency_key == key,
                    IdempotencyRecordModel.tenant_id == tenant_id,
                ).with_for_update()

                model = session.execute(stmt).scalar_one_or_none()

                if model is None:
                    # Attempt insert of new in-progress lease
                    new_record = IdempotencyRecordModel(
                        tenant_id=tenant_id,
                        idempotency_key=key,
                        task_id=task_id,
                        action_id=action_id,
                        action_type=action_type,
                        status=LeaseStatus.IN_PROGRESS.value,
                        owner_id=owner_id,
                        fencing_token=1,
                        lease_expires_at=expires_at,
                        payload_hash=payload_hash,
                        result=None,
                        created_at=now,
                        updated_at=now,
                    )
                    try:
                        session.add(new_record)
                        session.commit()
                        return LeaseAcquisitionResult(
                            status=LeaseAcquisitionStatus.ACQUIRED,
                            fencing_token=1,
                            lease=self._to_domain(new_record),
                            message="Lease acquired successfully.",
                        )
                    except IntegrityError:
                        session.rollback()
                        # Concurrent worker won insert race; re-query with row lock
                        model = session.execute(stmt).scalar_one_or_none()
                        if model is None:
                            raise ExecutionLeaseError("Failed to resolve lease after concurrent insert race.")

                # Existing row handling under row lock
                # 1. Payload mismatch check
                if payload_hash and model.payload_hash and model.payload_hash != payload_hash:
                    return LeaseAcquisitionResult(
                        status=LeaseAcquisitionStatus.CONFLICT_PAYLOAD_MISMATCH,
                        lease=self._to_domain(model),
                        message=(
                            f"Idempotency key '{key}' was already registered with a conflicting action payload."
                        ),
                    )

                # 2. Already completed check
                if (
                    model.status
                    and model.status.lower() == LeaseStatus.COMPLETED.value
                    and model.result is not None
                ):
                    cached = ExecutionResult.model_validate(model.result)
                    return LeaseAcquisitionResult(
                        status=LeaseAcquisitionStatus.ALREADY_COMPLETED,
                        lease=self._to_domain(model),
                        cached_result=cached,
                        message="Operation already completed.",
                    )

                # 3. Active in-progress lease check
                is_active = (
                    model.status
                    and model.status.lower() == LeaseStatus.IN_PROGRESS.value
                    and model.lease_expires_at is not None
                    and model.lease_expires_at > now
                )
                if is_active:
                    return LeaseAcquisitionResult(
                        status=LeaseAcquisitionStatus.CONFLICT_IN_PROGRESS,
                        lease=self._to_domain(model),
                        message=(
                            f"Operation '{key}' is currently leased by owner '{model.owner_id}' "
                            f"until {model.lease_expires_at.isoformat()}."
                        ),
                    )

                # 4. Reclaim expired or failed lease with incremented fencing token
                new_token = (model.fencing_token or 0) + 1
                model.owner_id = owner_id
                model.fencing_token = new_token
                model.status = LeaseStatus.IN_PROGRESS.value
                model.lease_expires_at = expires_at
                model.updated_at = now
                if payload_hash:
                    model.payload_hash = payload_hash
                session.commit()
                session.refresh(model)

                logger.info(
                    "Owner '%s' reclaimed lease for key '%s' (tenant='%s', token=%d)",
                    owner_id,
                    key,
                    tenant_id,
                    new_token,
                )
                return LeaseAcquisitionResult(
                    status=LeaseAcquisitionStatus.ACQUIRED,
                    fencing_token=new_token,
                    lease=self._to_domain(model),
                    message=f"Reclaimed expired lease with fencing token {new_token}.",
                )

        except SQLAlchemyError as err:
            logger.error("Database failure during lease acquisition for key '%s': %s", key, err)
            raise ExecutionLeaseError(f"Database error during lease acquisition: {err}") from err

    def renew_lease(
        self,
        key: str,
        *,
        tenant_id: str,
        owner_id: str,
        fencing_token: int,
        ttl_seconds: int = 60,
    ) -> bool:
        """Renew active lease duration if owner_id and fencing_token match."""
        now = datetime.now(timezone.utc)
        expires_at = now + timedelta(seconds=ttl_seconds)

        try:
            with SessionLocal() as session:
                stmt = (
                    update(IdempotencyRecordModel)
                    .where(
                        IdempotencyRecordModel.tenant_id == tenant_id,
                        IdempotencyRecordModel.idempotency_key == key,
                        IdempotencyRecordModel.owner_id == owner_id,
                        IdempotencyRecordModel.fencing_token == fencing_token,
                        IdempotencyRecordModel.status == LeaseStatus.IN_PROGRESS.value,
                    )
                    .values(
                        lease_expires_at=expires_at,
                        updated_at=now,
                    )
                )
                res = session.execute(stmt)
                session.commit()
                return res.rowcount > 0
        except SQLAlchemyError as err:
            logger.error("Database failure during lease renewal for key '%s': %s", key, err)
            return False

    def release_lease(
        self,
        key: str,
        *,
        tenant_id: str,
        owner_id: str,
        fencing_token: int,
    ) -> bool:
        """Release active lease on failure if owner_id and fencing_token match."""
        now = datetime.now(timezone.utc)

        try:
            with SessionLocal() as session:
                stmt = (
                    update(IdempotencyRecordModel)
                    .where(
                        IdempotencyRecordModel.tenant_id == tenant_id,
                        IdempotencyRecordModel.idempotency_key == key,
                        IdempotencyRecordModel.owner_id == owner_id,
                        IdempotencyRecordModel.fencing_token == fencing_token,
                        IdempotencyRecordModel.status == LeaseStatus.IN_PROGRESS.value,
                    )
                    .values(
                        status=LeaseStatus.FAILED.value,
                        lease_expires_at=now,
                        updated_at=now,
                    )
                )
                res = session.execute(stmt)
                session.commit()
                return res.rowcount > 0
        except SQLAlchemyError as err:
            logger.error("Database failure during lease release for key '%s': %s", key, err)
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
        """
        Commit execution result and transition lease to COMPLETED.

        Raises StaleFencingTokenError if the lease was lost or superseded by another owner.
        """
        now = datetime.now(timezone.utc)

        try:
            with SessionLocal() as session:
                stmt = (
                    update(IdempotencyRecordModel)
                    .where(
                        IdempotencyRecordModel.tenant_id == tenant_id,
                        IdempotencyRecordModel.idempotency_key == key,
                        IdempotencyRecordModel.owner_id == owner_id,
                        IdempotencyRecordModel.fencing_token == fencing_token,
                        IdempotencyRecordModel.status == LeaseStatus.IN_PROGRESS.value,
                    )
                    .values(
                        status=LeaseStatus.COMPLETED.value,
                        result=result.model_dump(mode="json"),
                        lease_expires_at=None,
                        updated_at=now,
                    )
                )
                res = session.execute(stmt)
                session.commit()

                if res.rowcount == 0:
                    raise StaleFencingTokenError(
                        f"Cannot commit result: lease for key '{key}' is no longer held by owner '{owner_id}' "
                        f"with fencing token {fencing_token}."
                    )
                return True
        except StaleFencingTokenError:
            raise
        except SQLAlchemyError as err:
            logger.error("Database failure during result commit for key '%s': %s", key, err)
            raise ExecutionLeaseError(f"Database error during result commit: {err}") from err

    def get_lease(
        self,
        key: str,
        *,
        tenant_id: str,
    ) -> ExecutionLease | None:
        """Return the current lease record for an operation."""
        with SessionLocal() as session:
            stmt = select(IdempotencyRecordModel).where(
                IdempotencyRecordModel.idempotency_key == key,
                IdempotencyRecordModel.tenant_id == tenant_id,
            )
            model = session.execute(stmt).scalar_one_or_none()
            if model is None:
                return None
            return self._to_domain(model)

    def find_expired_leases(
        self,
        *,
        tenant_id: str | None = None,
        limit: int = 50,
    ) -> list[ExecutionLease]:
        """Find in-progress execution leases whose lease_expires_at has passed."""
        now = datetime.now(timezone.utc)
        bounded_limit = min(max(1, limit), 100)

        with SessionLocal() as session:
            stmt = select(IdempotencyRecordModel).where(
                IdempotencyRecordModel.status == LeaseStatus.IN_PROGRESS.value,
                IdempotencyRecordModel.lease_expires_at.is_not(None),
                IdempotencyRecordModel.lease_expires_at < now,
            )
            if tenant_id is not None:
                stmt = stmt.where(IdempotencyRecordModel.tenant_id == tenant_id)

            stmt = stmt.order_by(IdempotencyRecordModel.lease_expires_at.asc()).limit(bounded_limit)
            models = session.scalars(stmt).all()
            return [self._to_domain(m) for m in models]

    def find_active_leases(
        self,
        *,
        tenant_id: str | None = None,
        limit: int = 50,
    ) -> list[ExecutionLease]:
        """Find currently active (unexpired) in-progress execution leases."""
        now = datetime.now(timezone.utc)
        bounded_limit = min(max(1, limit), 100)

        with SessionLocal() as session:
            stmt = select(IdempotencyRecordModel).where(
                IdempotencyRecordModel.status == LeaseStatus.IN_PROGRESS.value,
                IdempotencyRecordModel.lease_expires_at.is_not(None),
                IdempotencyRecordModel.lease_expires_at > now,
            )
            if tenant_id is not None:
                stmt = stmt.where(IdempotencyRecordModel.tenant_id == tenant_id)

            stmt = stmt.order_by(IdempotencyRecordModel.lease_expires_at.asc()).limit(bounded_limit)
            models = session.scalars(stmt).all()
            return [self._to_domain(m) for m in models]