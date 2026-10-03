"""
Cluster registry repository for DevOps Jarvis M3 Phase 1.

Provides tenant-scoped persistence and retrieval of cluster models.
No un-scoped global cluster lookups are permitted.
"""

from datetime import datetime, timezone
from typing import Protocol
from sqlalchemy import select
from sqlalchemy.orm import Session

from jarvis.db.models import ClusterModel
from jarvis.db.session import SessionLocal
from jarvis.domain.cluster import (
    Cluster,
    ClusterHealthStatus,
    ClusterNotFoundError,
    ClusterUnauthorizedError,
)


class ClusterRepository(Protocol):
    """Storage interface for cluster registry records."""

    def register(self, cluster: Cluster) -> Cluster:
        """Register a new cluster for a tenant."""
        ...

    def get(
        self,
        cluster_id: str,
        *,
        tenant_id: str,
        for_update: bool = False,
    ) -> Cluster | None:
        """Retrieve a cluster by ID scoped to tenant."""
        ...

    def get_by_name(
        self,
        name: str,
        *,
        tenant_id: str,
        for_update: bool = False,
    ) -> Cluster | None:
        """Retrieve a cluster by name scoped to tenant."""
        ...

    def list_for_tenant(
        self,
        tenant_id: str,
        *,
        environment: str | None = None,
        enabled_only: bool = False,
    ) -> list[Cluster]:
        """List all clusters for a tenant with optional filtering."""
        ...

    def update(self, cluster: Cluster) -> Cluster:
        """Update an existing cluster."""
        ...

    def set_enabled(
        self,
        cluster_id: str,
        enabled: bool,
        *,
        tenant_id: str,
    ) -> Cluster:
        """Enable or disable a cluster."""
        ...

    def update_health(
        self,
        cluster_id: str,
        health_status: ClusterHealthStatus,
        *,
        tenant_id: str,
    ) -> Cluster:
        """Update cluster health evaluation."""
        ...

    def delete(
        self,
        cluster_id: str,
        *,
        tenant_id: str,
    ) -> bool:
        """Delete a cluster registration."""
        ...


class PostgresClusterRepository:
    """PostgreSQL-backed tenant-scoped cluster registry."""

    def _to_domain(self, model: ClusterModel) -> Cluster:
        return Cluster(
            cluster_id=model.cluster_id,
            tenant_id=model.tenant_id,
            name=model.name,
            provider=model.provider,
            environment=model.environment,
            region=model.region,
            endpoint_ref=model.endpoint_ref,
            credential_ref=model.credential_ref,
            namespace_policy=list(model.namespace_policy or []),
            enabled=model.enabled,
            health_status=ClusterHealthStatus(model.health_status),
            is_default=model.is_default,
            created_at=model.created_at,
            updated_at=model.updated_at,
        )

    def register(self, cluster: Cluster) -> Cluster:
        now = datetime.now(timezone.utc)
        cluster_to_save = cluster.model_copy(
            update={"created_at": now, "updated_at": now}
        )

        with SessionLocal() as session:
            # Check unique constraint within tenant
            stmt = select(ClusterModel).where(
                ClusterModel.tenant_id == cluster_to_save.tenant_id,
                ClusterModel.name == cluster_to_save.name,
            )
            existing = session.execute(stmt).scalar_one_or_none()
            if existing is not None:
                raise ValueError(
                    f"Cluster '{cluster_to_save.name}' is already registered for tenant '{cluster_to_save.tenant_id}'."
                )

            # If this is marked as default, unset other defaults in the same environment
            if cluster_to_save.is_default:
                default_stmt = select(ClusterModel).where(
                    ClusterModel.tenant_id == cluster_to_save.tenant_id,
                    ClusterModel.environment == cluster_to_save.environment,
                    ClusterModel.is_default.is_(True),
                )
                for existing_default in session.execute(default_stmt).scalars():
                    existing_default.is_default = False

            model = ClusterModel(
                cluster_id=cluster_to_save.cluster_id,
                tenant_id=cluster_to_save.tenant_id,
                name=cluster_to_save.name,
                provider=cluster_to_save.provider,
                environment=cluster_to_save.environment,
                region=cluster_to_save.region,
                endpoint_ref=cluster_to_save.endpoint_ref,
                credential_ref=cluster_to_save.credential_ref,
                namespace_policy=cluster_to_save.namespace_policy,
                enabled=cluster_to_save.enabled,
                health_status=cluster_to_save.health_status.value,
                is_default=cluster_to_save.is_default,
                created_at=cluster_to_save.created_at,
                updated_at=cluster_to_save.updated_at,
            )
            session.add(model)
            session.commit()
            session.refresh(model)
            return self._to_domain(model)

    def get(
        self,
        cluster_id: str,
        *,
        tenant_id: str,
        for_update: bool = False,
    ) -> Cluster | None:
        with SessionLocal() as session:
            stmt = select(ClusterModel).where(
                ClusterModel.cluster_id == cluster_id,
                ClusterModel.tenant_id == tenant_id,
            )
            if for_update:
                stmt = stmt.with_for_update()
            model = session.execute(stmt).scalar_one_or_none()
            if model is None:
                return None
            return self._to_domain(model)

    def get_by_name(
        self,
        name: str,
        *,
        tenant_id: str,
        for_update: bool = False,
    ) -> Cluster | None:
        with SessionLocal() as session:
            stmt = select(ClusterModel).where(
                ClusterModel.name == name,
                ClusterModel.tenant_id == tenant_id,
            )
            if for_update:
                stmt = stmt.with_for_update()
            model = session.execute(stmt).scalar_one_or_none()
            if model is None:
                return None
            return self._to_domain(model)

    def list_for_tenant(
        self,
        tenant_id: str,
        *,
        environment: str | None = None,
        enabled_only: bool = False,
    ) -> list[Cluster]:
        with SessionLocal() as session:
            stmt = select(ClusterModel).where(
                ClusterModel.tenant_id == tenant_id
            )
            if environment is not None:
                stmt = stmt.where(ClusterModel.environment == environment)
            if enabled_only:
                stmt = stmt.where(ClusterModel.enabled.is_(True))
            stmt = stmt.order_by(ClusterModel.name)
            models = session.execute(stmt).scalars().all()
            return [self._to_domain(m) for m in models]

    def update(self, cluster: Cluster) -> Cluster:
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            stmt = select(ClusterModel).where(
                ClusterModel.cluster_id == cluster.cluster_id,
                ClusterModel.tenant_id == cluster.tenant_id,
            ).with_for_update()
            model = session.execute(stmt).scalar_one_or_none()
            if model is None:
                raise ClusterNotFoundError(
                    f"Cluster '{cluster.cluster_id}' not found for tenant '{cluster.tenant_id}'."
                )

            # If default is set to True, clear other defaults in the environment
            if cluster.is_default and not model.is_default:
                default_stmt = select(ClusterModel).where(
                    ClusterModel.tenant_id == cluster.tenant_id,
                    ClusterModel.environment == cluster.environment,
                    ClusterModel.is_default.is_(True),
                )
                for existing_default in session.execute(default_stmt).scalars():
                    existing_default.is_default = False

            model.name = cluster.name
            model.provider = cluster.provider
            model.environment = cluster.environment
            model.region = cluster.region
            model.endpoint_ref = cluster.endpoint_ref
            model.credential_ref = cluster.credential_ref
            model.namespace_policy = cluster.namespace_policy
            model.enabled = cluster.enabled
            model.health_status = cluster.health_status.value
            model.is_default = cluster.is_default
            model.updated_at = now

            session.commit()
            session.refresh(model)
            return self._to_domain(model)

    def set_enabled(
        self,
        cluster_id: str,
        enabled: bool,
        *,
        tenant_id: str,
    ) -> Cluster:
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            stmt = select(ClusterModel).where(
                ClusterModel.cluster_id == cluster_id,
                ClusterModel.tenant_id == tenant_id,
            ).with_for_update()
            model = session.execute(stmt).scalar_one_or_none()
            if model is None:
                raise ClusterNotFoundError(
                    f"Cluster '{cluster_id}' not found for tenant '{tenant_id}'."
                )
            model.enabled = enabled
            model.updated_at = now
            session.commit()
            session.refresh(model)
            return self._to_domain(model)

    def update_health(
        self,
        cluster_id: str,
        health_status: ClusterHealthStatus,
        *,
        tenant_id: str,
    ) -> Cluster:
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            stmt = select(ClusterModel).where(
                ClusterModel.cluster_id == cluster_id,
                ClusterModel.tenant_id == tenant_id,
            ).with_for_update()
            model = session.execute(stmt).scalar_one_or_none()
            if model is None:
                raise ClusterNotFoundError(
                    f"Cluster '{cluster_id}' not found for tenant '{tenant_id}'."
                )
            model.health_status = health_status.value
            model.updated_at = now
            session.commit()
            session.refresh(model)
            return self._to_domain(model)

    def delete(
        self,
        cluster_id: str,
        *,
        tenant_id: str,
    ) -> bool:
        with SessionLocal() as session:
            stmt = select(ClusterModel).where(
                ClusterModel.cluster_id == cluster_id,
                ClusterModel.tenant_id == tenant_id,
            ).with_for_update()
            model = session.execute(stmt).scalar_one_or_none()
            if model is None:
                return False
            session.delete(model)
            session.commit()
            return True


class InMemoryClusterRepository:
    """In-memory cluster repository for deterministic isolated tests."""

    def __init__(self) -> None:
        self._clusters: dict[tuple[str, str], Cluster] = {}  # (tenant_id, cluster_id) -> Cluster

    def register(self, cluster: Cluster) -> Cluster:
        for c in self._clusters.values():
            if c.tenant_id == cluster.tenant_id and c.name == cluster.name:
                raise ValueError(
                    f"Cluster '{cluster.name}' is already registered for tenant '{cluster.tenant_id}'."
                )
        if cluster.is_default:
            for k, c in list(self._clusters.items()):
                if c.tenant_id == cluster.tenant_id and c.environment == cluster.environment and c.is_default:
                    self._clusters[k] = c.model_copy(update={"is_default": False})

        now = datetime.now(timezone.utc)
        saved = cluster.model_copy(update={"created_at": now, "updated_at": now})
        self._clusters[(saved.tenant_id, saved.cluster_id)] = saved
        return saved

    def get(
        self,
        cluster_id: str,
        *,
        tenant_id: str,
        for_update: bool = False,
    ) -> Cluster | None:
        return self._clusters.get((tenant_id, cluster_id))

    def get_by_name(
        self,
        name: str,
        *,
        tenant_id: str,
        for_update: bool = False,
    ) -> Cluster | None:
        for c in self._clusters.values():
            if c.tenant_id == tenant_id and c.name == name:
                return c
        return None

    def list_for_tenant(
        self,
        tenant_id: str,
        *,
        environment: str | None = None,
        enabled_only: bool = False,
    ) -> list[Cluster]:
        results = [
            c for c in self._clusters.values()
            if c.tenant_id == tenant_id
            and (environment is None or c.environment == environment)
            and (not enabled_only or c.enabled)
        ]
        return sorted(results, key=lambda c: c.name)

    def update(self, cluster: Cluster) -> Cluster:
        key = (cluster.tenant_id, cluster.cluster_id)
        if key not in self._clusters:
            raise ClusterNotFoundError(
                f"Cluster '{cluster.cluster_id}' not found for tenant '{cluster.tenant_id}'."
            )
        if cluster.is_default:
            for k, c in list(self._clusters.items()):
                if c.tenant_id == cluster.tenant_id and c.environment == cluster.environment and c.is_default:
                    self._clusters[k] = c.model_copy(update={"is_default": False})

        now = datetime.now(timezone.utc)
        updated = cluster.model_copy(update={"updated_at": now})
        self._clusters[key] = updated
        return updated

    def set_enabled(
        self,
        cluster_id: str,
        enabled: bool,
        *,
        tenant_id: str,
    ) -> Cluster:
        key = (tenant_id, cluster_id)
        if key not in self._clusters:
            raise ClusterNotFoundError(
                f"Cluster '{cluster_id}' not found for tenant '{tenant_id}'."
            )
        c = self._clusters[key]
        updated = c.model_copy(update={"enabled": enabled, "updated_at": datetime.now(timezone.utc)})
        self._clusters[key] = updated
        return updated

    def update_health(
        self,
        cluster_id: str,
        health_status: ClusterHealthStatus,
        *,
        tenant_id: str,
    ) -> Cluster:
        key = (tenant_id, cluster_id)
        if key not in self._clusters:
            raise ClusterNotFoundError(
                f"Cluster '{cluster_id}' not found for tenant '{tenant_id}'."
            )
        c = self._clusters[key]
        updated = c.model_copy(update={"health_status": health_status, "updated_at": datetime.now(timezone.utc)})
        self._clusters[key] = updated
        return updated

    def delete(
        self,
        cluster_id: str,
        *,
        tenant_id: str,
    ) -> bool:
        key = (tenant_id, cluster_id)
        if key in self._clusters:
            del self._clusters[key]
            return True
        return False
