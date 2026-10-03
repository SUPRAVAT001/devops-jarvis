"""
Cluster Health Evaluation, Collection, and Append-Only History Persistence for DevOps Jarvis M3 Phase 3A.

Implements:
1. ClusterHealthCollector: Provider-neutral health probe evaluator integrating API latency,
   active M2 incidents, recovery observations, and capacity status.
2. Configurable health evaluation thresholds (no magic numbers).
3. ClusterHealthRepository: Tenant-scoped, append-only persistence of health snapshots
   (in-memory and PostgreSQL).
4. Strict tenant isolation and security boundaries (zero raw credentials).
"""

from datetime import datetime, timezone
from typing import Any, Protocol, Sequence
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.orm import Session

from jarvis.cluster.client_factory import ClusterClientFactory, DefaultClusterClientFactory
from jarvis.cluster.connection import ClusterHealthCheckResult
from jarvis.cluster.repository import ClusterRepository
from jarvis.db.models import ClusterHealthSnapshotModel
from jarvis.db.session import SessionLocal
from jarvis.domain.cluster import (
    CapacityStatus,
    CapacitySummary,
    Cluster,
    ClusterHealthSnapshot,
    ClusterHealthStatus,
    ClusterHealthThresholds,
    RoutingReasonCode,
)
from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.domain.recovery import RecoveryObservation, RecoveryStatus


# =========================================================================
# REPOSITORY PROTOCOL & IMPLEMENTATIONS
# =========================================================================


class ClusterHealthRepository(Protocol):
    """Protocol for tenant-scoped, append-only cluster health snapshot storage."""

    def save(self, snapshot: ClusterHealthSnapshot) -> None:
        """Persist a new health snapshot (append-only, no overwrites)."""
        ...

    def get_latest(self, cluster_id: str | None = None, tenant_id: str | None = None, **kwargs) -> ClusterHealthSnapshot | None:
        """Retrieve the most recent health snapshot for a specific cluster."""
        ...

    def list_latest_for_tenant(self, tenant_id: str) -> list[ClusterHealthSnapshot]:
        """Retrieve the latest health snapshot for each cluster belonging to a tenant."""
        ...

    def list_history(
        self,
        cluster_id: str | None = None,
        tenant_id: str | None = None,
        limit: int = 50,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        since: datetime | None = None,
        **kwargs,
    ) -> list[ClusterHealthSnapshot]:
        """Retrieve chronological health history within an optional time window."""
        ...

    get_history = list_history


class InMemoryClusterHealthRepository:
    """Thread-safe, tenant-isolated in-memory append-only health snapshot repository."""

    def __init__(self) -> None:
        self._snapshots: list[ClusterHealthSnapshot] = []

    def save(self, snapshot: ClusterHealthSnapshot) -> None:
        """Append a health snapshot."""
        self._snapshots.append(snapshot)

    def get_latest(self, cluster_id: str | None = None, tenant_id: str | None = None, **kwargs) -> ClusterHealthSnapshot | None:
        """Get most recent snapshot matching tenant and cluster."""
        c_id = cluster_id or kwargs.get("cluster_id")
        t_id = tenant_id or kwargs.get("tenant_id")
        matching = [
            s for s in self._snapshots
            if (t_id is None or s.tenant_id == t_id) and (c_id is None or s.cluster_id == c_id)
        ]
        if not matching:
            return None
        return max(matching, key=lambda s: s.timestamp)

    def list_latest_for_tenant(self, tenant_id: str) -> list[ClusterHealthSnapshot]:
        """Get latest snapshot for each cluster owned by the tenant."""
        tenant_snaps = [s for s in self._snapshots if s.tenant_id == tenant_id]
        by_cluster: dict[str, ClusterHealthSnapshot] = {}
        for s in tenant_snaps:
            existing = by_cluster.get(s.cluster_id)
            if existing is None or s.timestamp > existing.timestamp:
                by_cluster[s.cluster_id] = s
        return list(by_cluster.values())

    def list_history(
        self,
        cluster_id: str | None = None,
        tenant_id: str | None = None,
        limit: int = 50,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        since: datetime | None = None,
        **kwargs,
    ) -> list[ClusterHealthSnapshot]:
        """List historical snapshots for cluster, scoped by tenant."""
        c_id = cluster_id or kwargs.get("cluster_id")
        t_id = tenant_id or kwargs.get("tenant_id")
        effective_start = since or start_time

        matching = [
            s for s in self._snapshots
            if (t_id is None or s.tenant_id == t_id) and (c_id is None or s.cluster_id == c_id)
        ]
        if effective_start is not None:
            matching = [s for s in matching if s.timestamp >= effective_start]
        if end_time is not None:
            matching = [s for s in matching if s.timestamp <= end_time]
        matching.sort(key=lambda s: s.timestamp, reverse=True)
        return matching[:limit]

    get_history = list_history


class PostgresClusterHealthRepository:
    """PostgreSQL-backed append-only health snapshot repository."""

    def __init__(self, session_factory=None) -> None:
        self._session_factory = session_factory or SessionLocal

    def save(self, snapshot: ClusterHealthSnapshot) -> None:
        """Persist snapshot record to PostgreSQL."""
        model = ClusterHealthSnapshotModel(
            snapshot_id=snapshot.snapshot_id,
            cluster_id=snapshot.cluster_id,
            tenant_id=snapshot.tenant_id,
            provider=snapshot.provider,
            environment=snapshot.environment,
            region=snapshot.region,
            timestamp=snapshot.timestamp,
            health_status=snapshot.health_status.value,
            api_latency_ms=snapshot.api_latency_ms,
            availability=snapshot.availability,
            capacity_summary=snapshot.capacity_summary.model_dump(),
            active_incident_count=snapshot.active_incident_count,
            active_critical_incident_count=snapshot.active_critical_incident_count,
            recent_failure_count=snapshot.recent_failure_count,
            recent_recovery_count=snapshot.recent_recovery_count,
            error_rate=snapshot.error_rate,
            workload_health_summary=snapshot.workload_health_summary,
            reason_codes=snapshot.reason_codes,
            message=snapshot.message,
            metadata_json=snapshot.metadata,
        )
        with self._session_factory() as session:
            session.add(model)
            session.commit()

    def get_latest(self, cluster_id: str | None = None, tenant_id: str | None = None, **kwargs) -> ClusterHealthSnapshot | None:
        """Query latest snapshot from PostgreSQL."""
        c_id = cluster_id or kwargs.get("cluster_id")
        t_id = tenant_id or kwargs.get("tenant_id")
        with self._session_factory() as session:
            stmt = select(ClusterHealthSnapshotModel)
            if t_id:
                stmt = stmt.where(ClusterHealthSnapshotModel.tenant_id == t_id)
            if c_id:
                stmt = stmt.where(ClusterHealthSnapshotModel.cluster_id == c_id)
            stmt = stmt.order_by(ClusterHealthSnapshotModel.timestamp.desc()).limit(1)
            result = session.execute(stmt).scalar_one_or_none()
            if result is None:
                return None
            return self._to_domain(result)

    def list_latest_for_tenant(self, tenant_id: str) -> list[ClusterHealthSnapshot]:
        """Query latest snapshot for each cluster belonging to tenant."""
        with self._session_factory() as session:
            cluster_ids_stmt = (
                select(ClusterHealthSnapshotModel.cluster_id)
                .where(ClusterHealthSnapshotModel.tenant_id == tenant_id)
                .distinct()
            )
            cluster_ids = session.execute(cluster_ids_stmt).scalars().all()
            snapshots = []
            for cid in cluster_ids:
                latest = self.get_latest(cid, tenant_id)
                if latest:
                    snapshots.append(latest)
            return snapshots

    def list_history(
        self,
        cluster_id: str | None = None,
        tenant_id: str | None = None,
        limit: int = 50,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        since: datetime | None = None,
        **kwargs,
    ) -> list[ClusterHealthSnapshot]:
        """Query historical snapshots within optional time window."""
        c_id = cluster_id or kwargs.get("cluster_id")
        t_id = tenant_id or kwargs.get("tenant_id")
        effective_start = since or start_time

        with self._session_factory() as session:
            query = select(ClusterHealthSnapshotModel)
            if t_id:
                query = query.where(ClusterHealthSnapshotModel.tenant_id == t_id)
            if c_id:
                query = query.where(ClusterHealthSnapshotModel.cluster_id == c_id)
            if effective_start is not None:
                query = query.where(ClusterHealthSnapshotModel.timestamp >= effective_start)
            if end_time is not None:
                query = query.where(ClusterHealthSnapshotModel.timestamp <= end_time)
            query = query.order_by(ClusterHealthSnapshotModel.timestamp.desc()).limit(limit)

            results = session.execute(query).scalars().all()
            return [self._to_domain(m) for m in results]

    get_history = list_history

    @staticmethod
    def _to_domain(model: ClusterHealthSnapshotModel) -> ClusterHealthSnapshot:
        return ClusterHealthSnapshot(
            snapshot_id=model.snapshot_id,
            cluster_id=model.cluster_id,
            tenant_id=model.tenant_id,
            provider=model.provider,
            environment=model.environment,
            region=model.region,
            timestamp=model.timestamp,
            health_status=ClusterHealthStatus(model.health_status),
            api_latency_ms=model.api_latency_ms,
            availability=model.availability,
            capacity_summary=CapacitySummary(**(model.capacity_summary or {})),
            active_incident_count=model.active_incident_count,
            active_critical_incident_count=model.active_critical_incident_count,
            recent_failure_count=model.recent_failure_count,
            recent_recovery_count=model.recent_recovery_count,
            error_rate=model.error_rate,
            workload_health_summary=model.workload_health_summary or {},
            reason_codes=model.reason_codes or [],
            message=model.message or "",
            metadata=model.metadata_json or {},
        )


# =========================================================================
# PROVIDER-NEUTRAL CLUSTER HEALTH COLLECTOR
# =========================================================================


class ClusterHealthCollector:
    """
    Provider-neutral evaluator of cluster operational health and telemetry.

    Collects:
    - Kubernetes API probe latency and status via ClusterClientFactory
    - Active M2 Incidents (correlated events and severity)
    - M2 Closed-Loop Recovery observations (recurrence, flapping, cooldown)
    - Honest capacity state (capacity_unknown when metrics absent)

    Security Invariants:
    - Zero provider conditional branches ('if provider == ...').
    - Strictly non-mutating (read probes only).
    - Zero credentials exposed or stored.
    """

    def __init__(
        self,
        client_factory: ClusterClientFactory | None = None,
        cluster_repository: ClusterRepository | None = None,
        incident_repository: Any | None = None,
        recovery_repository: Any | None = None,
        health_repository: ClusterHealthRepository | None = None,
        thresholds: ClusterHealthThresholds | None = None,
        provider_registry: Any | None = None,
    ) -> None:
        if client_factory is None and provider_registry is not None:
            self._client_factory = DefaultClusterClientFactory(provider_registry=provider_registry)
        else:
            self._client_factory = client_factory or DefaultClusterClientFactory()
        self._cluster_repo = cluster_repository
        self._incident_repo = incident_repository
        self._recovery_repo = recovery_repository
        self._health_repo = health_repository
        self._thresholds = thresholds or ClusterHealthThresholds()

    @property
    def thresholds(self) -> ClusterHealthThresholds:
        return self._thresholds

    def collect_snapshot(
        self,
        cluster: Cluster,
        persist: bool = True,
    ) -> ClusterHealthSnapshot:
        """
        Evaluate deterministic health snapshot for an authorized cluster.
        """
        reason_codes: list[str] = []

        # 1. Check if cluster is disabled
        if not cluster.enabled:
            reason_codes.append(RoutingReasonCode.CLUSTER_DISABLED.value)
            snapshot = ClusterHealthSnapshot(
                cluster_id=cluster.cluster_id,
                tenant_id=cluster.tenant_id,
                provider=cluster.provider,
                environment=cluster.environment,
                region=cluster.region,
                health_status=ClusterHealthStatus.UNAVAILABLE,
                api_latency_ms=0.0,
                availability=0.0,
                capacity_summary=CapacitySummary(
                    status=CapacityStatus.CAPACITY_EXHAUSTED,
                    notes="Cluster is administratively disabled.",
                ),
                reason_codes=reason_codes,
                message="Cluster is administratively disabled.",
            )
            if persist and self._health_repo:
                self._health_repo.save(snapshot)
            return snapshot

        # 2. Probe Kubernetes API via provider abstraction
        probe_result: ClusterHealthCheckResult
        try:
            probe_result = self._client_factory.health_check(cluster)
        except Exception as exc:
            probe_result = ClusterHealthCheckResult(
                status=ClusterHealthStatus.UNHEALTHY,
                latency_ms=self._thresholds.latency_unhealthy_threshold_ms,
                checked_at=datetime.now(timezone.utc),
                message=f"Cluster health check failed: {exc}",
            )

        latency_ms = probe_result.latency_ms

        # 3. Collect active M2 incident signals
        active_incident_count = 0
        active_critical_incident_count = 0
        if self._incident_repo is not None:
            active_incidents = self._get_active_incidents_for_cluster(cluster)
            active_incident_count = len(active_incidents)
            active_critical_incident_count = sum(
                1 for inc in active_incidents if inc.severity == EventSeverity.CRITICAL
            )

        # 4. Collect M2 recovery feedback signals
        recent_failure_count = 0
        recent_recovery_count = 0
        flapping_detected = False
        if self._recovery_repo is not None:
            recovery_observations = self._get_recovery_observations_for_cluster(cluster)
            recent_failure_count = sum(
                1 for obs in recovery_observations
                if obs.status in (RecoveryStatus.STILL_FAILING, RecoveryStatus.ESCALATED)
            )
            recent_recovery_count = sum(
                1 for obs in recovery_observations
                if obs.status == RecoveryStatus.RECOVERED
            )
            flapping_detected = any(
                obs.status == RecoveryStatus.RECURRENCE_DETECTED
                for obs in recovery_observations
            )

        # 5. Evaluate deterministic health state
        health_status: ClusterHealthStatus
        availability = 1.0

        if probe_result.status == ClusterHealthStatus.UNHEALTHY and "unreachable" in probe_result.message.lower():
            health_status = ClusterHealthStatus.UNAVAILABLE
            availability = 0.0
            reason_codes.append(RoutingReasonCode.UNAVAILABLE.value)
        elif (
            active_critical_incident_count >= self._thresholds.critical_incidents_unhealthy_threshold
            or latency_ms >= self._thresholds.latency_unhealthy_threshold_ms
            or (flapping_detected and self._thresholds.recovery_flapping_unhealthy)
        ):
            health_status = ClusterHealthStatus.UNHEALTHY
            availability = 0.5
            reason_codes.append(RoutingReasonCode.UNHEALTHY.value)
            if active_critical_incident_count > 0:
                reason_codes.append(RoutingReasonCode.ACTIVE_CRITICAL_INCIDENT.value)
            if flapping_detected:
                reason_codes.append(RoutingReasonCode.RECURRENCE_FLAPPING.value)
            if latency_ms >= self._thresholds.latency_unhealthy_threshold_ms:
                reason_codes.append(RoutingReasonCode.HIGH_LATENCY.value)
        elif (
            latency_ms >= self._thresholds.latency_degraded_threshold_ms
            or active_incident_count >= self._thresholds.active_incidents_degraded_threshold
            or recent_failure_count >= self._thresholds.recent_failures_degraded_threshold
            or probe_result.status == ClusterHealthStatus.DEGRADED
        ):
            health_status = ClusterHealthStatus.DEGRADED
            availability = 0.8
            reason_codes.append(RoutingReasonCode.DEGRADED.value)
            if latency_ms >= self._thresholds.latency_degraded_threshold_ms:
                reason_codes.append(RoutingReasonCode.HIGH_LATENCY.value)
            if recent_failure_count >= self._thresholds.recent_failures_degraded_threshold:
                reason_codes.append(RoutingReasonCode.RECENT_RECOVERY_FAILURE.value)
        else:
            health_status = ClusterHealthStatus.HEALTHY
            availability = 1.0
            reason_codes.append(RoutingReasonCode.HEALTHY.value)
            if latency_ms < self._thresholds.latency_degraded_threshold_ms:
                reason_codes.append(RoutingReasonCode.LOW_LATENCY.value)

        # 6. Provider-neutral capacity evaluation
        capacity_summary = CapacitySummary(
            status=CapacityStatus.CAPACITY_UNKNOWN,
            capacity_score=1.0 if health_status == ClusterHealthStatus.HEALTHY else 0.7,
            notes="Metrics pipeline not configured; capacity state is explicitly capacity_unknown.",
        )
        reason_codes.append(RoutingReasonCode.CAPACITY_UNKNOWN.value)

        snapshot = ClusterHealthSnapshot(
            cluster_id=cluster.cluster_id,
            tenant_id=cluster.tenant_id,
            provider=cluster.provider,
            environment=cluster.environment,
            region=cluster.region,
            health_status=health_status,
            api_latency_ms=round(latency_ms, 2),
            availability=availability,
            capacity_summary=capacity_summary,
            active_incident_count=active_incident_count,
            active_critical_incident_count=active_critical_incident_count,
            recent_failure_count=recent_failure_count,
            recent_recovery_count=recent_recovery_count,
            reason_codes=reason_codes,
            message=probe_result.message or f"Cluster evaluated as {health_status.value}.",
            metadata={
                "provider": cluster.provider,
                "region": cluster.region,
                "endpoint_ref": cluster.endpoint_ref,
            },
        )

        if persist and self._health_repo:
            self._health_repo.save(snapshot)

        return snapshot

    evaluate_cluster = collect_snapshot

    def collect_all_for_tenant(self, tenant_id: str) -> list[ClusterHealthSnapshot]:
        """Evaluate snapshots for all clusters belonging to a tenant."""
        if self._cluster_repo is None:
            return []
        if hasattr(self._cluster_repo, "list_for_tenant"):
            clusters = self._cluster_repo.list_for_tenant(tenant_id=tenant_id)
        else:
            clusters = self._cluster_repo.list(tenant_id=tenant_id)
        return [self.collect_snapshot(c) for c in clusters]

    def _get_active_incidents_for_cluster(self, cluster: Cluster) -> list[Incident]:
        """Fetch active (unresolved) incidents for the given cluster."""
        try:
            incidents: list[Incident] = []
            if hasattr(self._incident_repo, "list_for_tenant"):
                incidents = self._incident_repo.list_for_tenant(cluster.tenant_id)
            elif hasattr(self._incident_repo, "list_by_tenant"):
                incidents = self._incident_repo.list_by_tenant(cluster.tenant_id)
            elif hasattr(self._incident_repo, "list"):
                incidents = self._incident_repo.list(cluster.tenant_id)
            elif hasattr(self._incident_repo, "query"):
                res = self._incident_repo.query(cluster.tenant_id)
                incidents = res[0] if isinstance(res, tuple) else res
            else:
                return []
            return [
                inc for inc in incidents
                if getattr(inc, "cluster_id", None) == cluster.cluster_id
                and inc.status not in (IncidentStatus.RESOLVED,)
            ]
        except Exception:
            return []

    def _get_recovery_observations_for_cluster(self, cluster: Cluster) -> list[RecoveryObservation]:
        """Fetch active/recent recovery observations for the given cluster."""
        try:
            observations: list[RecoveryObservation] = []
            if hasattr(self._recovery_repo, "list_for_tenant"):
                observations = self._recovery_repo.list_for_tenant(cluster.tenant_id)
            elif hasattr(self._recovery_repo, "list_by_tenant"):
                observations = self._recovery_repo.list_by_tenant(cluster.tenant_id)
            elif hasattr(self._recovery_repo, "list"):
                observations = self._recovery_repo.list(cluster.tenant_id)
            elif hasattr(self._recovery_repo, "query"):
                res = self._recovery_repo.query(cluster.tenant_id)
                observations = res[0] if isinstance(res, tuple) else res
            else:
                return []
            return [
                obs for obs in observations
                if getattr(obs, "cluster_id", None) == cluster.cluster_id
                or (getattr(obs, "metadata", None) and obs.metadata.get("cluster_id") == cluster.cluster_id)
            ]
        except Exception:
            return []
