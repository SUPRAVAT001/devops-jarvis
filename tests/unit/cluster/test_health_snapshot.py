"""
Unit tests for Cluster Health Snapshot, Health States, and Provider-Neutral Health Collection.

DevOps Jarvis — M3 Phase 3A: Capability 1, 2, 3, 12, 13, 14.
"""

from datetime import datetime, timezone, timedelta
from unittest.mock import MagicMock

import pytest

from jarvis.cluster.health import (
    ClusterHealthCollector,
    InMemoryClusterHealthRepository,
)
from jarvis.cluster.repository import InMemoryClusterRepository
from jarvis.domain.cluster import (
    CapacityStatus,
    CapacitySummary,
    Cluster,
    ClusterHealthSnapshot,
    ClusterHealthStatus,
    ClusterHealthThresholds,
    RoutingReasonCode,
)
from jarvis.domain.incident import EventSeverity, Incident, IncidentStatus
from jarvis.domain.recovery import RecoveryObservation, RecoveryStatus


# =========================================================================
# CAPABILITY 1 & 2: HEALTH SNAPSHOT DOMAIN MODEL & DETERMINISTIC THRESHOLDS
# =========================================================================


class TestClusterHealthSnapshotDomain:
    """Tests for typed domain models, thresholds, and immutability."""

    def test_default_thresholds_no_magic_numbers(self):
        thresholds = ClusterHealthThresholds()
        assert thresholds.latency_degraded_threshold_ms == 500.0
        assert thresholds.latency_unhealthy_threshold_ms == 2000.0
        assert thresholds.critical_incidents_unhealthy_threshold == 1
        assert thresholds.active_incidents_degraded_threshold == 2
        assert thresholds.error_rate_degraded_threshold == 0.05
        assert thresholds.error_rate_unhealthy_threshold == 0.20
        assert thresholds.recent_failures_degraded_threshold == 1
        assert thresholds.recovery_flapping_unhealthy is True

    def test_snapshot_creation_safe_no_credentials(self):
        snapshot = ClusterHealthSnapshot(
            cluster_id="cluster-dev-1",
            tenant_id="tenant-alpha",
            provider="minikube",
            environment="development",
            region="local",
            health_status=ClusterHealthStatus.HEALTHY,
            api_latency_ms=45.2,
            availability=1.0,
            capacity_summary=CapacitySummary(
                status=CapacityStatus.CAPACITY_UNKNOWN,
                notes="Metrics server not installed.",
            ),
            active_incident_count=0,
            active_critical_incident_count=0,
            recent_failure_count=0,
            recent_recovery_count=1,
            reason_codes=[RoutingReasonCode.HEALTHY.value],
        )

        assert snapshot.cluster_id == "cluster-dev-1"
        assert snapshot.tenant_id == "tenant-alpha"
        assert snapshot.health_status == ClusterHealthStatus.HEALTHY
        assert snapshot.capacity_summary.status == CapacityStatus.CAPACITY_UNKNOWN
        # Verify no credentials can exist in the model
        assert not hasattr(snapshot, "kubeconfig")
        assert not hasattr(snapshot, "token")
        assert not hasattr(snapshot, "client_certificate")

    def test_capacity_status_unknown_is_explicit(self):
        """Capacity foundation: no invented numbers when metrics unavailable."""
        cap = CapacitySummary(status=CapacityStatus.CAPACITY_UNKNOWN)
        assert cap.status == CapacityStatus.CAPACITY_UNKNOWN
        assert cap.allocatable_cpu is None
        assert cap.allocatable_memory is None
        assert cap.allocatable_pods is None
        assert cap.capacity_score == 1.0  # Safe neutral default


# =========================================================================
# CAPABILITY 3: PROVIDER-NEUTRAL HEALTH COLLECTOR
# =========================================================================


class TestClusterHealthCollector:
    """Tests for ClusterHealthCollector without cloud-specific conditional logic."""

    @pytest.fixture
    def tenant_id(self):
        return "tenant-prod-42"

    @pytest.fixture
    def cluster_repo(self):
        return InMemoryClusterRepository()

    @pytest.fixture
    def health_repo(self):
        return InMemoryClusterRepository()  # will use InMemoryClusterHealthRepository for health

    @pytest.fixture
    def collector(self, cluster_repo):
        health_store = InMemoryClusterHealthRepository()
        return ClusterHealthCollector(
            cluster_repository=cluster_repo,
            health_repository=health_store,
        )

    def test_evaluate_healthy_cluster(self, collector, tenant_id):
        cluster = Cluster(
            tenant_id=tenant_id,
            name="dev-cluster",
            provider="minikube",
            environment="development",
            region="local",
            endpoint_ref="local://context",
            credential_ref="kubeconfig:local",
            enabled=True,
        )

        mock_cf = MagicMock()
        from jarvis.cluster.connection import ClusterHealthCheckResult
        mock_cf.health_check.return_value = ClusterHealthCheckResult(
            status=ClusterHealthStatus.HEALTHY,
            latency_ms=42.0,
            checked_at=datetime.now(timezone.utc),
            message="Cluster healthy",
        )
        collector._client_factory = mock_cf

        snapshot = collector.evaluate_cluster(cluster)

        assert snapshot.health_status == ClusterHealthStatus.HEALTHY
        assert snapshot.api_latency_ms == 42.0
        assert snapshot.availability == 1.0
        assert RoutingReasonCode.HEALTHY.value in snapshot.reason_codes
        assert snapshot.capacity_summary.status == CapacityStatus.CAPACITY_UNKNOWN

    def test_evaluate_degraded_cluster_on_high_latency(self, collector, tenant_id):
        cluster = Cluster(
            tenant_id=tenant_id,
            name="eks-staging",
            provider="aws-eks",
            environment="staging",
            region="us-east-1",
            endpoint_ref="https://12345.eks.amazonaws.com",
            credential_ref="vault:eks-role",
            enabled=True,
        )

        # Latency 750ms > 500ms degraded threshold
        mock_cf = MagicMock()
        from jarvis.cluster.connection import ClusterHealthCheckResult
        mock_cf.health_check.return_value = ClusterHealthCheckResult(
            status=ClusterHealthStatus.HEALTHY,
            latency_ms=750.0,
            checked_at=datetime.now(timezone.utc),
            message="High latency response",
        )
        collector._client_factory = mock_cf

        snapshot = collector.evaluate_cluster(cluster)

        assert snapshot.health_status == ClusterHealthStatus.DEGRADED
        assert snapshot.api_latency_ms == 750.0
        assert RoutingReasonCode.HIGH_LATENCY.value in snapshot.reason_codes

    def test_evaluate_unhealthy_cluster_on_extreme_latency(self, collector, tenant_id):
        cluster = Cluster(
            tenant_id=tenant_id,
            name="gke-prod",
            provider="gcp-gke",
            environment="production",
            region="us-central1",
            endpoint_ref="https://container.googleapis.com/v1/projects/my-p/clusters/c1",
            credential_ref="vault:gke-wif",
            enabled=True,
        )

        # Latency 2500ms > 2000ms unhealthy threshold
        mock_cf = MagicMock()
        from jarvis.cluster.connection import ClusterHealthCheckResult
        mock_cf.health_check.return_value = ClusterHealthCheckResult(
            status=ClusterHealthStatus.HEALTHY,
            latency_ms=2500.0,
            checked_at=datetime.now(timezone.utc),
            message="Severe API latency",
        )
        collector._client_factory = mock_cf

        snapshot = collector.evaluate_cluster(cluster)

        assert snapshot.health_status == ClusterHealthStatus.UNHEALTHY
        assert snapshot.api_latency_ms == 2500.0
        assert RoutingReasonCode.UNHEALTHY.value in snapshot.reason_codes

    def test_evaluate_unavailable_cluster_on_connection_failure(self, collector, tenant_id):
        cluster = Cluster(
            tenant_id=tenant_id,
            name="aks-prod",
            provider="azure-aks",
            environment="production",
            region="eastus",
            endpoint_ref="https://aks-mycorp.azmk8s.io:443",
            credential_ref="vault:aks-msi",
            enabled=True,
        )

        # API connection failure
        mock_cf = MagicMock()
        from jarvis.cluster.connection import ClusterHealthCheckResult
        mock_cf.health_check.return_value = ClusterHealthCheckResult(
            status=ClusterHealthStatus.UNHEALTHY,
            latency_ms=0.0,
            checked_at=datetime.now(timezone.utc),
            message="Connection refused: cluster unreachable",
        )
        collector._client_factory = mock_cf

        snapshot = collector.evaluate_cluster(cluster)

        assert snapshot.health_status == ClusterHealthStatus.UNAVAILABLE
        assert snapshot.availability == 0.0
        assert RoutingReasonCode.UNAVAILABLE.value in snapshot.reason_codes


# =========================================================================
# CAPABILITY 12 & 13: INCIDENT & RECOVERY FEEDBACK INTEGRATION
# =========================================================================


class TestIncidentAndRecoveryFeedback:
    """Tests integrating existing M2 Incident & Recovery telemetry into health signals."""

    @pytest.fixture
    def tenant_id(self):
        return "tenant-feedback"

    def test_critical_incident_marks_cluster_unhealthy(self, tenant_id):
        cluster = Cluster(
            tenant_id=tenant_id,
            name="cluster-crit",
            provider="minikube",
            environment="production",
            endpoint_ref="local://context",
            credential_ref="kubeconfig:local",
        )

        now = datetime.now(timezone.utc)
        mock_incident_repo = MagicMock()
        mock_incident = Incident(
            tenant_id=tenant_id,
            cluster_id=cluster.cluster_id,
            status=IncidentStatus.OPEN,
            severity=EventSeverity.CRITICAL,
            title="Pod CrashLoopBackOff on payment-gateway",
            summary="Payment service failing liveness probes",
            started_at=now - timedelta(minutes=15),
            last_observed_at=now,
            environment="production",
            dedup_key="payment-crashloop",
        )
        mock_incident_repo.list_for_tenant.return_value = [mock_incident]

        from jarvis.cluster.connection import ClusterHealthCheckResult
        mock_cf = MagicMock()
        mock_cf.health_check.return_value = ClusterHealthCheckResult(
            status=ClusterHealthStatus.HEALTHY,
            latency_ms=30.0,
            checked_at=now,
            message="API healthy",
        )

        collector = ClusterHealthCollector(
            client_factory=mock_cf,
            incident_repository=mock_incident_repo,
        )

        snapshot = collector.evaluate_cluster(cluster)

        assert snapshot.health_status == ClusterHealthStatus.UNHEALTHY
        assert snapshot.active_critical_incident_count == 1
        assert RoutingReasonCode.ACTIVE_CRITICAL_INCIDENT.value in snapshot.reason_codes

    def test_active_warning_incidents_degrades_cluster(self, tenant_id):
        cluster = Cluster(
            tenant_id=tenant_id,
            name="cluster-warn",
            provider="minikube",
            environment="production",
            endpoint_ref="local://context",
            credential_ref="kubeconfig:local",
        )

        now = datetime.now(timezone.utc)
        mock_incident_repo = MagicMock()
        inc1 = Incident(
            tenant_id=tenant_id,
            cluster_id=cluster.cluster_id,
            status=IncidentStatus.INVESTIGATING,
            severity=EventSeverity.WARNING,
            title="High memory usage",
            summary="Memory pressure on worker",
            started_at=now - timedelta(minutes=10),
            last_observed_at=now,
            environment="production",
            dedup_key="mem-pressure",
        )
        inc2 = Incident(
            tenant_id=tenant_id,
            cluster_id=cluster.cluster_id,
            status=IncidentStatus.INVESTIGATING,
            severity=EventSeverity.ERROR,
            title="Elevated 5xx rate",
            summary="5xx on auth proxy",
            started_at=now - timedelta(minutes=5),
            last_observed_at=now,
            environment="production",
            dedup_key="5xx-auth",
        )
        mock_incident_repo.list_for_tenant.return_value = [inc1, inc2]

        from jarvis.cluster.connection import ClusterHealthCheckResult
        mock_cf = MagicMock()
        mock_cf.health_check.return_value = ClusterHealthCheckResult(
            status=ClusterHealthStatus.HEALTHY,
            latency_ms=35.0,
            checked_at=now,
            message="API healthy",
        )

        collector = ClusterHealthCollector(
            client_factory=mock_cf,
            incident_repository=mock_incident_repo,
        )

        snapshot = collector.evaluate_cluster(cluster)

        # 2 active incidents >= active_incidents_degraded_threshold (2)
        assert snapshot.health_status == ClusterHealthStatus.DEGRADED
        assert snapshot.active_incident_count == 2
        assert snapshot.active_critical_incident_count == 0

    def test_recovery_recurrence_flapping_marks_cluster_unhealthy(self, tenant_id):
        cluster = Cluster(
            tenant_id=tenant_id,
            name="cluster-flapping",
            provider="minikube",
            environment="production",
            endpoint_ref="local://context",
            credential_ref="kubeconfig:local",
        )

        now = datetime.now(timezone.utc)
        mock_recovery_repo = MagicMock()
        flapping_obs = RecoveryObservation(
            tenant_id=tenant_id,
            incident_id="inc-1",
            proposal_id="prop-1",
            task_id="task-1",
            status=RecoveryStatus.RECURRENCE_DETECTED,
            attempt_number=2,
            max_attempts=3,
            observation_window_seconds=300,
            cooldown_seconds=60,
            started_at=now - timedelta(minutes=5),
            deadline=now + timedelta(minutes=5),
            recurrence_fingerprint="fp-payment-flapping",
            metadata={"cluster_id": cluster.cluster_id},
        )
        mock_recovery_repo.list_for_tenant.return_value = [flapping_obs]

        from jarvis.cluster.connection import ClusterHealthCheckResult
        mock_cf = MagicMock()
        mock_cf.health_check.return_value = ClusterHealthCheckResult(
            status=ClusterHealthStatus.HEALTHY,
            latency_ms=25.0,
            checked_at=now,
            message="API healthy",
        )

        collector = ClusterHealthCollector(
            client_factory=mock_cf,
            recovery_repository=mock_recovery_repo,
        )

        snapshot = collector.evaluate_cluster(cluster)

        assert snapshot.health_status == ClusterHealthStatus.UNHEALTHY
        assert RoutingReasonCode.RECURRENCE_FLAPPING.value in snapshot.reason_codes
