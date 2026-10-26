"""
M8 Phase 6 — Unit Tests for Cluster-Aware Telemetry Multiplexing & Live Observability Integration.

Verifies:
1. Endpoint configuration validation and credential scrubbing (no token in repr).
2. Cluster domain model extension (telemetry_endpoint_ref, zero-migration default).
3. ClusterTelemetryResolver resolution paths:
   - Explicit tenant-scoped registration map
   - Cluster repository domain object lookup
   - Environment variable resolution (JARVIS_PROMETHEUS_URL_<CLUSTER>)
   - Fallback restriction (only for minikube/local/default)
4. Strict tenant and cluster isolation (preventing cross-cluster / cross-tenant reuse).
5. Prometheus and VictoriaMetrics adapter instantiation and caching.
6. Multiplexed metric collection across distinct clusters with independent metrics.
7. Safe query failure / timeout handling with fail-closed semantics (SLIMetricStatus.QUERY_FAILURE).
8. Distinction between unobserved metrics (MISSING) and query failure (QUERY_FAILURE).
9. Independent SLI evaluation per cluster without global averaging.
10. One unhealthy cluster blocking coordinated lockstep progression.
11. Sequential progression blast-radius containment (failure halts next wave).
12. Unified multi-cluster status reporting with detailed SLI, telemetry, and progression state.
13. API endpoints (/api/v1/canary/multi-cluster/plans) with strict tenant isolation.
"""

from datetime import datetime, timezone
import os
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4
import pytest
from fastapi.testclient import TestClient

from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.multi_cluster import MultiClusterCanaryCoordinator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.canary.routing import (
    PreflightValidationResult,
    RoutingCapability,
    RoutingContext,
    RoutingVerificationResult,
    RoutingVerificationStatus,
    TrafficRoutingAdapter,
)
from jarvis.canary.state_machine import RolloutStateMachine
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    ClusterTelemetryEndpointConfig,
    ClusterTelemetryResolver,
    ComparativeTelemetryEvidence,
    InMemoryTelemetrySourceAdapter,
    PrometheusTelemetrySourceAdapter,
    TelemetryProviderType,
    VictoriaMetricsTelemetrySourceAdapter,
    WorkloadMetricPoint,
)
from jarvis.domain.actions import ConfigureTrafficRoutingAction
from jarvis.domain.canary import (
    CanaryMetricDifferential,
    CanaryRollout,
    ClusterCanaryStatus,
    MultiClusterCanaryAggregate,
    MultiClusterCanaryPlan,
    MultiClusterProgressionStrategy,
    MultiClusterRolloutState,
    ObservationWindowConfig,
    RolloutStage,
    RolloutStageEvaluation,
    RolloutState,
    SLIEvaluation,
    SLIMetricStatus,
    StageDecision,
)
from jarvis.domain.cluster import (
    Cluster,
    ClusterHealthStatus,
)


class MockRoutingAdapter(TrafficRoutingAdapter):
    @property
    def provider_name(self) -> str:
        return "NginxIngressCanaryAdapter"

    def get_capability(self, context: RoutingContext) -> RoutingCapability:
        return RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING

    def validate_preflight(self, context: RoutingContext) -> PreflightValidationResult:
        return PreflightValidationResult(
            is_valid=True,
            capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
            provider_name=self.provider_name,
        )

    def build_routing_action(
        self,
        context: RoutingContext,
        target_weight: float,
        *,
        task_id: str | None = None,
        idempotency_key: str | None = None,
        requested_by: Any = None,
    ) -> ConfigureTrafficRoutingAction:
        return ConfigureTrafficRoutingAction(
            action_id=f"act-{uuid4().hex[:8]}",
            tenant_id=context.tenant_id,
            task_id=task_id or f"tsk-{uuid4().hex[:8]}",
            idempotency_key=idempotency_key or f"idemp-{uuid4().hex[:8]}",
            cluster=context.cluster,
            namespace=context.namespace,
            workload_name=context.workload_name,
            canary_workload_name=context.canary_workload_name,
            target_weight=target_weight,
            routing_provider=self.provider_name,
            is_approximation=False,
            requested_by=requested_by or uuid4(),
        )

    def verify_routing(
        self,
        context: RoutingContext,
        target_weight: float,
    ) -> RoutingVerificationResult:
        return RoutingVerificationResult(
            status=RoutingVerificationStatus.VERIFIED,
            provider_name=self.provider_name,
            requested_weight=target_weight,
            verified_weight=target_weight,
            is_approximation=False,
        )

    def reconcile_routing(
        self,
        context: RoutingContext,
        desired_weight: float,
    ) -> RoutingVerificationResult:
        return self.verify_routing(context, desired_weight)

    def teardown_routing(self, context: RoutingContext) -> RoutingVerificationResult:
        return RoutingVerificationResult(
            status=RoutingVerificationStatus.VERIFIED,
            provider_name=self.provider_name,
            requested_weight=0.0,
            verified_weight=0.0,
            is_approximation=False,
        )


class MockClusterRepo:
    def __init__(self, clusters: list[Cluster]):
        self._clusters = {(c.tenant_id, c.name): c for c in clusters}

    def get_by_name(self, name: str, *, tenant_id: str, for_update: bool = False) -> Cluster | None:
        return self._clusters.get((tenant_id, name))

    def get(self, cluster_id: str, *, tenant_id: str, for_update: bool = False) -> Cluster | None:
        for c in self._clusters.values():
            if c.cluster_id == cluster_id and c.tenant_id == tenant_id:
                return c
        return None


# ===========================================================================
# 1. Endpoint Configuration Validation & Credential Safety
# ===========================================================================


def test_endpoint_config_validation():
    """Validates endpoint URL requirements and scheme restrictions."""
    cfg = ClusterTelemetryEndpointConfig(
        tenant_id="tenant-1",
        cluster="cluster-a",
        endpoint_url="http://prometheus-a.internal:9090/",
        provider=TelemetryProviderType.PROMETHEUS,
        timeout_seconds=7.5,
        auth_token="secret-token-12345",
    )
    assert cfg.endpoint_url == "http://prometheus-a.internal:9090"
    assert cfg.timeout_seconds == 7.5
    assert cfg.auth_token == "secret-token-12345"

    # Credential scrubbing: repr must not contain the raw secret token
    cfg_repr = repr(cfg)
    assert "secret-token-12345" not in cfg_repr

    # Rejects invalid characters (shell injection prevention)
    with pytest.raises(ValueError, match="prohibited characters"):
        ClusterTelemetryEndpointConfig(
            tenant_id="tenant-1",
            cluster="cluster-a",
            endpoint_url="http://prom.internal;rm -rf /",
        )

    # Rejects unsupported schemes
    with pytest.raises(ValueError, match="scheme must be http or https"):
        ClusterTelemetryEndpointConfig(
            tenant_id="tenant-1",
            cluster="cluster-a",
            endpoint_url="ftp://prom.internal:9090",
        )


def test_cluster_domain_model_telemetry_endpoint():
    """Validates telemetry_endpoint_ref field on Cluster domain model."""
    # Default is None
    c1 = Cluster(
        tenant_id="tenant-1",
        name="cluster-1",
        endpoint_ref="context://dev",
        credential_ref="vault://secret",
        environment="development",
    )
    assert c1.telemetry_endpoint_ref is None

    # Valid telemetry_endpoint_ref
    c2 = Cluster(
        tenant_id="tenant-1",
        name="cluster-2",
        endpoint_ref="context://dev",
        credential_ref="vault://secret",
        environment="development",
        telemetry_endpoint_ref="http://192.168.49.2:30090",
    )
    assert c2.telemetry_endpoint_ref == "http://192.168.49.2:30090"

    # Shell injection in telemetry_endpoint_ref rejected
    with pytest.raises(ValueError, match="prohibited characters"):
        Cluster(
            tenant_id="tenant-1",
            name="cluster-3",
            endpoint_ref="context://dev",
            credential_ref="vault://secret",
            environment="development",
            telemetry_endpoint_ref="http://prom:9090; rm -rf /",
        )


# ===========================================================================
# 2. ClusterTelemetryResolver Isolation & Resolution Paths
# ===========================================================================


def test_resolver_explicit_registry_and_tenant_isolation():
    """Verifies explicit registration and strict tenant/cluster isolation."""
    resolver = ClusterTelemetryResolver()

    cfg1 = ClusterTelemetryEndpointConfig(
        tenant_id="tenant-alpha",
        cluster="cluster-east",
        endpoint_url="http://prom-east.alpha.internal:9090",
        provider=TelemetryProviderType.PROMETHEUS,
    )
    cfg2 = ClusterTelemetryEndpointConfig(
        tenant_id="tenant-beta",
        cluster="cluster-east",
        endpoint_url="http://prom-east.beta.internal:9090",
        provider=TelemetryProviderType.VICTORIAMETRICS,
    )

    resolver.register_endpoint(cfg1)
    resolver.register_endpoint(cfg2)

    # Tenant alpha gets alpha config
    res_a = resolver.resolve_config("tenant-alpha", "cluster-east")
    assert res_a is not None
    assert res_a.endpoint_url == "http://prom-east.alpha.internal:9090"
    assert res_a.provider == TelemetryProviderType.PROMETHEUS

    # Tenant beta gets beta config
    res_b = resolver.resolve_config("tenant-beta", "cluster-east")
    assert res_b is not None
    assert res_b.endpoint_url == "http://prom-east.beta.internal:9090"
    assert res_b.provider == TelemetryProviderType.VICTORIAMETRICS

    # Unregistered cluster returns None (fails closed, no cross-cluster leak)
    assert resolver.resolve_config("tenant-alpha", "cluster-west") is None

    # Unregister works
    assert resolver.unregister_endpoint("tenant-alpha", "cluster-east") is True
    assert resolver.resolve_config("tenant-alpha", "cluster-east") is None


def test_resolver_cluster_repository_lookup():
    """Verifies resolver loads telemetry endpoint from Cluster domain object."""
    c1 = Cluster(
        tenant_id="tenant-1",
        name="cluster-prom",
        endpoint_ref="context://dev",
        credential_ref="vault://secret",
        environment="development",
        telemetry_endpoint_ref="http://prom-repo.internal:9090",
    )
    c2 = Cluster(
        tenant_id="tenant-1",
        name="cluster-vm",
        endpoint_ref="context://dev",
        credential_ref="vault://secret",
        environment="development",
        telemetry_endpoint_ref="victoriametrics://vm-repo.internal:8428",
    )
    repo = MockClusterRepo([c1, c2])
    resolver = ClusterTelemetryResolver(cluster_repo=repo)

    res1 = resolver.resolve_config("tenant-1", "cluster-prom")
    assert res1 is not None
    assert res1.endpoint_url == "http://prom-repo.internal:9090"
    assert res1.provider == TelemetryProviderType.PROMETHEUS

    res2 = resolver.resolve_config("tenant-1", "cluster-vm")
    assert res2 is not None
    assert res2.endpoint_url == "http://vm-repo.internal:8428"
    assert res2.provider == TelemetryProviderType.VICTORIAMETRICS

    # Cross-tenant query to repo returns None
    assert resolver.resolve_config("tenant-other", "cluster-prom") is None


def test_resolver_environment_variables_and_fallback_restriction(monkeypatch):
    """Verifies cluster-scoped env vars and fallback restrictions."""
    monkeypatch.setenv("JARVIS_PROMETHEUS_URL_CLUSTER_SOUTH", "http://prom-south.internal:9090")
    monkeypatch.setenv("JARVIS_TELEMETRY_URL_CLUSTER_NORTH", "http://vm-north.internal:8428")
    monkeypatch.setenv("JARVIS_TELEMETRY_PROVIDER_CLUSTER_NORTH", "victoriametrics")
    monkeypatch.setenv("JARVIS_PROMETHEUS_URL", "http://global-fallback:9090")

    resolver = ClusterTelemetryResolver()

    # Cluster south resolved via env var
    res_s = resolver.resolve_config("any-tenant", "cluster-south")
    assert res_s is not None
    assert res_s.endpoint_url == "http://prom-south.internal:9090"
    assert res_s.provider == TelemetryProviderType.PROMETHEUS

    # Cluster north resolved via env var with VictoriaMetrics provider
    res_n = resolver.resolve_config("any-tenant", "cluster-north")
    assert res_n is not None
    assert res_n.endpoint_url == "http://vm-north.internal:8428"
    assert res_n.provider == TelemetryProviderType.VICTORIAMETRICS

    # Minikube / local uses global fallback
    res_mini = resolver.resolve_config("any-tenant", "minikube")
    assert res_mini is not None
    assert res_mini.endpoint_url == "http://global-fallback:9090"

    # Arbitrary production cluster DOES NOT use global fallback (fails closed)
    res_prod = resolver.resolve_config("any-tenant", "production-cluster-eu")
    assert res_prod is None


def test_adapter_instantiation_and_caching():
    """Verifies adapter instantiation for Prometheus and VictoriaMetrics with caching."""
    resolver = ClusterTelemetryResolver()
    resolver.register_endpoint(
        ClusterTelemetryEndpointConfig(
            tenant_id="t1",
            cluster="c-prom",
            endpoint_url="http://prom.internal:9090",
            provider=TelemetryProviderType.PROMETHEUS,
        )
    )
    resolver.register_endpoint(
        ClusterTelemetryEndpointConfig(
            tenant_id="t1",
            cluster="c-vm",
            endpoint_url="http://vm.internal:8428",
            provider=TelemetryProviderType.VICTORIAMETRICS,
        )
    )

    adapter_prom = resolver.get_adapter("t1", "c-prom")
    assert isinstance(adapter_prom, PrometheusTelemetrySourceAdapter)
    assert adapter_prom.source_name == "prometheus"

    adapter_vm = resolver.get_adapter("t1", "c-vm")
    assert isinstance(adapter_vm, VictoriaMetricsTelemetrySourceAdapter)
    assert adapter_vm.source_name == "victoriametrics"

    # Cached retrieval
    assert resolver.get_adapter("t1", "c-prom") is adapter_prom
    assert resolver.get_adapter("t1", "c-vm") is adapter_vm


# ===========================================================================
# 3. Telemetry Multiplexing & Metric Collection
# ===========================================================================


def test_collector_multiplexing_different_clusters():
    """Verifies CanaryTelemetryCollector queries the resolved adapter per cluster."""
    now = datetime.now(timezone.utc)

    # Cluster 1: Healthy metrics
    def cluster_1_requester(promql: str, query_time: float | None, timeout: float):
        if "increase(http_requests_total" in promql:
            if 'status=~"5.."' in promql:
                return {"status": "success", "data": {"resultType": "vector", "result": [{"value": [now.timestamp(), "1"]}]}}
            return {"status": "success", "data": {"resultType": "vector", "result": [{"value": [now.timestamp(), "100"]}]}}
        elif "histogram_quantile" in promql:
            return {"status": "success", "data": {"resultType": "vector", "result": [{"value": [now.timestamp(), "45.0"]}]}}
        return {"status": "success", "data": {"resultType": "vector", "result": []}}

    # Cluster 2: Severe violation metrics
    def cluster_2_requester(promql: str, query_time: float | None, timeout: float):
        if "increase(http_requests_total" in promql:
            if 'status=~"5.."' in promql:
                return {"status": "success", "data": {"resultType": "vector", "result": [{"value": [now.timestamp(), "40"]}]}}
            return {"status": "success", "data": {"resultType": "vector", "result": [{"value": [now.timestamp(), "100"]}]}}
        elif "histogram_quantile" in promql:
            return {"status": "success", "data": {"resultType": "vector", "result": [{"value": [now.timestamp(), "250.0"]}]}}
        return {"status": "success", "data": {"resultType": "vector", "result": []}}

    adapter_1 = PrometheusTelemetrySourceAdapter("http://prom-1:9090", http_requester=cluster_1_requester)
    adapter_2 = VictoriaMetricsTelemetrySourceAdapter("http://vm-2:8428", http_requester=cluster_2_requester)

    resolver = ClusterTelemetryResolver()
    resolver._cached_adapters[("t1", "cluster-1")] = adapter_1
    resolver._cached_adapters[("t1", "cluster-2")] = adapter_2

    collector = CanaryTelemetryCollector(telemetry_resolver=resolver)

    # Collect for Cluster 1
    ev_1 = collector.collect_comparative_evidence(
        tenant_id="t1",
        workload_name="service-x",
        canary_workload_name="service-x-canary",
        namespace="default",
        cluster="cluster-1",
    )
    assert ev_1.collection_status == "SUCCESS"
    assert ev_1.provenance_ref.startswith("prometheus:cluster-1")
    assert ev_1.canary_metrics is not None
    assert ev_1.canary_metrics.error_rate_5xx_percent == 1.0
    assert ev_1.canary_metrics.p95_latency_ms == 45.0

    # Collect for Cluster 2
    ev_2 = collector.collect_comparative_evidence(
        tenant_id="t1",
        workload_name="service-x",
        canary_workload_name="service-x-canary",
        namespace="default",
        cluster="cluster-2",
    )
    assert ev_2.collection_status == "SUCCESS"
    assert ev_2.provenance_ref.startswith("victoriametrics:cluster-2")
    assert ev_2.canary_metrics is not None
    assert ev_2.canary_metrics.error_rate_5xx_percent == 40.0
    assert ev_2.canary_metrics.p95_latency_ms == 250.0


def test_query_failure_and_timeout_fail_closed():
    """Verifies that query failure produces collection_status='FAILED' and QUERY_FAILURE SLI."""
    def failing_requester(promql: str, query_time: float | None, timeout: float):
        raise TimeoutError("Prometheus connection timed out")

    adapter = PrometheusTelemetrySourceAdapter("http://prom-fail:9090", http_requester=failing_requester)
    resolver = ClusterTelemetryResolver()
    resolver._cached_adapters[("t1", "cluster-fail")] = adapter

    collector = CanaryTelemetryCollector(telemetry_resolver=resolver)
    evidence = collector.collect_comparative_evidence(
        tenant_id="t1",
        workload_name="service-y",
        canary_workload_name="service-y-canary",
        namespace="default",
        cluster="cluster-fail",
    )

    assert evidence.collection_status == "FAILED"
    assert evidence.is_missing_data is True
    assert "timed out" in (evidence.error_message or "").lower()

    evaluator = CanaryEvaluator()
    policy = RolloutPolicyConfig.default_for_environment("t1", "development")
    stage_eval = evaluator.evaluate_stage_evidence(
        rollout_id="ro-fail",
        tenant_id="t1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=policy,
    )

    # Fails closed
    assert stage_eval.decision == StageDecision.INCONCLUSIVE
    assert stage_eval.differential.sli_evaluations is not None
    assert stage_eval.differential.sli_evaluations["error_rate"].status == SLIMetricStatus.QUERY_FAILURE


def test_unobserved_metrics_distinguished_from_query_failure():
    """Verifies that empty results from healthy Prometheus evaluate as MISSING rather than QUERY_FAILURE."""
    def empty_requester(promql: str, query_time: float | None, timeout: float):
        return {"status": "success", "data": {"resultType": "vector", "result": []}}

    adapter = PrometheusTelemetrySourceAdapter("http://prom-empty:9090", http_requester=empty_requester)
    resolver = ClusterTelemetryResolver()
    resolver._cached_adapters[("t1", "cluster-empty")] = adapter

    collector = CanaryTelemetryCollector(telemetry_resolver=resolver)
    evidence = collector.collect_comparative_evidence(
        tenant_id="t1",
        workload_name="service-z",
        canary_workload_name="service-z-canary",
        namespace="default",
        cluster="cluster-empty",
    )

    assert evidence.collection_status == "MISSING_DATA"
    assert evidence.is_missing_data is True

    evaluator = CanaryEvaluator()
    policy = RolloutPolicyConfig.default_for_environment("t1", "development")
    stage_eval = evaluator.evaluate_stage_evidence(
        rollout_id="ro-empty",
        tenant_id="t1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        evidence=evidence,
        policy=policy,
    )

    assert stage_eval.decision == StageDecision.INCONCLUSIVE
    assert stage_eval.differential.sli_evaluations["error_rate"].status == SLIMetricStatus.MISSING


# ===========================================================================
# 4. Multi-Cluster Coordinated Progression & Blast Radius Containment
# ===========================================================================


def test_multi_cluster_coordinated_one_unhealthy_blocks_all():
    """
    Verifies that in COORDINATED progression, if Cluster 1 is healthy but Cluster 2
    encounters an SLI violation or query failure, progression does NOT advance
    and coordinated abort/recovery is triggered.
    """
    c1 = Cluster(tenant_id="t1", name="cluster-1", endpoint_ref="context://c1", credential_ref="v://1", environment="development")
    c2 = Cluster(tenant_id="t1", name="cluster-2", endpoint_ref="context://c2", credential_ref="v://2", environment="development")
    cluster_repo = MockClusterRepo([c1, c2])

    rollout_repo = PostgresCanaryRolloutRepository()
    routing_registry = MagicMock()
    routing_registry.resolve_for_context.return_value = MockRoutingAdapter()

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=rollout_repo,
        routing_registry=routing_registry,
    )

    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=rollout_repo,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id="t1",
        workload_name="api-gateway",
        target_image="api-gateway:v2",
        stable_image="api-gateway:v1",
        clusters=["cluster-1", "cluster-2"],
        strategy=MultiClusterProgressionStrategy.COORDINATED,
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.PROGRESSING
    assert len(agg.cluster_statuses) == 2

    # Cluster 1 is eligible
    ro_1 = rollout_repo.get_rollout(agg.cluster_statuses["cluster-1"].rollout_id, "t1")
    ro_1.current_state = RolloutState.ELIGIBLE_PROGRESSION
    rollout_repo.save_rollout(ro_1)

    # Cluster 2 has query failure / inconclusive
    ro_2 = rollout_repo.get_rollout(agg.cluster_statuses["cluster-2"].rollout_id, "t1")
    ro_2.current_state = RolloutState.STAGE_EVALUATING
    ro_2.latest_decision = StageDecision.INCONCLUSIVE
    rollout_repo.save_rollout(ro_2)

    # Progression check: must NOT advance because Cluster 2 is not eligible
    agg_after = mc_coord.progress_multi_cluster_rollout(plan.plan_id, "t1")
    assert agg_after.state == MultiClusterRolloutState.PROGRESSING
    # Still at stage 1
    assert agg_after.cluster_statuses["cluster-1"].current_stage == RolloutStage.STAGE_1_CANARY_10
    assert agg_after.cluster_statuses["cluster-2"].current_stage == RolloutStage.STAGE_1_CANARY_10


def test_multi_cluster_sequential_progression_failure_containment():
    """
    Verifies sequential blast-radius containment:
    If Wave 1 (Cluster 1) aborts, Cluster 2 is NEVER touched.
    """
    c1 = Cluster(tenant_id="t1", name="cluster-1", endpoint_ref="context://c1", credential_ref="v://1", environment="development")
    c2 = Cluster(tenant_id="t1", name="cluster-2", endpoint_ref="context://c2", credential_ref="v://2", environment="development")
    cluster_repo = MockClusterRepo([c1, c2])

    rollout_repo = PostgresCanaryRolloutRepository()
    routing_registry = MagicMock()
    routing_registry.resolve_for_context.return_value = MockRoutingAdapter()

    coordinator = CanaryRolloutCoordinator(
        rollout_repo=rollout_repo,
        routing_registry=routing_registry,
    )

    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=rollout_repo,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id="t1",
        workload_name="payment-svc",
        target_image="payment-svc:v2",
        stable_image="payment-svc:v1",
        clusters=["cluster-1", "cluster-2"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
    )

    agg = mc_coord.create_multi_cluster_rollout(plan)
    assert agg.cluster_statuses["cluster-1"].rollout_id is not None
    assert agg.cluster_statuses["cluster-2"].rollout_id is None  # Untouched

    # Simulate Cluster 1 abort
    ro_1 = rollout_repo.get_rollout(agg.cluster_statuses["cluster-1"].rollout_id, "t1")
    ro_1.current_state = RolloutState.ABORTED
    rollout_repo.save_rollout(ro_1)

    agg_progressed = mc_coord.progress_multi_cluster_rollout(plan.plan_id, "t1")
    assert agg_progressed.state == MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED
    assert "halted; subsequent clusters preserved untouched" in (agg_progressed.failure_reason or "")
    # Cluster 2 remained untouched
    assert agg_progressed.cluster_statuses["cluster-2"].rollout_id is None


# ===========================================================================
# 5. Unified Status Reporting & API Integration
# ===========================================================================


def test_unified_status_reporting_fields():
    """Verifies that _sync_aggregate_statuses populates all required telemetry and progression fields."""
    c1 = Cluster(tenant_id="t1", name="cluster-1", endpoint_ref="context://c1", credential_ref="v://1", environment="development")
    cluster_repo = MockClusterRepo([c1])
    rollout_repo = PostgresCanaryRolloutRepository()

    coordinator = CanaryRolloutCoordinator(rollout_repo=rollout_repo)
    mc_coord = MultiClusterCanaryCoordinator(coordinator=coordinator, cluster_repository=cluster_repo, rollout_repo=rollout_repo)

    plan = MultiClusterCanaryPlan(
        tenant_id="t1",
        workload_name="cart-service",
        target_image="cart:v2",
        stable_image="cart:v1",
        clusters=["cluster-1"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    ro_id = agg.cluster_statuses["cluster-1"].rollout_id

    # Create real evaluation
    diff = CanaryMetricDifferential.calculate(
        baseline_err=1.0,
        canary_err=1.0,
        baseline_p95=50.0,
        canary_p95=50.0,
        sample_count=100,
        min_samples=10,
        sli_evaluations={
            "error_rate": SLIEvaluation(metric_name="error_rate", status=SLIMetricStatus.HEALTHY),
            "p95_latency": SLIEvaluation(metric_name="p95_latency", status=SLIMetricStatus.HEALTHY),
        },
    )
    latest_eval = RolloutStageEvaluation(
        evaluation_id="eval-123",
        rollout_id=ro_id,
        tenant_id="t1",
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        decision=StageDecision.SAFE_TO_PROGRESS,
        differential=diff,
        decision_reason="SAFE_TO_PROGRESS: clean metrics",
    )

    ro = rollout_repo.get_rollout(ro_id, "t1")
    ro.current_state = RolloutState.STAGE_EVALUATING
    ro.verified_weight = 10.0
    ro.latest_decision = StageDecision.SAFE_TO_PROGRESS
    ro.latest_evaluation = latest_eval
    rollout_repo.save_rollout(ro)

    # Sync
    mc_coord._sync_aggregate_statuses(agg)
    status = agg.cluster_statuses["cluster-1"]

    assert status.verified_weight == 10.0
    assert status.latest_decision == StageDecision.SAFE_TO_PROGRESS
    assert status.progression_status == "evaluating"
    assert status.telemetry_status == "healthy"
    assert status.sli_evaluations == {"error_rate": "healthy", "p95_latency": "healthy"}
    assert status.is_stale is False
    assert status.query_failure is False


def test_api_multi_cluster_endpoints_and_tenant_isolation():
    """Verifies FastAPI endpoints for creating, listing, and retrieving multi-cluster plans with strict tenant isolation."""
    from jarvis.api.app import app
    from jarvis.api.auth import AuthenticatedContext, get_authenticated_context
    from jarvis.api.dependencies import get_multi_cluster_canary_coordinator

    # In-memory test setup
    c1 = Cluster(tenant_id="tenant-alpha", name="cluster-alpha", endpoint_ref="context://c1", credential_ref="v://1", environment="development")
    cluster_repo = MockClusterRepo([c1])
    rollout_repo = PostgresCanaryRolloutRepository()
    routing_registry = MagicMock()
    routing_registry.resolve_for_context.return_value = MockRoutingAdapter()

    coordinator = CanaryRolloutCoordinator(rollout_repo=rollout_repo, routing_registry=routing_registry)
    mc_coordinator = MultiClusterCanaryCoordinator(
        coordinator=coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=rollout_repo,
    )

    app.dependency_overrides[get_multi_cluster_canary_coordinator] = lambda: mc_coordinator

    # 1. Tenant Alpha creates plan
    app.dependency_overrides[get_authenticated_context] = lambda: AuthenticatedContext(
        tenant_id="tenant-alpha", user_id="user-a", roles=["operator"]
    )
    client = TestClient(app)

    create_payload = {
        "workload_name": "checkout-svc",
        "target_image": "checkout:v2",
        "stable_image": "checkout:v1",
        "clusters": ["cluster-alpha"],
        "namespace": "development",
        "environment": "development",
        "strategy": "SEQUENTIAL",
    }
    resp = client.post("/api/v1/canary/multi-cluster/plans", json=create_payload)
    assert resp.status_code == 201
    data = resp.json()
    plan_id = data["plan_id"]
    assert data["tenant_id"] == "tenant-alpha"
    assert "cluster-alpha" in data["cluster_statuses"]

    # 2. Tenant Alpha gets plan
    resp_get = client.get(f"/api/v1/canary/multi-cluster/plans/{plan_id}")
    assert resp_get.status_code == 200
    assert resp_get.json()["plan_id"] == plan_id

    # 3. Tenant Alpha lists plans
    resp_list = client.get("/api/v1/canary/multi-cluster/plans")
    assert resp_list.status_code == 200
    assert resp_list.json()["total"] >= 1

    # 4. Cross-Tenant lookup by Tenant Beta returns 404 (strictly isolated)
    app.dependency_overrides[get_authenticated_context] = lambda: AuthenticatedContext(
        tenant_id="tenant-beta", user_id="user-b", roles=["operator"]
    )
    resp_forbidden = client.get(f"/api/v1/canary/multi-cluster/plans/{plan_id}")
    assert resp_forbidden.status_code == 404

    # Cleanup overrides
    app.dependency_overrides.clear()
