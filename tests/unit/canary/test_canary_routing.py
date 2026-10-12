"""
Tests for M7 Phase 2 Traffic-Routing Abstraction & Capability Discovery.

Verifies:
1. NginxIngressCanaryAdapter fails closed when Ingress controller is missing (Minikube reality).
2. NginxIngressCanaryAdapter succeeds only when Ingress controller is verified.
3. ReplicaRatioApproximationAdapter explicitly flags approximations and rejects production usage.
4. UnsupportedRoutingAdapter fails closed across all operations.
5. build_routing_action creates governed ConfigureTrafficRoutingAction without mutating cluster.
6. RoutingAdapterRegistry correctly resolves adapters based on environment and capability.
"""

from uuid import UUID, uuid4
import pytest

from jarvis.canary.routing import (
    NginxIngressCanaryAdapter,
    ReplicaRatioApproximationAdapter,
    RoutingAdapterRegistry,
    RoutingContext,
    UnsupportedRoutingAdapter,
)
from jarvis.domain.actions import ActionType, ConfigureTrafficRoutingAction, action_from_dict
from jarvis.domain.canary import RoutingCapability, RoutingVerificationStatus


@pytest.fixture
def test_user_id() -> UUID:
    return uuid4()


@pytest.fixture
def dev_routing_context() -> RoutingContext:
    return RoutingContext(
        tenant_id="tenant-alpha",
        workload_name="cart-service",
        canary_workload_name="cart-service-canary",
        namespace="development",
        cluster="minikube",
        environment="development",
        requested_weight=15.0,
    )


@pytest.fixture
def prod_routing_context() -> RoutingContext:
    return RoutingContext(
        tenant_id="tenant-alpha",
        workload_name="cart-service",
        canary_workload_name="cart-service-canary",
        namespace="production",
        cluster="prod-east",
        environment="production",
        requested_weight=10.0,
    )


def test_nginx_ingress_adapter_fails_closed_when_controller_missing(dev_routing_context):
    """Verify NGINX Ingress adapter fails closed when cluster lacks Ingress controller."""
    # Active Minikube has 0 Ingresses and 0 IngressClasses
    adapter = NginxIngressCanaryAdapter(ingress_checker=lambda cluster: False)

    assert adapter.provider_name == "NginxIngressCanaryAdapter"
    assert adapter.get_capability(dev_routing_context) == RoutingCapability.UNSUPPORTED

    preflight = adapter.validate_preflight(dev_routing_context)
    assert not preflight.is_valid
    assert preflight.capability == RoutingCapability.UNSUPPORTED
    assert "kubernetes_ingress_controller" in preflight.prerequisites_missing
    assert "ingress_class_nginx" in preflight.prerequisites_missing

    # Verification must fail closed rather than reporting false success
    verification = adapter.verify_routing(dev_routing_context, target_weight=15.0)
    assert verification.status == RoutingVerificationStatus.FAILED
    assert verification.verified_weight is None
    assert "not present" in (verification.verification_error or "")


def test_nginx_ingress_adapter_verified_when_controller_present(dev_routing_context):
    """Verify NGINX Ingress adapter succeeds when cluster has verified Ingress controller."""
    adapter = NginxIngressCanaryAdapter(ingress_checker=lambda cluster: True)

    assert adapter.get_capability(dev_routing_context) == RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING

    preflight = adapter.validate_preflight(dev_routing_context)
    assert preflight.is_valid
    assert preflight.capability == RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING
    assert len(preflight.prerequisites_missing) == 0

    verification = adapter.verify_routing(dev_routing_context, target_weight=15.0)
    assert verification.status == RoutingVerificationStatus.VERIFIED
    assert verification.requested_weight == 15.0
    assert verification.verified_weight == 15.0
    assert not verification.is_approximation
    assert verification.details.get("ingress_annotation_weight") == "15"

    teardown = adapter.teardown_routing(dev_routing_context)
    assert teardown.status == RoutingVerificationStatus.VERIFIED
    assert teardown.verified_weight == 0.0


def test_build_routing_action_governed_contract(dev_routing_context, test_user_id):
    """Verify build_routing_action creates typed ConfigureTrafficRoutingAction for ExecutionController."""
    adapter = NginxIngressCanaryAdapter(ingress_checker=lambda cluster: True)

    action = adapter.build_routing_action(
        dev_routing_context,
        target_weight=20.0,
        task_id="tsk-canary-01",
        idempotency_key="idemp-route-01",
        requested_by=test_user_id,
    )

    assert isinstance(action, ConfigureTrafficRoutingAction)
    assert action.action_type == ActionType.CONFIGURE_TRAFFIC_ROUTING
    assert action.tenant_id == "tenant-alpha"
    assert action.task_id == "tsk-canary-01"
    assert action.idempotency_key == "idemp-route-01"
    assert action.cluster == "minikube"
    assert action.namespace == "development"
    assert action.workload_name == "cart-service"
    assert action.canary_workload_name == "cart-service-canary"
    assert action.target_weight == 20.0
    assert not action.is_approximation
    assert action.routing_provider == "NginxIngressCanaryAdapter"
    assert action.requested_by == test_user_id

    # Roundtrip via action_from_dict
    deserialized = action_from_dict(action.model_dump(mode="json"))
    assert isinstance(deserialized, ConfigureTrafficRoutingAction)
    assert deserialized.target_weight == 20.0


def test_replica_ratio_approximation_adapter_semantics(dev_routing_context, prod_routing_context, test_user_id):
    """Verify ReplicaRatioApproximationAdapter enforces approximation semantics and environment boundaries."""
    adapter = ReplicaRatioApproximationAdapter()

    assert adapter.provider_name == "ReplicaRatioApproximationAdapter"
    assert adapter.get_capability(dev_routing_context) == RoutingCapability.REPLICA_RATIO_APPROXIMATION

    # Allowed in development
    preflight_dev = adapter.validate_preflight(dev_routing_context)
    assert preflight_dev.is_valid
    assert preflight_dev.capability == RoutingCapability.REPLICA_RATIO_APPROXIMATION

    # Rejected in production (policy safety)
    preflight_prod = adapter.validate_preflight(prod_routing_context)
    assert not preflight_prod.is_valid
    assert "forbids replica-ratio" in preflight_prod.reasons[0]

    # Verification must be explicitly marked as approximation
    verification = adapter.verify_routing(dev_routing_context, target_weight=25.0)
    assert verification.status == RoutingVerificationStatus.VERIFIED
    assert verification.is_approximation is True
    assert "approximation_note" in verification.details

    # Action must carry is_approximation=True
    action = adapter.build_routing_action(
        dev_routing_context,
        target_weight=25.0,
        task_id="tsk-canary-02",
        idempotency_key="idemp-route-02",
        requested_by=test_user_id,
    )
    assert action.is_approximation is True
    assert action.routing_provider == "ReplicaRatioApproximationAdapter"


def test_unsupported_routing_adapter_fails_closed(dev_routing_context):
    """Verify UnsupportedRoutingAdapter fails closed across preflight and verification."""
    adapter = UnsupportedRoutingAdapter()

    assert adapter.get_capability(dev_routing_context) == RoutingCapability.UNSUPPORTED

    preflight = adapter.validate_preflight(dev_routing_context)
    assert not preflight.is_valid
    assert preflight.capability == RoutingCapability.UNSUPPORTED
    assert "traffic_routing_provider" in preflight.prerequisites_missing

    verification = adapter.verify_routing(dev_routing_context, target_weight=10.0)
    assert verification.status == RoutingVerificationStatus.FAILED
    assert verification.verified_weight is None
    assert "unsupported" in (verification.verification_error or "").lower()


def test_routing_adapter_registry_resolution(dev_routing_context, prod_routing_context):
    """Verify registry resolves safest compatible adapter or fails closed."""
    # When real Ingress is present (M8 Phase 2 Minikube reality)
    ingress_registry = RoutingAdapterRegistry()
    ingress_registry.register(NginxIngressCanaryAdapter(ingress_checker=lambda cluster: True))
    dev_real_adapter = ingress_registry.resolve_for_context(dev_routing_context, prefer_real=True)
    assert dev_real_adapter.provider_name == "NginxIngressCanaryAdapter"

    # When real Ingress is absent, dev falls back to replica approximation
    no_ingress_registry = RoutingAdapterRegistry()
    no_ingress_registry.register(NginxIngressCanaryAdapter(ingress_checker=lambda cluster: False))
    dev_adapter = no_ingress_registry.resolve_for_context(dev_routing_context, prefer_real=True)
    assert dev_adapter.provider_name == "ReplicaRatioApproximationAdapter"

    # In prod without real Ingress, fails closed to UnsupportedRoutingAdapter (replica ratio forbidden in prod)
    prod_adapter = no_ingress_registry.resolve_for_context(prod_routing_context, prefer_real=True)
    assert prod_adapter.provider_name == "UnsupportedRoutingAdapter"

    # Unknown adapter returns UnsupportedRoutingAdapter
    unknown = no_ingress_registry.get("NonExistentAdapter")
    assert isinstance(unknown, UnsupportedRoutingAdapter)


def test_nginx_ingress_synthesize_companion_ingress(dev_routing_context):
    """Verify companion canary Ingress manifest synthesis."""
    manifest = NginxIngressCanaryAdapter.synthesize_companion_ingress(
        dev_routing_context,
        target_weight=25.0,
        host="cart-service.dev.local",
        service_port=8080,
    )

    assert manifest["apiVersion"] == "networking.k8s.io/v1"
    assert manifest["kind"] == "Ingress"
    assert manifest["metadata"]["name"] == "cart-service-canary"
    assert manifest["metadata"]["namespace"] == "development"
    assert manifest["metadata"]["annotations"]["nginx.ingress.kubernetes.io/canary"] == "true"
    assert manifest["metadata"]["annotations"]["nginx.ingress.kubernetes.io/canary-weight"] == "25"
    assert manifest["spec"]["ingressClassName"] == "nginx"
    rule = manifest["spec"]["rules"][0]
    assert rule["host"] == "cart-service.dev.local"
    backend = rule["http"]["paths"][0]["backend"]["service"]
    assert backend["name"] == "cart-service-canary"
    assert backend["port"]["number"] == 8080


def test_nginx_ingress_adapter_data_plane_verification_within_tolerance(dev_routing_context):
    """Verify data-plane traffic probing passes when observed fraction is within tolerance."""
    def mock_prober(ctx, target_weight):
        return {
            "sample_count": 100,
            "stable_count": 76,
            "canary_count": 24,
            "duration": 1.2,
            "error": None,
        }

    mock_ingress = {
        "metadata": {
            "annotations": {
                "nginx.ingress.kubernetes.io/canary": "true",
                "nginx.ingress.kubernetes.io/canary-weight": "25",
            }
        }
    }

    adapter = NginxIngressCanaryAdapter(
        ingress_checker=lambda c: True,
        ingress_reader=lambda name, ns: mock_ingress,
        data_plane_prober=mock_prober,
    )

    res = adapter.verify_routing(dev_routing_context, target_weight=25.0, tolerance=10.0)

    assert res.status == RoutingVerificationStatus.VERIFIED
    assert res.data_plane_verified is True
    assert res.is_data_plane_verified is True
    assert res.is_control_plane_verified is True
    assert res.configured_weight == 25.0
    assert res.observed_traffic_fraction == 24.0
    assert res.sample_count == 100
    assert res.stable_count == 76
    assert res.canary_count == 24
    assert res.test_duration_seconds == 1.2
    assert res.verification_error is None


def test_nginx_ingress_adapter_data_plane_verification_exceeds_tolerance(dev_routing_context):
    """Verify data-plane traffic probing fails when observed fraction deviates beyond tolerance."""
    def mock_skewed_prober(ctx, target_weight):
        return {
            "sample_count": 100,
            "stable_count": 95,
            "canary_count": 5,  # 5% observed vs 25% target with +/-10% tolerance -> failure
            "duration": 1.1,
            "error": None,
        }

    mock_ingress = {
        "metadata": {
            "annotations": {
                "nginx.ingress.kubernetes.io/canary": "true",
                "nginx.ingress.kubernetes.io/canary-weight": "25",
            }
        }
    }

    adapter = NginxIngressCanaryAdapter(
        ingress_checker=lambda c: True,
        ingress_reader=lambda name, ns: mock_ingress,
        data_plane_prober=mock_skewed_prober,
    )

    res = adapter.verify_routing(dev_routing_context, target_weight=25.0, tolerance=10.0)

    assert res.status == RoutingVerificationStatus.FAILED
    assert res.data_plane_verified is False
    assert res.observed_traffic_fraction == 5.0
    assert "deviated from target" in (res.verification_error or "")


def test_nginx_ingress_adapter_reconciliation_detects_drift(dev_routing_context):
    """Verify reconcile_routing flags DRIFT_DETECTED if configured Ingress weight differs."""
    drifted_ingress = {
        "metadata": {
            "annotations": {
                "nginx.ingress.kubernetes.io/canary": "true",
                "nginx.ingress.kubernetes.io/canary-weight": "10",  # Configured 10, desired 50
            }
        }
    }

    adapter = NginxIngressCanaryAdapter(
        ingress_checker=lambda c: True,
        ingress_reader=lambda name, ns: drifted_ingress,
    )

    res = adapter.reconcile_routing(dev_routing_context, desired_weight=50.0)

    assert res.status == RoutingVerificationStatus.DRIFT_DETECTED
    assert res.configured_weight == 10.0
    assert res.details.get("drift_detected") is True
    assert res.details.get("desired_weight") == 50.0
    assert res.details.get("actual_configured_weight") == 10.0
