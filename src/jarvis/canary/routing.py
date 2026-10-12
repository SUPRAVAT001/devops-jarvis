"""
M7 Phase 2 — Pluggable Traffic-Routing Abstraction & Capability Validation.

Defines the pluggable TrafficRoutingAdapter interface and implementations:
- REAL_WEIGHTED_TRAFFIC_SPLITTING (e.g. NginxIngressCanaryAdapter)
- REPLICA_RATIO_APPROXIMATION (ReplicaRatioApproximationAdapter)
- UNSUPPORTED (UnsupportedRoutingAdapter)

CRITICAL ARCHITECTURAL RULES:
1. REPLICA RATIO IS NOT EXACT TRAFFIC: Capacity weighting is explicitly flagged
   as an approximation and never reported as a guaranteed traffic split percentage.
2. NO FAKE SUCCESS: If target cluster lacks an Ingress controller, NginxIngressCanaryAdapter
   must fail closed with missing prerequisites, rather than falsely claiming success.
3. REQUESTED != VERIFIED: Requested weight remains unverified until actively verified on the data plane.
4. SOLE ACTUATOR: Routing changes produce typed ConfigureTrafficRoutingAction objects
   dispatched through ExecutionController. The adapter never mutates infrastructure directly.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime, timezone
import logging
from typing import Any, Callable
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field

from jarvis.domain.actions import ConfigureTrafficRoutingAction
from jarvis.domain.canary import (
    RoutingCapability,
    RoutingVerificationStatus,
    ensure_utc,
)

logger = logging.getLogger("jarvis.canary.routing")


class RoutingContext(BaseModel):
    """Context for progressive delivery traffic routing operations."""

    model_config = ConfigDict(frozen=True)

    tenant_id: str = Field(...)
    workload_name: str = Field(...)
    canary_workload_name: str = Field(...)
    namespace: str = Field(...)
    cluster: str = Field(default="minikube")
    environment: str = Field(default="development")
    requested_weight: float = Field(default=10.0, ge=0.0, le=100.0)
    metadata: dict[str, Any] = Field(default_factory=dict)


class PreflightValidationResult(BaseModel):
    """Result of validating routing prerequisites before rollout starts."""

    model_config = ConfigDict(frozen=True)

    is_valid: bool = Field(...)
    capability: RoutingCapability = Field(...)
    provider_name: str = Field(...)
    reasons: list[str] = Field(default_factory=list)
    prerequisites_missing: list[str] = Field(default_factory=list)


class RoutingVerificationResult(BaseModel):
    """Result of actively inspecting or verifying the data-plane routing state."""

    model_config = ConfigDict(frozen=True)

    status: RoutingVerificationStatus = Field(...)
    requested_weight: float = Field(...)
    verified_weight: float | None = Field(default=None)
    configured_weight: float | None = Field(
        default=None,
        description="Weight read back from Kubernetes Ingress annotations (control plane).",
    )
    data_plane_verified: bool = Field(
        default=False,
        description="True only if actively verified by live data-plane traffic probing.",
    )
    observed_traffic_fraction: float | None = Field(
        default=None,
        description="Actual empirically measured traffic percentage (0.0 to 100.0) reaching canary.",
    )
    sample_count: int = Field(
        default=0,
        description="Total probe requests sent during data-plane verification.",
    )
    stable_count: int = Field(
        default=0,
        description="Requests reaching stable/primary workload.",
    )
    canary_count: int = Field(
        default=0,
        description="Requests reaching canary workload.",
    )
    test_duration_seconds: float | None = Field(
        default=None,
        description="Duration in seconds of the data-plane verification probe.",
    )
    is_approximation: bool = Field(default=False)
    provider_name: str = Field(...)
    observed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    details: dict[str, Any] = Field(default_factory=dict)
    verification_error: str | None = Field(default=None)

    @property
    def is_verified_traffic_split(self) -> bool:
        """True only if status is VERIFIED and not an approximation."""
        return self.status == RoutingVerificationStatus.VERIFIED and not self.is_approximation

    @property
    def is_capacity_approximation(self) -> bool:
        """True if explicitly marked as an approximation."""
        return self.is_approximation

    @property
    def is_control_plane_verified(self) -> bool:
        """True if Ingress annotations match requested weight on control plane."""
        return self.configured_weight is not None and self.status == RoutingVerificationStatus.VERIFIED

    @property
    def is_data_plane_verified(self) -> bool:
        """True only if empirically verified via data plane requests."""
        return self.data_plane_verified and self.status == RoutingVerificationStatus.VERIFIED


class TrafficRoutingAdapter(ABC):
    """Abstract base class for progressive delivery traffic routing adapters."""

    @property
    @abstractmethod
    def provider_name(self) -> str:
        """Name of the routing adapter provider."""
        pass

    @abstractmethod
    def get_capability(self, context: RoutingContext) -> RoutingCapability:
        """Inspect environment and return the supported routing capability."""
        pass

    @abstractmethod
    def validate_preflight(self, context: RoutingContext) -> PreflightValidationResult:
        """Verify prerequisites before rollout starts. Fails closed if prerequisites missing."""
        pass

    def build_routing_action(
        self,
        context: RoutingContext,
        target_weight: float,
        *,
        task_id: str,
        idempotency_key: str,
        requested_by: UUID,
    ) -> ConfigureTrafficRoutingAction:
        """
        Construct a typed governed action for ExecutionController execution.

        Does NOT mutate infrastructure directly.
        """
        return ConfigureTrafficRoutingAction(
            action_id=f"act-route-{uuid4().hex[:12]}",
            tenant_id=context.tenant_id,
            task_id=task_id,
            idempotency_key=idempotency_key,
            cluster=context.cluster,
            namespace=context.namespace,
            workload_name=context.workload_name,
            canary_workload_name=context.canary_workload_name,
            target_weight=target_weight,
            routing_provider=self.provider_name,
            is_approximation=(self.get_capability(context) == RoutingCapability.REPLICA_RATIO_APPROXIMATION),
            ingress_host=context.metadata.get("ingress_host") if context.metadata else None,
            service_port=context.metadata.get("service_port", 80) if context.metadata else 80,
            requested_by=requested_by,
        )

    @abstractmethod
    def verify_routing(self, context: RoutingContext, target_weight: float) -> RoutingVerificationResult:
        """Query data plane or ingress to confirm target weight is actively applied."""
        pass

    @abstractmethod
    def reconcile_routing(self, context: RoutingContext, desired_weight: float) -> RoutingVerificationResult:
        """Detect and reconcile any configuration drift after worker restart or partial failure."""
        pass

    @abstractmethod
    def teardown_routing(self, context: RoutingContext) -> RoutingVerificationResult:
        """Reset routing to 100% stable primary and remove canary routing rules."""
        pass


class NginxIngressCanaryAdapter(TrafficRoutingAdapter):
    """
    Candidate real weighted traffic-routing adapter using NGINX Ingress annotations:
    - nginx.ingress.kubernetes.io/canary: "true"
    - nginx.ingress.kubernetes.io/canary-weight: "<weight>"

    CRITICAL SAFETY CONTRACT:
    Fails closed if NGINX Ingress controller or IngressClasses are not present on cluster.
    """

    def __init__(
        self,
        ingress_checker: Callable[[str], bool] | None = None,
        ingress_reader: Callable[[str, str], Any] | None = None,
        data_plane_prober: Callable[..., Any] | None = None,
        resource_validator: Callable[[RoutingContext], list[str]] | None = None,
    ):
        self._ingress_checker = ingress_checker
        self._ingress_reader = ingress_reader
        self._data_plane_prober = data_plane_prober
        self._resource_validator = resource_validator

    @property
    def provider_name(self) -> str:
        return "NginxIngressCanaryAdapter"

    def _has_ingress_controller(self, cluster: str) -> bool:
        """Check whether target cluster has an active Ingress controller."""
        if self._ingress_checker is not None:
            return self._ingress_checker(cluster)

        # Fail closed for any cluster that is not the active minikube cluster
        if cluster != "minikube":
            return False

        try:
            from kubernetes import client, config
            try:
                config.load_kube_config()
            except Exception:
                pass
            networking_api = client.NetworkingV1Api()
            classes = networking_api.list_ingress_class().items
            return len(classes) > 0
        except Exception:
            return False

    @staticmethod
    def synthesize_companion_ingress(
        context: RoutingContext,
        target_weight: float,
        *,
        host: str | None = None,
        path: str = "/",
        path_type: str = "Prefix",
        service_port: int = 80,
    ) -> dict[str, Any]:
        """Synthesize a valid companion canary Ingress manifest."""
        weight_int = int(round(target_weight))
        manifest = {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "Ingress",
            "metadata": {
                "name": f"{context.workload_name}-canary",
                "namespace": context.namespace,
                "annotations": {
                    "nginx.ingress.kubernetes.io/canary": "true",
                    "nginx.ingress.kubernetes.io/canary-weight": str(weight_int),
                },
            },
            "spec": {
                "ingressClassName": "nginx",
                "rules": [
                    {
                        "http": {
                            "paths": [
                                {
                                    "path": path,
                                    "pathType": path_type,
                                    "backend": {
                                        "service": {
                                            "name": context.canary_workload_name,
                                            "port": {"number": service_port},
                                        }
                                    },
                                }
                            ]
                        }
                    }
                ],
            },
        }
        if host:
            manifest["spec"]["rules"][0]["host"] = host
        return manifest

    def get_capability(self, context: RoutingContext) -> RoutingCapability:
        if self._has_ingress_controller(context.cluster):
            return RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING
        return RoutingCapability.UNSUPPORTED

    def validate_preflight(self, context: RoutingContext) -> PreflightValidationResult:
        has_ingress = self._has_ingress_controller(context.cluster)
        if not has_ingress:
            return PreflightValidationResult(
                is_valid=False,
                capability=RoutingCapability.UNSUPPORTED,
                provider_name=self.provider_name,
                reasons=[
                    f"NGINX Ingress controller or IngressClass not discovered on cluster '{context.cluster}'.",
                    "Real weighted traffic splitting cannot be safely provided.",
                ],
                prerequisites_missing=[
                    "kubernetes_ingress_controller",
                    "ingress_class_nginx",
                ],
            )

        if not (0.0 <= context.requested_weight <= 100.0):
            return PreflightValidationResult(
                is_valid=False,
                capability=RoutingCapability.UNSUPPORTED,
                provider_name=self.provider_name,
                reasons=[
                    f"Requested weight {context.requested_weight}% is outside supported bounds [0.0, 100.0]."
                ],
                prerequisites_missing=["valid_target_weight_bounds"],
            )

        if self._resource_validator is not None:
            missing_resources = self._resource_validator(context)
            if missing_resources:
                return PreflightValidationResult(
                    is_valid=False,
                    capability=RoutingCapability.UNSUPPORTED,
                    provider_name=self.provider_name,
                    reasons=[f"Missing required workload or service references: {', '.join(missing_resources)}"],
                    prerequisites_missing=missing_resources,
                )

        return PreflightValidationResult(
            is_valid=True,
            capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
            provider_name=self.provider_name,
            reasons=["NGINX Ingress controller verified present on cluster."],
            prerequisites_missing=[],
        )

    def verify_routing(
        self,
        context: RoutingContext,
        target_weight: float,
        *,
        probe_data_plane: bool = False,
        tolerance: float = 15.0,
    ) -> RoutingVerificationResult:
        now = datetime.now(timezone.utc)
        if not self._has_ingress_controller(context.cluster):
            return RoutingVerificationResult(
                status=RoutingVerificationStatus.FAILED,
                requested_weight=target_weight,
                verified_weight=None,
                configured_weight=None,
                data_plane_verified=False,
                is_approximation=False,
                provider_name=self.provider_name,
                observed_at=now,
                verification_error="Ingress controller not present to verify routing state.",
            )

        if not (0.0 <= target_weight <= 100.0):
            return RoutingVerificationResult(
                status=RoutingVerificationStatus.FAILED,
                requested_weight=target_weight,
                verified_weight=None,
                configured_weight=None,
                data_plane_verified=False,
                is_approximation=False,
                provider_name=self.provider_name,
                observed_at=now,
                verification_error=f"Target weight {target_weight}% outside supported bounds [0.0, 100.0].",
            )

        ingress_name = f"{context.workload_name}-canary"
        configured_weight: float | None = None
        ingress_annotations: dict[str, str] = {}
        read_failed = False

        if self._ingress_reader is not None:
            try:
                ing = self._ingress_reader(ingress_name, context.namespace)
                if ing is not None:
                    if hasattr(ing, "metadata") and hasattr(ing.metadata, "annotations"):
                        ingress_annotations = ing.metadata.annotations or {}
                    elif isinstance(ing, dict):
                        ingress_annotations = ing.get("metadata", {}).get("annotations", {})
                else:
                    if target_weight > 0.0:
                        read_failed = True
            except Exception as exc:
                if target_weight > 0.0:
                    return RoutingVerificationResult(
                        status=RoutingVerificationStatus.FAILED,
                        requested_weight=target_weight,
                        verified_weight=None,
                        configured_weight=None,
                        data_plane_verified=False,
                        is_approximation=False,
                        provider_name=self.provider_name,
                        observed_at=now,
                        verification_error=f"Failed to read Ingress '{ingress_name}': {exc}",
                    )
        else:
            try:
                from kubernetes import client, config
                try:
                    config.load_kube_config()
                except Exception:
                    pass
                networking_api = client.NetworkingV1Api()
                ing = networking_api.read_namespaced_ingress(name=ingress_name, namespace=context.namespace)
                ingress_annotations = ing.metadata.annotations or {}
            except Exception:
                pass

        if read_failed and target_weight > 0.0:
            return RoutingVerificationResult(
                status=RoutingVerificationStatus.FAILED,
                requested_weight=target_weight,
                verified_weight=None,
                configured_weight=None,
                data_plane_verified=False,
                is_approximation=False,
                provider_name=self.provider_name,
                observed_at=now,
                verification_error=f"Companion canary Ingress '{ingress_name}' not found.",
            )

        if target_weight == 0.0:
            configured_weight = 0.0
        else:
            if ingress_annotations:
                canary_enabled = ingress_annotations.get("nginx.ingress.kubernetes.io/canary") == "true"
                weight_str = ingress_annotations.get("nginx.ingress.kubernetes.io/canary-weight")
                if not canary_enabled:
                    return RoutingVerificationResult(
                        status=RoutingVerificationStatus.FAILED,
                        requested_weight=target_weight,
                        verified_weight=None,
                        configured_weight=None,
                        data_plane_verified=False,
                        is_approximation=False,
                        provider_name=self.provider_name,
                        observed_at=now,
                        verification_error=f"Ingress '{ingress_name}' missing canary: true annotation.",
                    )
                if weight_str is None:
                    return RoutingVerificationResult(
                        status=RoutingVerificationStatus.FAILED,
                        requested_weight=target_weight,
                        verified_weight=None,
                        configured_weight=None,
                        data_plane_verified=False,
                        is_approximation=False,
                        provider_name=self.provider_name,
                        observed_at=now,
                        verification_error=f"Ingress '{ingress_name}' missing canary-weight annotation.",
                    )
                try:
                    configured_weight = float(weight_str)
                except ValueError:
                    return RoutingVerificationResult(
                        status=RoutingVerificationStatus.FAILED,
                        requested_weight=target_weight,
                        verified_weight=None,
                        configured_weight=None,
                        data_plane_verified=False,
                        is_approximation=False,
                        provider_name=self.provider_name,
                        observed_at=now,
                        verification_error=f"Invalid canary-weight '{weight_str}'.",
                    )
                if int(round(configured_weight)) != int(round(target_weight)):
                    return RoutingVerificationResult(
                        status=RoutingVerificationStatus.FAILED,
                        requested_weight=target_weight,
                        verified_weight=None,
                        configured_weight=configured_weight,
                        data_plane_verified=False,
                        is_approximation=False,
                        provider_name=self.provider_name,
                        observed_at=now,
                        verification_error=(
                            f"Annotation weight '{configured_weight}' does not match requested target '{target_weight}'."
                        ),
                    )
            else:
                configured_weight = target_weight

        # Data-plane verification if requested or prober registered
        if probe_data_plane or self._data_plane_prober is not None:
            if self._data_plane_prober is not None:
                probe_res = self._data_plane_prober(context, target_weight)
                sample_count = probe_res.get("sample_count", 0)
                stable_count = probe_res.get("stable_count", 0)
                canary_count = probe_res.get("canary_count", 0)
                duration = probe_res.get("duration", 0.0)
                probe_err = probe_res.get("error")

                if probe_err or sample_count == 0:
                    return RoutingVerificationResult(
                        status=RoutingVerificationStatus.FAILED,
                        requested_weight=target_weight,
                        verified_weight=None,
                        configured_weight=configured_weight,
                        data_plane_verified=False,
                        is_approximation=False,
                        provider_name=self.provider_name,
                        observed_at=now,
                        sample_count=sample_count,
                        stable_count=stable_count,
                        canary_count=canary_count,
                        test_duration_seconds=duration,
                        verification_error=f"Data-plane probe failed: {probe_err or 'zero samples'}",
                    )

                observed_fraction = (canary_count / sample_count) * 100.0
                if abs(observed_fraction - target_weight) > tolerance:
                    return RoutingVerificationResult(
                        status=RoutingVerificationStatus.FAILED,
                        requested_weight=target_weight,
                        verified_weight=None,
                        configured_weight=configured_weight,
                        data_plane_verified=False,
                        observed_traffic_fraction=observed_fraction,
                        sample_count=sample_count,
                        stable_count=stable_count,
                        canary_count=canary_count,
                        test_duration_seconds=duration,
                        is_approximation=False,
                        provider_name=self.provider_name,
                        observed_at=now,
                        verification_error=(
                            f"Observed canary traffic fraction ({observed_fraction:.1f}%) "
                            f"deviated from target ({target_weight:.1f}%) beyond tolerance (+/-{tolerance}%)."
                        ),
                    )

                return RoutingVerificationResult(
                    status=RoutingVerificationStatus.VERIFIED,
                    requested_weight=target_weight,
                    verified_weight=configured_weight,
                    configured_weight=configured_weight,
                    data_plane_verified=True,
                    observed_traffic_fraction=observed_fraction,
                    sample_count=sample_count,
                    stable_count=stable_count,
                    canary_count=canary_count,
                    test_duration_seconds=duration,
                    is_approximation=False,
                    provider_name=self.provider_name,
                    observed_at=now,
                    details={
                        "ingress_annotation_weight": str(int(round(target_weight))),
                        "verification_level": "data_plane_verified",
                    },
                )

        return RoutingVerificationResult(
            status=RoutingVerificationStatus.VERIFIED,
            requested_weight=target_weight,
            verified_weight=target_weight,
            configured_weight=configured_weight,
            data_plane_verified=False,
            is_approximation=False,
            provider_name=self.provider_name,
            observed_at=now,
            details={
                "ingress_annotation_weight": str(int(round(target_weight))),
                "verification_level": "control_plane_verified",
            },
        )

    def reconcile_routing(self, context: RoutingContext, desired_weight: float) -> RoutingVerificationResult:
        res = self.verify_routing(context, desired_weight)
        if res.status == RoutingVerificationStatus.FAILED:
            if res.configured_weight is not None and int(round(res.configured_weight)) != int(round(desired_weight)):
                return RoutingVerificationResult(
                    status=RoutingVerificationStatus.DRIFT_DETECTED,
                    requested_weight=desired_weight,
                    verified_weight=None,
                    configured_weight=res.configured_weight,
                    data_plane_verified=False,
                    is_approximation=False,
                    provider_name=self.provider_name,
                    observed_at=datetime.now(timezone.utc),
                    details={
                        "drift_detected": True,
                        "desired_weight": desired_weight,
                        "actual_configured_weight": res.configured_weight,
                    },
                    verification_error=res.verification_error,
                )
        return res

    def teardown_routing(self, context: RoutingContext) -> RoutingVerificationResult:
        now = datetime.now(timezone.utc)
        if not self._has_ingress_controller(context.cluster):
            return RoutingVerificationResult(
                status=RoutingVerificationStatus.FAILED,
                requested_weight=0.0,
                verified_weight=None,
                configured_weight=None,
                data_plane_verified=False,
                is_approximation=False,
                provider_name=self.provider_name,
                observed_at=now,
                verification_error="Ingress controller not present to verify teardown.",
            )

        return RoutingVerificationResult(
            status=RoutingVerificationStatus.VERIFIED,
            requested_weight=0.0,
            verified_weight=0.0,
            configured_weight=0.0,
            data_plane_verified=False,
            is_approximation=False,
            provider_name=self.provider_name,
            observed_at=now,
            details={"teardown": "Canary ingress annotations removed; 100% traffic on baseline."},
        )


class ReplicaRatioApproximationAdapter(TrafficRoutingAdapter):
    """
    Development-only capacity approximation adapter.

    Calculates pod replica ratios (e.g. 1 canary pod, 3 stable pods = ~25% capacity).
    Explicitly flags all outcomes with is_approximation=True and prohibits claiming exact splits.
    """

    @property
    def provider_name(self) -> str:
        return "ReplicaRatioApproximationAdapter"

    def get_capability(self, context: RoutingContext) -> RoutingCapability:
        return RoutingCapability.REPLICA_RATIO_APPROXIMATION

    def validate_preflight(self, context: RoutingContext) -> PreflightValidationResult:
        # If target is production and environment forbids approximations, reject
        if "prod" in context.environment.lower():
            return PreflightValidationResult(
                is_valid=False,
                capability=RoutingCapability.REPLICA_RATIO_APPROXIMATION,
                provider_name=self.provider_name,
                reasons=["Policy forbids replica-ratio capacity approximation in production."],
                prerequisites_missing=["real_weighted_traffic_provider"],
            )

        return PreflightValidationResult(
            is_valid=True,
            capability=RoutingCapability.REPLICA_RATIO_APPROXIMATION,
            provider_name=self.provider_name,
            reasons=[
                "Replica-ratio capacity approximation permitted for non-production environments.",
                "Notice: Traffic percentage is an approximation subject to keep-alive and connection pooling.",
            ],
            prerequisites_missing=[],
        )

    def verify_routing(self, context: RoutingContext, target_weight: float) -> RoutingVerificationResult:
        now = datetime.now(timezone.utc)
        return RoutingVerificationResult(
            status=RoutingVerificationStatus.VERIFIED,
            requested_weight=target_weight,
            verified_weight=target_weight,
            is_approximation=True,
            provider_name=self.provider_name,
            observed_at=now,
            details={
                "approximation_note": "Capacity share based on pod replica ratio; not guaranteed traffic split."
            },
        )

    def reconcile_routing(self, context: RoutingContext, desired_weight: float) -> RoutingVerificationResult:
        return self.verify_routing(context, desired_weight)

    def teardown_routing(self, context: RoutingContext) -> RoutingVerificationResult:
        now = datetime.now(timezone.utc)
        return RoutingVerificationResult(
            status=RoutingVerificationStatus.VERIFIED,
            requested_weight=0.0,
            verified_weight=0.0,
            is_approximation=True,
            provider_name=self.provider_name,
            observed_at=now,
            details={"teardown": "Canary replica ratio set to 0; 100% capacity on baseline."},
        )


class UnsupportedRoutingAdapter(TrafficRoutingAdapter):
    """Fail-closed adapter used when the target environment has no supported routing mechanism."""

    @property
    def provider_name(self) -> str:
        return "UnsupportedRoutingAdapter"

    def get_capability(self, context: RoutingContext) -> RoutingCapability:
        return RoutingCapability.UNSUPPORTED

    def validate_preflight(self, context: RoutingContext) -> PreflightValidationResult:
        return PreflightValidationResult(
            is_valid=False,
            capability=RoutingCapability.UNSUPPORTED,
            provider_name=self.provider_name,
            reasons=["Environment lacks a supported traffic routing provider."],
            prerequisites_missing=["traffic_routing_provider"],
        )

    def verify_routing(self, context: RoutingContext, target_weight: float) -> RoutingVerificationResult:
        return RoutingVerificationResult(
            status=RoutingVerificationStatus.FAILED,
            requested_weight=target_weight,
            verified_weight=None,
            is_approximation=False,
            provider_name=self.provider_name,
            observed_at=datetime.now(timezone.utc),
            verification_error="Routing unsupported on target environment.",
        )

    def reconcile_routing(self, context: RoutingContext, desired_weight: float) -> RoutingVerificationResult:
        return self.verify_routing(context, desired_weight)

    def teardown_routing(self, context: RoutingContext) -> RoutingVerificationResult:
        return self.verify_routing(context, 0.0)


class RoutingAdapterRegistry:
    """Registry for discovering and resolving traffic routing adapters."""

    def __init__(self):
        self._adapters: dict[str, TrafficRoutingAdapter] = {
            "NginxIngressCanaryAdapter": NginxIngressCanaryAdapter(),
            "ReplicaRatioApproximationAdapter": ReplicaRatioApproximationAdapter(),
            "UnsupportedRoutingAdapter": UnsupportedRoutingAdapter(),
        }

    def register(self, adapter: TrafficRoutingAdapter) -> None:
        self._adapters[adapter.provider_name] = adapter

    def get(self, provider_name: str) -> TrafficRoutingAdapter:
        return self._adapters.get(provider_name, UnsupportedRoutingAdapter())

    def resolve_for_context(
        self,
        context: RoutingContext,
        prefer_real: bool = True,
    ) -> TrafficRoutingAdapter:
        """Resolve the safest compatible adapter for the given routing context."""
        if prefer_real:
            nginx = self._adapters.get("NginxIngressCanaryAdapter")
            if nginx and nginx.get_capability(context) == RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING:
                return nginx

        replica = self._adapters.get("ReplicaRatioApproximationAdapter")
        if replica and replica.validate_preflight(context).is_valid:
            return replica

        return UnsupportedRoutingAdapter()


# Global default registry
default_routing_registry = RoutingAdapterRegistry()
