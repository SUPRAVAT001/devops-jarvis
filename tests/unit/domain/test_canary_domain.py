"""
Unit tests for M7 Phase 1 — Governed Progressive Delivery Domain Models.

Verifies:
- RolloutStage progression sequence and target weights
- RolloutState terminal and active property classifications
- RoutingCapability and distinction between requested vs verified weights
- Replica ratio approximation is not reported as guaranteed split
- CanaryMetricDifferential calculations (pp for error rate vs relative % for latency)
- Epistemic invariants: UNKNOWN != SAFE, STALE != FRESH
- Credential and secret scrubbing on rollout serialization
"""

from datetime import datetime, timezone
import pytest

from jarvis.domain.canary import (
    CanaryMetricDifferential,
    CanaryRollout,
    ObservationWindowConfig,
    RolloutStage,
    RolloutState,
    RoutingCapability,
    RoutingVerificationStatus,
    StageDecision,
    scrub_credentials,
)


def test_rollout_stage_progression_sequence():
    """Verify ordered progression across the four rollout stages."""
    s1 = RolloutStage.STAGE_1_CANARY_10
    s2 = RolloutStage.STAGE_2_CANARY_25
    s3 = RolloutStage.STAGE_3_CANARY_50
    s4 = RolloutStage.STAGE_4_FULL_PROMOTION

    assert s1.target_weight == 10.0
    assert s2.target_weight == 25.0
    assert s3.target_weight == 50.0
    assert s4.target_weight == 100.0

    assert s1.stage_number == 1
    assert s2.stage_number == 2
    assert s3.stage_number == 3
    assert s4.stage_number == 4

    assert s1.next_stage() == s2
    assert s2.next_stage() == s3
    assert s3.next_stage() == s4
    assert s4.next_stage() is None


def test_rollout_states_classification():
    """Verify the 18 reconciled states and terminal properties."""
    assert len(RolloutState) == 18

    # Terminal states
    assert RolloutState.COMPLETED.is_terminal is True
    assert RolloutState.ABORTED.is_terminal is True
    assert RolloutState.FAILED_PREFLIGHT.is_terminal is True
    assert RolloutState.FAILED_INTERVENTION_REQUIRED.is_terminal is True

    # Active states
    assert RolloutState.CREATED.is_active is False
    assert RolloutState.COMPLETED.is_active is False
    assert RolloutState.STAGE_OBSERVING.is_active is True
    assert RolloutState.CANARY_DEPLOYING.is_active is True
    assert RolloutState.ROUTING_CONFIGURING.is_active is True


def test_requested_vs_verified_weight_distinction():
    """Verify requested weight does not automatically become verified weight."""
    obs = ObservationWindowConfig.default_for_environment("production")
    rollout = CanaryRollout(
        tenant_id="tenant-1",
        workload_name="order-service",
        namespace="prod",
        environment="production",
        target_image="order-service:v2.0.0",
        task_id="tsk-100",
        observation_config=obs,
        requested_weight=25.0,
        routing_capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
    )

    # By default, unverified
    assert rollout.requested_weight == 25.0
    assert rollout.verified_weight is None
    assert rollout.routing_status == RoutingVerificationStatus.UNVERIFIED
    assert "Requested: 25.0% [Unverified]" in rollout.get_traffic_display()

    # Now simulate verified status
    rollout.verified_weight = 25.0
    rollout.routing_status = RoutingVerificationStatus.VERIFIED
    rollout.routing_provider = "NginxIngressCanaryAdapter"
    assert "Verified Active: 25.0% (NginxIngressCanaryAdapter)" in rollout.get_traffic_display()


def test_replica_ratio_approximation_semantics():
    """Verify replica ratio is explicitly flagged as capacity approximation, not exact split."""
    obs = ObservationWindowConfig.default_for_environment("development")
    rollout = CanaryRollout(
        tenant_id="tenant-1",
        workload_name="cart-service",
        namespace="dev",
        environment="development",
        target_image="cart-service:v1.2.0",
        task_id="tsk-101",
        observation_config=obs,
        requested_weight=20.0,
        routing_capability=RoutingCapability.REPLICA_RATIO_APPROXIMATION,
    )

    assert rollout.is_approximation is True
    display = rollout.get_traffic_display()
    assert "Capacity Approximation" in display
    assert "not guaranteed traffic split" in display


def test_metric_differential_calculation():
    """Verify arithmetic: percentage points for error rate, relative % for latency."""
    # Baseline: err=0.2%, p95=100ms. Canary: err=1.5%, p95=130ms.
    diff = CanaryMetricDifferential.calculate(
        baseline_err=0.2,
        canary_err=1.5,
        baseline_p95=100.0,
        canary_p95=130.0,
        canary_crashloops=0,
        sample_count=25,
        min_samples=10,
    )

    # Delta err in percentage points: 1.5 - 0.2 = +1.3 pp
    assert diff.error_rate_delta_pp == pytest.approx(1.3, 0.001)

    # Relative latency: (130 - 100) / 100 = +30.0% (0.30)
    assert diff.latency_p95_relative_increase == pytest.approx(0.30, 0.001)

    assert diff.is_sufficient is True
    assert diff.is_unknown is False
    assert diff.is_stale is False


def test_epistemic_guards_unknown_and_stale():
    """Verify UNKNOWN and STALE telemetry preserves epistemic truth."""
    diff_unknown = CanaryMetricDifferential.calculate(
        baseline_err=None,
        canary_err=None,
        baseline_p95=None,
        canary_p95=None,
        is_unknown=True,
    )
    assert diff_unknown.is_unknown is True
    assert diff_unknown.error_rate_delta_pp is None
    assert diff_unknown.latency_p95_relative_increase is None

    diff_stale = CanaryMetricDifferential.calculate(
        baseline_err=0.1,
        canary_err=0.1,
        baseline_p95=50.0,
        canary_p95=50.0,
        is_stale=True,
    )
    assert diff_stale.is_stale is True


def test_secret_scrubbing_on_serialization():
    """Verify sensitive tokens and private keys are scrubbed before serialization."""
    obs = ObservationWindowConfig.default_for_environment("development")
    rollout = CanaryRollout(
        tenant_id="tenant-1",
        workload_name="auth-service",
        namespace="dev",
        environment="development",
        target_image="auth-service:v1.0.0",
        task_id="tsk-102",
        observation_config=obs,
        metadata={
            "api_key": "secret-12345",
            "bearer_token": "jwt-token-xyz",
            "safe_tag": "release-v1",
        },
    )

    scrubbed = rollout.scrubbed_dict()
    assert scrubbed["metadata"]["api_key"] == "[REDACTED]"
    assert scrubbed["metadata"]["bearer_token"] == "[REDACTED]"
    assert scrubbed["metadata"]["safe_tag"] == "release-v1"
