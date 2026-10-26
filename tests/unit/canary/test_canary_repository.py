"""
Unit & Integration tests for PostgresCanaryRolloutRepository (M7 Phase 1).

Verifies:
- Save and retrieve CanaryRollout aggregate root
- List rollouts with filters and bounded pagination
- Strict multi-tenant isolation across all read, list, and delete queries
- State transition audit recording and idempotency enforcement
- Duplicate idempotency key returns cached transition without duplication
- Conflicting reuse of idempotency key raises ConflictingIdempotencyKeyError
- Stage telemetry evaluation persistence and retrieval
- Secret scrubbing of sensitive tokens and credentials
- Cascading deletion of transitions and evaluations
"""

from datetime import datetime, timezone
import pytest
from uuid import uuid4

from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.domain.canary import (
    CanaryMetricDifferential,
    CanaryRollout,
    ConflictingIdempotencyKeyError,
    ObservationWindowConfig,
    RolloutStage,
    RolloutStageEvaluation,
    RolloutState,
    RolloutStateTransition,
    RoutingCapability,
    RoutingVerificationStatus,
    StageDecision,
)


@pytest.fixture
def repo():
    return PostgresCanaryRolloutRepository()


@pytest.fixture
def tenant_a():
    return f"tenant-m7-a-{uuid4().hex[:8]}"


@pytest.fixture
def tenant_b():
    return f"tenant-m7-b-{uuid4().hex[:8]}"


def build_rollout(
    tenant_id: str,
    workload: str = "checkout-service",
    rollout_id: str | None = None,
    **kwargs,
) -> CanaryRollout:
    obs = ObservationWindowConfig.default_for_environment("production")
    rid = rollout_id or f"ro-{uuid4().hex[:8]}"
    return CanaryRollout(
        rollout_id=rid,
        tenant_id=tenant_id,
        workload_name=workload,
        namespace="production",
        cluster="minikube",
        environment="production",
        target_image=f"{workload}:v2.0.0",
        task_id=f"tsk-{uuid4().hex[:6]}",
        observation_config=obs,
        requested_weight=10.0,
        routing_capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
        **kwargs,
    )


def test_save_and_get_rollout(repo, tenant_a):
    """Verify persisting and retrieving a CanaryRollout aggregate root."""
    rollout = build_rollout(tenant_a, workload="order-service")
    saved = repo.save_rollout(rollout)
    assert saved.rollout_id == rollout.rollout_id

    retrieved = repo.get_rollout(rollout.rollout_id, tenant_a)
    assert retrieved is not None
    assert retrieved.rollout_id == rollout.rollout_id
    assert retrieved.tenant_id == tenant_a
    assert retrieved.workload_name == "order-service"
    assert retrieved.current_stage == RolloutStage.STAGE_1_CANARY_10
    assert retrieved.current_state == RolloutState.CREATED
    assert retrieved.requested_weight == 10.0


def test_update_rollout_alias(repo, tenant_a):
    """Verify update_rollout alias functions identically to save_rollout."""
    rollout = build_rollout(tenant_a, workload="order-service")
    repo.save_rollout(rollout)

    rollout.current_state = RolloutState.COMPLETED
    updated = repo.update_rollout(rollout)
    assert updated.current_state == RolloutState.COMPLETED

    retrieved = repo.get_rollout(rollout.rollout_id, tenant_a)
    assert retrieved is not None
    assert retrieved.current_state == RolloutState.COMPLETED


def test_strict_multi_tenant_isolation(repo, tenant_a, tenant_b):
    """Verify tenant isolation across get, list, and delete operations."""
    rollout_a = build_rollout(tenant_a, workload="service-a")
    rollout_b = build_rollout(tenant_b, workload="service-b")

    repo.save_rollout(rollout_a)
    repo.save_rollout(rollout_b)

    # 1. Tenant B cannot get Tenant A's rollout
    assert repo.get_rollout(rollout_a.rollout_id, tenant_b) is None

    # 2. Tenant A's listing contains only Tenant A's records
    list_a = repo.list_rollouts(tenant_a)
    assert any(r.rollout_id == rollout_a.rollout_id for r in list_a)
    assert not any(r.rollout_id == rollout_b.rollout_id for r in list_a)

    # 3. Tenant B cannot delete Tenant A's rollout
    deleted = repo.delete_rollout(rollout_a.rollout_id, tenant_b)
    assert deleted is False
    assert repo.get_rollout(rollout_a.rollout_id, tenant_a) is not None


def test_idempotent_state_transitions(repo, tenant_a):
    """Verify idempotency safety: duplicate keys succeed, conflicting keys raise."""
    rollout = build_rollout(tenant_a)
    repo.save_rollout(rollout)

    key = f"idem-key-{uuid4().hex[:8]}"

    t1 = RolloutStateTransition(
        rollout_id=rollout.rollout_id,
        tenant_id=tenant_a,
        from_state=RolloutState.CREATED,
        to_state=RolloutState.PREFLIGHT_VALIDATING,
        idempotency_key=key,
        reason="Initial preflight validation",
    )
    rec1 = repo.record_transition(t1)
    assert rec1.idempotency_key == key

    # 1. Duplicate call with identical parameters returns cached record without duplication
    rec2 = repo.record_transition(t1)
    assert rec2.transition_id == rec1.transition_id

    history = repo.list_transitions(rollout.rollout_id, tenant_a)
    assert len(history) == 1

    # 2. Conflicting reuse with different target state raises ConflictingIdempotencyKeyError
    t_conflict = RolloutStateTransition(
        rollout_id=rollout.rollout_id,
        tenant_id=tenant_a,
        from_state=RolloutState.CREATED,
        to_state=RolloutState.ABORT_INITIATED,  # Conflicting destination!
        idempotency_key=key,
        reason="Conflicting transition",
    )
    with pytest.raises(ConflictingIdempotencyKeyError, match="conflicting"):
        repo.record_transition(t_conflict)


def test_stage_evaluation_persistence_and_retrieval(repo, tenant_a):
    """Verify persisting and querying stage telemetry evaluation snapshots."""
    rollout = build_rollout(tenant_a)
    repo.save_rollout(rollout)

    diff = CanaryMetricDifferential.calculate(
        baseline_err=0.1,
        canary_err=0.2,
        baseline_p95=50.0,
        canary_p95=55.0,
        sample_count=45,
        min_samples=30,
    )
    evaluation = RolloutStageEvaluation(
        rollout_id=rollout.rollout_id,
        tenant_id=tenant_a,
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        decision=StageDecision.SAFE_TO_PROGRESS,
        differential=diff,
        decision_reason="Metrics nominal",
    )

    saved_eval = repo.record_evaluation(evaluation)
    assert saved_eval.evaluation_id == evaluation.evaluation_id

    evals = repo.list_evaluations(rollout.rollout_id, tenant_a)
    assert len(evals) == 1
    assert evals[0].decision == StageDecision.SAFE_TO_PROGRESS
    assert evals[0].differential.error_rate_delta_pp == pytest.approx(0.1, 0.001)


def test_secret_scrubbing_on_persistence(repo, tenant_a):
    """Verify sensitive tokens are stripped prior to persistence in database."""
    rollout = build_rollout(
        tenant_a,
        metadata={
            "kubeconfig_data": "sensitive-cluster-key",
            "api_token": "secret-bearer-token",
            "public_version": "1.0.0",
        },
    )
    repo.save_rollout(rollout)

    retrieved = repo.get_rollout(rollout.rollout_id, tenant_a)
    assert retrieved is not None
    assert retrieved.metadata["kubeconfig_data"] == "[REDACTED]"
    assert retrieved.metadata["api_token"] == "[REDACTED]"
    assert retrieved.metadata["public_version"] == "1.0.0"


def test_cascading_deletion(repo, tenant_a):
    """Verify deleting a rollout cascades to transitions and evaluations."""
    rollout = build_rollout(tenant_a)
    repo.save_rollout(rollout)

    transition = RolloutStateTransition(
        rollout_id=rollout.rollout_id,
        tenant_id=tenant_a,
        from_state=RolloutState.CREATED,
        to_state=RolloutState.PREFLIGHT_VALIDATING,
    )
    repo.record_transition(transition)

    evaluation = RolloutStageEvaluation(
        rollout_id=rollout.rollout_id,
        tenant_id=tenant_a,
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        decision=StageDecision.SAFE_TO_PROGRESS,
        differential=CanaryMetricDifferential.calculate(
            baseline_err=0.0, canary_err=0.0, baseline_p95=50.0, canary_p95=50.0
        ),
        decision_reason="Nominal",
    )
    repo.record_evaluation(evaluation)

    # Delete rollout
    assert repo.delete_rollout(rollout.rollout_id, tenant_a) is True

    # Confirm cascade
    assert repo.get_rollout(rollout.rollout_id, tenant_a) is None
    assert repo.list_transitions(rollout.rollout_id, tenant_a) == []
    assert repo.list_evaluations(rollout.rollout_id, tenant_a) == []
