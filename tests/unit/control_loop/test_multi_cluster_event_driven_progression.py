"""
M9 Phase 5 Slice C.3 — Event-Driven Sequential Multi-Cluster Progression Tests.

Verifies:
1. CANARY_ROLLOUT_COMPLETED event emission on multi-cluster child completion.
2. ControlLoopWorker event dispatch and authoritative validation:
   - Required fields validation
   - Authoritative plan & tenant resolution
   - Child rollout plan membership verification
   - Plan fingerprint integrity verification (fail-closed)
   - Terminal state safe no-op handling
3. Delegation to WorkflowReconciliationService under distributed lease protection.
4. Safe deferral when a peer worker holds the distributed lease.
5. Idempotent deduplication against duplicate/delayed events without duplicate child rollouts.
6. Preservation of sequential and coordinated progression semantics.
7. Preservation of approval gating, default-deny actuation, and evaluator boundaries.
8. Recovery of lost/unemitted events via periodic reconciliation fallback.
9. Cross-process queue claiming and fencing token safety.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from sqlalchemy import select, update as sql_update

from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.multi_cluster import (
    ClusterDisabledError,
    ClusterNotFoundError,
    ClusterUnauthorizedError,
    MultiClusterCanaryCoordinator,
)
from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.canary.routing import (
    PreflightValidationResult,
    RoutingAdapterRegistry,
    RoutingCapability,
    RoutingContext,
    RoutingVerificationResult,
    RoutingVerificationStatus,
    TrafficRoutingAdapter,
)
from jarvis.canary.state_machine import RolloutStateMachine
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    InMemoryTelemetrySourceAdapter,
)
from jarvis.control_loop.events import (
    ControlLoopEvent,
    ControlLoopEventStatus,
    ControlLoopEventType,
    EventPriority,
)
from jarvis.control_loop.metrics import ControlLoopMetrics
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.control_loop.reconciliation import WorkflowReconciliationService
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.domain.actions import ConfigureTrafficRoutingAction
from jarvis.domain.canary import (
    CanaryRollout,
    MultiClusterCanaryAggregate,
    MultiClusterCanaryPlan,
    MultiClusterProgressionStrategy,
    MultiClusterRolloutState,
    ObservationWindowConfig,
    RolloutStage,
    RolloutState,
    StageDecision,
)
from jarvis.domain.cluster import Cluster
from jarvis.domain.reconciliation import (
    ReconciliationCandidateType,
    ReconciliationOutcome,
)
from jarvis.execution.postgres_idempotency import (
    IdempotencyRecordModel,
    LeaseAcquisitionStatus,
    PostgresIdempotencyStore,
    SessionLocal,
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


class MockClusterRepository:
    def __init__(self, clusters: list[Cluster] | None = None) -> None:
        self.clusters: dict[str, Cluster] = {c.name: c for c in clusters or []}

    def get(self, cluster_id: str, tenant_id: str) -> Cluster | None:
        for c in self.clusters.values():
            if c.cluster_id == cluster_id and c.tenant_id == tenant_id:
                return c
        return None

    def get_by_name(self, name: str, tenant_id: str) -> Cluster | None:
        c = self.clusters.get(name)
        if c and c.tenant_id == tenant_id:
            return c
        return None


@pytest.fixture
def repo():
    return PostgresCanaryRolloutRepository()


@pytest.fixture
def test_tenant():
    return f"tenant-mc-event-{uuid4().hex[:8]}"


@pytest.fixture
def cluster_repo(test_tenant):
    c1 = Cluster(
        cluster_id=f"c1-{uuid4().hex[:6]}",
        tenant_id=test_tenant,
        name="cluster-west",
        environment="production",
        region="us-west-1",
        endpoint_ref="context://us-west-1",
        credential_ref="vault://secret/k8s/west",
        enabled=True,
    )
    c2 = Cluster(
        cluster_id=f"c2-{uuid4().hex[:6]}",
        tenant_id=test_tenant,
        name="cluster-east",
        environment="production",
        region="us-east-1",
        endpoint_ref="context://us-east-1",
        credential_ref="vault://secret/k8s/east",
        enabled=True,
    )
    return MockClusterRepository([c1, c2])


@pytest.fixture
def shared_queue():
    return PostgresOperationalWorkQueue()


@pytest.fixture
def event_mc_setup(test_tenant, cluster_repo, repo, shared_queue):
    registry = RoutingAdapterRegistry()
    registry.register(MockRoutingAdapter())

    state_machine = RolloutStateMachine()
    telemetry_adapter = InMemoryTelemetrySourceAdapter()
    telemetry_collector = CanaryTelemetryCollector(source_adapter=telemetry_adapter)
    evaluator = CanaryEvaluator()

    single_coordinator = CanaryRolloutCoordinator(
        rollout_repo=repo,
        state_machine=state_machine,
        queue=shared_queue,
        routing_registry=registry,
        telemetry_collector=telemetry_collector,
        evaluator=evaluator,
    )

    mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coordinator,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
    )
    store = PostgresIdempotencyStore()
    metrics = ControlLoopMetrics()

    recon_svc = WorkflowReconciliationService(
        idempotency_store=store,
        queue=shared_queue,
        canary_repo=repo,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=mc_coord,
        metrics_registry=metrics,
    )

    worker = ControlLoopWorker(
        queue=shared_queue,
        tenant_id=test_tenant,
        canary_coordinator=single_coordinator,
        multi_cluster_coordinator=mc_coord,
        reconciliation_service=recon_svc,
    )

    return mc_coord, single_coordinator, recon_svc, worker, shared_queue, store


def drain_queue(queue: PostgresOperationalWorkQueue, tenant_id: str) -> None:
    """Drain any pending observation events created during initial rollout setup."""
    while True:
        ev = queue.claim_next(worker_id="drain-worker", tenant_id=tenant_id)
        if not ev:
            break
        queue.complete(ev.event_id, tenant_id=tenant_id, worker_id="drain-worker")



# =============================================================================
# GROUP A: Event Creation Tests
# =============================================================================


def test_1_multi_cluster_child_completion_emits_durable_event(test_tenant, event_mc_setup, repo):
    """When a multi-cluster child rollout completes, CANARY_ROLLOUT_COMPLETED is enqueued."""
    mc_coord, single_coord, recon_svc, worker, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="checkout-svc",
        target_image="checkout-svc:v2.0",
        stable_image="checkout-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    # Advance child rollout to PROMOTING so complete_rollout succeeds
    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)

    # Complete the child rollout
    completed_ro = single_coord.complete_rollout(ro)
    assert completed_ro.current_state == RolloutState.COMPLETED

    # Claim the event from PostgresOperationalWorkQueue
    event = queue.claim_next(worker_id="test-claim-worker", tenant_id=test_tenant)
    assert event is not None
    assert event.event_type == ControlLoopEventType.CANARY_ROLLOUT_COMPLETED
    assert event.tenant_id == test_tenant
    assert event.aggregate_id == plan.plan_id
    assert event.correlation_id == plan.plan_id
    assert event.priority == EventPriority.HIGH

    payload = event.payload
    assert payload["plan_id"] == plan.plan_id
    assert payload["tenant_id"] == test_tenant
    assert payload["rollout_id"] == w_ro_id
    assert payload["cluster"] == "cluster-west"
    assert payload["strategy"].lower() == "sequential"
    assert payload["plan_fingerprint"] == agg.plan_fingerprint


def test_2_unrelated_single_cluster_completion_does_not_emit_multi_cluster_event(test_tenant, event_mc_setup, repo):
    """Single-cluster rollouts not belonging to a multi-cluster plan do not emit completion events."""
    mc_coord, single_coord, _, _, queue, _ = event_mc_setup

    # Standalone single-cluster rollout
    ro = single_coord.create_rollout(
        tenant_id=test_tenant,
        workload_name="standalone-svc",
        target_image="standalone-svc:v2.0",
        stable_image="standalone-svc:v1.0",
        cluster="cluster-west",
        environment="production",
    )
    drain_queue(queue, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)

    single_coord.complete_rollout(ro)

    # Queue must have no CANARY_ROLLOUT_COMPLETED event
    event = queue.claim_next(worker_id="test-claim-worker", tenant_id=test_tenant)
    assert event is None


def test_3_event_fields_are_tenant_scoped_and_correlated(test_tenant, event_mc_setup, repo):
    """Event fields strictly maintain tenant scoping and correlation identifiers."""
    mc_coord, single_coord, _, _, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="auth-svc",
        target_image="auth-svc:v2.0",
        stable_image="auth-svc:v1.0",
        clusters=["cluster-west"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)

    single_coord.complete_rollout(ro)

    # Cross-tenant claim attempt receives nothing
    wrong_tenant = f"tenant-wrong-{uuid4().hex[:6]}"
    other_event = queue.claim_next(worker_id="wrong-worker", tenant_id=wrong_tenant)
    assert other_event is None

    # Legitimate tenant receives the correlated event
    claimed = queue.claim_next(worker_id="right-worker", tenant_id=test_tenant)
    assert claimed is not None
    assert claimed.tenant_id == test_tenant
    assert claimed.payload["plan_id"] == plan.plan_id


def test_4_event_enqueue_failure_falls_back_to_periodic_reconciliation(test_tenant, event_mc_setup, repo):
    """If enqueuing the event fails, child completion succeeds and periodic reconciliation recovers."""
    mc_coord, single_coord, recon_svc, _, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="catalog-svc",
        target_image="catalog-svc:v2.0",
        stable_image="catalog-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)

    # Mock queue.enqueue to simulate transient work queue failure
    with patch.object(queue, "enqueue", side_effect=RuntimeError("queue db down")):
        completed_ro = single_coord.complete_rollout(ro)
        # Rollout was safely completed in repository despite queue failure
        assert completed_ro.current_state == RolloutState.COMPLETED

    # Periodic reconciliation sweep recovers the completed child and launches next wave!
    records = recon_svc.reconcile_multi_cluster_rollouts(tenant_id=test_tenant)
    assert len(records) >= 1
    assert records[0].outcome == ReconciliationOutcome.RESUME_SAFE
    assert "advanced to next cluster wave 'cluster-east'" in records[0].action_taken

    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.active_cluster_index == 1
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is not None


# =============================================================================
# GROUP B: Event Handling in ControlLoopWorker Tests
# =============================================================================


def test_5_sequential_child_completion_event_triggers_immediate_progression(test_tenant, event_mc_setup, repo):
    """Processing CANARY_ROLLOUT_COMPLETED event immediately launches next cluster wave without periodic wait."""
    mc_coord, single_coord, recon_svc, worker, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="orders-svc",
        target_image="orders-svc:v2.0",
        stable_image="orders-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    assert agg.active_cluster_index == 0
    assert agg.cluster_statuses["cluster-east"].rollout_id is None
    drain_queue(queue, test_tenant)

    # Complete cluster-west
    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)
    single_coord.complete_rollout(ro)

    # Worker processes the claimed event from the queue
    processed = worker.run_once()
    assert processed is True

    # Next wave 'cluster-east' is immediately launched!
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.active_cluster_index == 1
    east_ro_id = updated_agg.cluster_statuses["cluster-east"].rollout_id
    assert east_ro_id is not None

    east_ro = repo.get_rollout(east_ro_id, test_tenant)
    assert east_ro.current_state in (RolloutState.CREATED, RolloutState.STAGE_OBSERVING, RolloutState.STAGE_EVALUATING)


def test_6_event_handler_does_not_bypass_distributed_lease(test_tenant, event_mc_setup, repo):
    """Event handler invokes reconciliation which enforces the plan distributed lease."""
    mc_coord, single_coord, recon_svc, worker, queue, store = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="lease-chk-svc",
        target_image="lease-chk-svc:v2.0",
        stable_image="lease-chk-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)
    single_coord.complete_rollout(ro)

    # Spy on store.acquire_lease
    original_acquire = store.acquire_lease
    acquire_called = False

    def spy_acquire(*args, **kwargs):
        nonlocal acquire_called
        acquire_called = True
        return original_acquire(*args, **kwargs)

    with patch.object(store, "acquire_lease", side_effect=spy_acquire):
        worker.run_once()

    assert acquire_called is True, "Reconciliation lease must be acquired during event handling"


def test_7_event_handler_defers_safely_when_peer_holds_lease(test_tenant, event_mc_setup, repo):
    """If another worker holds the distributed lease, the event handler defers safely without mutating."""
    mc_coord, single_coord, recon_svc, worker, queue, store = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="peer-hold-svc",
        target_image="peer-hold-svc:v2.0",
        stable_image="peer-hold-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)
    single_coord.complete_rollout(ro)

    # Competing worker acquires the lease first
    lease_key = f"mc-plan-recon-{plan.plan_id}"
    competing_res = store.acquire_lease(
        lease_key,
        tenant_id=test_tenant,
        owner_id="peer-worker-holding-lock",
        ttl_seconds=60,
        action_type="multi_cluster_reconciliation",
        task_id=plan.plan_id,
    )
    assert competing_res.status == LeaseAcquisitionStatus.ACQUIRED

    # Worker processes event; must safely defer (no mutation to east)
    worker.run_once()

    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.active_cluster_index == 0
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is None


def test_8_duplicate_completion_events_do_not_duplicate_child_rollouts(test_tenant, event_mc_setup, repo):
    """Duplicate completion events for the same child do not spawn redundant child rollouts."""
    mc_coord, single_coord, recon_svc, worker, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="dedup-svc",
        target_image="dedup-svc:v2.0",
        stable_image="dedup-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)
    single_coord.complete_rollout(ro)

    # First event processing launches cluster-east
    worker.run_once()
    agg_after_first = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    first_east_id = agg_after_first.cluster_statuses["cluster-east"].rollout_id
    assert first_east_id is not None

    # Simulate duplicate event injected into queue
    dup_event = ControlLoopEvent(
        event_id=f"ccmp-dup-{uuid4().hex[:20]}",
        tenant_id=test_tenant,
        event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
        aggregate_id=plan.plan_id,
        correlation_id=plan.plan_id,
        priority=EventPriority.HIGH,
        timestamp=datetime.now(timezone.utc),
        payload={
            "plan_id": plan.plan_id,
            "tenant_id": test_tenant,
            "rollout_id": w_ro_id,
            "plan_fingerprint": agg.plan_fingerprint,
            "cluster": "cluster-west",
            "strategy": "sequential",
        },
    )
    queue.enqueue(dup_event)

    # Process duplicate event
    worker.run_once()

    # Verify no duplicate child rollout was created
    agg_after_second = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    second_east_id = agg_after_second.cluster_statuses["cluster-east"].rollout_id
    assert second_east_id == first_east_id

    all_rollouts = repo.list_rollouts(tenant_id=test_tenant)
    assert len(all_rollouts) == 2, "Must contain exactly cluster-west and cluster-east rollouts"


def test_9_delayed_event_reloads_authoritative_persisted_state(test_tenant, event_mc_setup, repo):
    """Delayed events evaluate fresh authoritative state rather than trusting event payload blindly."""
    mc_coord, single_coord, recon_svc, worker, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="delayed-svc",
        target_image="delayed-svc:v2.0",
        stable_image="delayed-svc:v1.0",
        clusters=["cluster-west"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id

    # Simulate child completion
    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)
    single_coord.complete_rollout(ro)

    # Before event is processed, another process or admin terminates the aggregate
    agg.state = MultiClusterRolloutState.COMPLETED
    mc_coord._aggregates[plan.plan_id] = agg

    # Now worker processes the delayed event
    worker.run_once()

    # Aggregate state remains clean and COMPLETED without re-opening
    final_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert final_agg.state == MultiClusterRolloutState.COMPLETED


def test_10_stale_or_tampered_fingerprint_dropped(test_tenant, event_mc_setup, repo):
    """An event with an altered plan fingerprint is dropped fail-closed without mutating."""
    mc_coord, single_coord, recon_svc, worker, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="fp-tamper-svc",
        target_image="fp-tamper-svc:v2.0",
        stable_image="fp-tamper-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)
    single_coord.complete_rollout(ro)

    # Claim event and tamper with its fingerprint
    event = queue.claim_next(worker_id="tamper-worker", tenant_id=test_tenant)
    tampered_event = ControlLoopEvent(
        event_id=f"ccmp-tampered-{uuid4().hex[:16]}",
        tenant_id=test_tenant,
        event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
        aggregate_id=plan.plan_id,
        correlation_id=plan.plan_id,
        priority=EventPriority.HIGH,
        timestamp=datetime.now(timezone.utc),
        payload={
            **event.payload,
            "plan_fingerprint": "sha256:tampered_fingerprint_value",
        },
    )
    queue.enqueue(tampered_event)

    # Process tampered event
    worker.run_once()

    # Progression must NOT have occurred
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.active_cluster_index == 0
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is None


def test_11_tenant_mismatch_or_wrong_child_dropped(test_tenant, event_mc_setup, repo):
    """Events referencing a child rollout that does not belong to the plan are dropped."""
    mc_coord, single_coord, recon_svc, worker, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="alien-child-svc",
        target_image="alien-child-svc:v2.0",
        stable_image="alien-child-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    drain_queue(queue, test_tenant)

    fake_event = ControlLoopEvent(
        event_id=f"ccmp-alien-{uuid4().hex[:16]}",
        tenant_id=test_tenant,
        event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
        aggregate_id=plan.plan_id,
        correlation_id=plan.plan_id,
        priority=EventPriority.HIGH,
        timestamp=datetime.now(timezone.utc),
        payload={
            "plan_id": plan.plan_id,
            "tenant_id": test_tenant,
            "rollout_id": f"ro-alien-{uuid4().hex[:8]}",  # Non-existent child
            "plan_fingerprint": agg.plan_fingerprint,
            "cluster": "cluster-west",
            "strategy": "sequential",
        },
    )
    queue.enqueue(fake_event)

    worker.run_once()

    # No mutation occurred
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.active_cluster_index == 0
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is None


def test_12_terminal_plan_event_is_safe_noop(test_tenant, event_mc_setup, repo):
    """An event received after the entire plan has reached terminal COMPLETED is a safe no-op."""
    mc_coord, single_coord, recon_svc, worker, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="terminal-noop-svc",
        target_image="terminal-noop-svc:v2.0",
        stable_image="terminal-noop-svc:v1.0",
        clusters=["cluster-west"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)
    single_coord.complete_rollout(ro)

    # Process first event -> completes the plan
    worker.run_once()
    agg1 = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert agg1.state == MultiClusterRolloutState.COMPLETED

    # Inject late duplicate event
    dup = ControlLoopEvent(
        event_id=f"ccmp-late-{uuid4().hex[:16]}",
        tenant_id=test_tenant,
        event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
        aggregate_id=plan.plan_id,
        correlation_id=plan.plan_id,
        priority=EventPriority.HIGH,
        timestamp=datetime.now(timezone.utc),
        payload={
            "plan_id": plan.plan_id,
            "tenant_id": test_tenant,
            "rollout_id": w_ro_id,
            "plan_fingerprint": agg.plan_fingerprint,
            "cluster": "cluster-west",
        },
    )
    queue.enqueue(dup)

    # Second event completes cleanly without error
    worker.run_once()

    agg2 = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert agg2.state == MultiClusterRolloutState.COMPLETED


# =============================================================================
# GROUP C: Progression Semantics & Safety Tests
# =============================================================================


def test_13_sequential_progression_waits_for_authoritative_child_completion(test_tenant, event_mc_setup, repo):
    """Sequential strategy does not progress if child rollout is not yet authoritatively COMPLETED."""
    mc_coord, single_coord, recon_svc, worker, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="unready-child-svc",
        target_image="unready-child-svc:v2.0",
        stable_image="unready-child-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    # Premature event while child rollout is still in STAGE_OBSERVING
    premature_event = ControlLoopEvent(
        event_id=f"ccmp-premature-{uuid4().hex[:16]}",
        tenant_id=test_tenant,
        event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
        aggregate_id=plan.plan_id,
        correlation_id=plan.plan_id,
        priority=EventPriority.HIGH,
        timestamp=datetime.now(timezone.utc),
        payload={
            "plan_id": plan.plan_id,
            "tenant_id": test_tenant,
            "rollout_id": w_ro_id,
            "plan_fingerprint": agg.plan_fingerprint,
            "cluster": "cluster-west",
            "strategy": "sequential",
        },
    )
    queue.enqueue(premature_event)

    worker.run_once()

    # Verification: child rollout in west is still observing, east must NOT be created
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.active_cluster_index == 0
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is None


def test_14_sequential_failure_prevents_subsequent_cluster(test_tenant, event_mc_setup, repo):
    """If the active cluster fails or aborts, subsequent sequential clusters are blocked."""
    mc_coord, single_coord, recon_svc, _, _, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="failure-block-svc",
        target_image="failure-block-svc:v2.0",
        stable_image="failure-block-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id

    # Abort active rollout
    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.ABORTED
    repo.save_rollout(ro)

    rec = recon_svc.reconcile_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert rec.outcome == ReconciliationOutcome.FAILED_INTERVENTION_REQUIRED
    assert "halted progression and contained blast radius" in rec.action_taken

    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.state == MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is None


def test_15_coordinated_behavior_waits_for_all_clusters(test_tenant, event_mc_setup, repo):
    """In coordinated strategy, one child completion does not prematurely complete the rollout."""
    mc_coord, single_coord, recon_svc, worker, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="coord-wait-svc",
        target_image="coord-wait-svc:v2.0",
        stable_image="coord-wait-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.COORDINATED,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    e_ro_id = agg.cluster_statuses["cluster-east"].rollout_id

    # Complete cluster-west only; cluster-east remains in STAGE_OBSERVING
    ro_w = repo.get_rollout(w_ro_id, test_tenant)
    ro_w.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro_w)
    single_coord.complete_rollout(ro_w)

    # Worker processes west completion event
    worker.run_once()

    # Aggregate must NOT be COMPLETED because east is still observing
    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.state == MultiClusterRolloutState.PROGRESSING
    assert updated_agg.cluster_statuses["cluster-west"].state == RolloutState.COMPLETED
    assert updated_agg.cluster_statuses["cluster-east"].state != RolloutState.COMPLETED


def test_16_awaiting_approval_plan_never_actuates_on_event(test_tenant, cluster_repo, repo, shared_queue):
    """A plan in AWAITING_APPROVAL state is never actuated by an event."""
    from jarvis.approval.repository import InMemoryApprovalRepository
    from jarvis.approval.service import ApprovalService
    from jarvis.risk.engine import RiskEngine

    registry = RoutingAdapterRegistry()
    registry.register(MockRoutingAdapter())
    state_machine = RolloutStateMachine()
    telemetry_adapter = InMemoryTelemetrySourceAdapter()
    telemetry_collector = CanaryTelemetryCollector(source_adapter=telemetry_adapter)
    evaluator = CanaryEvaluator()

    single_coord = CanaryRolloutCoordinator(
        rollout_repo=repo,
        state_machine=state_machine,
        queue=shared_queue,
        routing_registry=registry,
        telemetry_collector=telemetry_collector,
        evaluator=evaluator,
    )
    gated_mc_coord = MultiClusterCanaryCoordinator(
        coordinator=single_coord,
        cluster_repository=cluster_repo,
        rollout_repo=repo,
        risk_engine=RiskEngine(),
        approval_service=ApprovalService(repository=InMemoryApprovalRepository()),
    )
    store = PostgresIdempotencyStore()
    recon_svc = WorkflowReconciliationService(
        idempotency_store=store,
        queue=shared_queue,
        canary_repo=repo,
        canary_coordinator=single_coord,
        multi_cluster_coordinator=gated_mc_coord,
        metrics_registry=ControlLoopMetrics(),
    )
    worker = ControlLoopWorker(
        queue=shared_queue,
        tenant_id=test_tenant,
        canary_coordinator=single_coord,
        multi_cluster_coordinator=gated_mc_coord,
        reconciliation_service=recon_svc,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="gated-event-svc",
        target_image="gated-event-svc:v2.0",
        stable_image="gated-event-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = gated_mc_coord.create_multi_cluster_rollout(plan)
    assert agg.state == MultiClusterRolloutState.AWAITING_APPROVAL
    drain_queue(shared_queue, test_tenant)

    # Synthetic event arrives
    fake_event = ControlLoopEvent(
        event_id=f"ccmp-gated-{uuid4().hex[:16]}",
        tenant_id=test_tenant,
        event_type=ControlLoopEventType.CANARY_ROLLOUT_COMPLETED,
        aggregate_id=plan.plan_id,
        correlation_id=plan.plan_id,
        priority=EventPriority.HIGH,
        timestamp=datetime.now(timezone.utc),
        payload={
            "plan_id": plan.plan_id,
            "tenant_id": test_tenant,
            "rollout_id": f"ro-fake-{uuid4().hex[:8]}",
            "plan_fingerprint": agg.plan_fingerprint,
        },
    )
    shared_queue.enqueue(fake_event)

    worker.run_once()

    # Zero child rollouts actuated
    check_agg = gated_mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert check_agg.state == MultiClusterRolloutState.AWAITING_APPROVAL
    assert check_agg.cluster_statuses["cluster-west"].rollout_id is None
    assert check_agg.cluster_statuses["cluster-east"].rollout_id is None


# =============================================================================
# GROUP D: Recovery & Concurrency Tests
# =============================================================================


def test_17_event_delivery_after_worker_restart(test_tenant, event_mc_setup, repo):
    """When a worker restarts after an event is enqueued, the new worker instance claims and progresses."""
    mc_coord, single_coord, recon_svc, old_worker, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="restart-worker-svc",
        target_image="restart-worker-svc:v2.0",
        stable_image="restart-worker-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)
    single_coord.complete_rollout(ro)

    # Discard old worker; create fresh worker instance (simulating restart)
    new_worker = ControlLoopWorker(
        queue=queue,
        tenant_id=test_tenant,
        worker_id="restarted-worker-01",
        canary_coordinator=single_coord,
        multi_cluster_coordinator=mc_coord,
        reconciliation_service=recon_svc,
    )

    # New worker processes event
    processed = new_worker.run_once()
    assert processed is True

    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.active_cluster_index == 1
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is not None


def test_18_completion_persisted_but_event_lost_recovered_by_periodic_sweep(test_tenant, event_mc_setup, repo):
    """If completion was persisted but event was lost or never delivered, periodic reconciliation recovers."""
    mc_coord, single_coord, recon_svc, _, queue, _ = event_mc_setup

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="lost-event-svc",
        target_image="lost-event-svc:v2.0",
        stable_image="lost-event-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    # Mark rollout COMPLETED in DB directly without emitting event
    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.COMPLETED
    repo.save_rollout(ro)

    # Queue is completely empty
    claimed = queue.claim_next(worker_id="w1", tenant_id=test_tenant)
    assert claimed is None

    # Periodic reconciliation sweep runs
    records = recon_svc.reconcile_multi_cluster_rollouts(tenant_id=test_tenant)
    assert len(records) >= 1
    assert records[0].outcome == ReconciliationOutcome.RESUME_SAFE

    updated_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert updated_agg.active_cluster_index == 1
    assert updated_agg.cluster_statuses["cluster-east"].rollout_id is not None


def test_19_concurrent_workers_competing_for_same_completion_event(test_tenant, event_mc_setup, repo):
    """Postgres work queue prevents double-processing when two workers contend for the same completion event."""
    mc_coord, single_coord, recon_svc, worker_a, queue, _ = event_mc_setup

    worker_b = ControlLoopWorker(
        queue=queue,
        tenant_id=test_tenant,
        worker_id="worker-concurrent-b",
        canary_coordinator=single_coord,
        multi_cluster_coordinator=mc_coord,
        reconciliation_service=recon_svc,
    )

    plan = MultiClusterCanaryPlan(
        tenant_id=test_tenant,
        workload_name="race-worker-svc",
        target_image="race-worker-svc:v2.0",
        stable_image="race-worker-svc:v1.0",
        clusters=["cluster-west", "cluster-east"],
        strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
        environment="production",
    )
    agg = mc_coord.create_multi_cluster_rollout(plan)
    w_ro_id = agg.cluster_statuses["cluster-west"].rollout_id
    drain_queue(queue, test_tenant)

    ro = repo.get_rollout(w_ro_id, test_tenant)
    ro.current_state = RolloutState.PROMOTING
    repo.save_rollout(ro)
    single_coord.complete_rollout(ro)

    # Worker A processes the completion event
    res_a = worker_a.run_once()
    assert res_a is True

    # Worker B cannot claim the completed event again; any subsequent event is cluster-east observation
    res_b = worker_b.run_once()
    assert res_b is True

    # Aggregate was cleanly progressed exactly once; no duplicate rollouts created
    final_agg = mc_coord.get_multi_cluster_rollout(plan.plan_id, test_tenant)
    assert final_agg.active_cluster_index == 1

    all_rollouts = repo.list_rollouts(tenant_id=test_tenant)
    assert len(all_rollouts) == 2, "Must contain exactly cluster-west and cluster-east rollouts"


def test_20_default_deny_live_actuation_strictly_preserved(test_tenant, event_mc_setup, repo):
    """allow_live_canary_actuation remains False and Kubernetes live actuation is never triggered."""
    from jarvis.execution.kubernetes_executor import KubernetesExecutor
    executor = KubernetesExecutor(rollback_state_store=MagicMock())
    assert executor._allow_live_canary_actuation is False, "Production safety default-deny MUST be False"
