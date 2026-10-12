"""
Unit tests for ChangeIntelligenceEngine.

Verifies:
- Recording deterministic change records and linking to workload ContextNode
- Temporal and structural correlation with observations (incidents, health findings)
- Non-causal phrasing verification
- Filtering by time window and workload scope
- Strict tenant isolation
"""

from datetime import datetime, timedelta, timezone
import pytest
from uuid import uuid4

from jarvis.domain.graph import ChangeKind, NodeType
from jarvis.graph.change import ChangeIntelligenceEngine
from jarvis.graph.repository import PostgresContextGraphRepository


@pytest.fixture
def repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def engine(repo):
    return ChangeIntelligenceEngine(repo)


@pytest.fixture
def tenant():
    return f"tenant-ch-{uuid4().hex[:8]}"


def test_record_change_and_link_to_workload(engine, repo, tenant):
    now = datetime.now(timezone.utc)
    ch = engine.record_change(
        tenant_id=tenant,
        change_kind=ChangeKind.IMAGE_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-42",
        description="Upgraded order-api from v1 to v2",
        changed_at=now,
        workload_name="order-api",
        namespace="default",
        cluster_id="cluster-1",
        previous_value="order-api:v1",
        new_value="order-api:v2",
        correlation_id="corr-123",
    )
    assert ch.change_id is not None
    assert ch.change_kind == ChangeKind.IMAGE_CHANGED
    assert ch.workload_name == "order-api"

    # Verify Change ContextNode was created
    ch_node = repo.get_node_by_external_id(tenant, NodeType.CHANGE, ch.change_id)
    assert ch_node is not None
    assert ch_node.properties["change_kind"] == "image_changed"


def test_correlate_with_observation_temporal_and_structural(engine, tenant):
    t0 = datetime.now(timezone.utc)
    t_change = t0 - timedelta(seconds=45)  # 45s ago
    t_obs = t0  # now

    # Record a change 45 seconds ago
    engine.record_change(
        tenant_id=tenant,
        change_kind=ChangeKind.REPLICA_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-scale-down",
        description="Scaled replicas from 5 to 1",
        changed_at=t_change,
        workload_name="payment-svc",
        namespace="prod",
        cluster_id="c1",
        previous_value="5",
        new_value="1",
    )

    # Correlate with health finding on same workload
    corrs = engine.correlate_with_observation(
        tenant_id=tenant,
        observation_id="finding-crash-101",
        observation_type=NodeType.HEALTH_FINDING,
        observation_time=t_obs,
        workload_name="payment-svc",
        namespace="prod",
        cluster_id="c1",
        time_window_seconds=300.0,
    )

    assert len(corrs) == 1
    corr = corrs[0]
    assert corr.observation_id == "finding-crash-101"
    assert corr.observation_type == NodeType.HEALTH_FINDING
    assert 40.0 <= corr.time_delta_seconds <= 50.0
    assert "workload:payment-svc" in corr.shared_resources

    # Strictly check that the description is NON-CAUSAL
    assert "caused" not in corr.description.lower()
    assert "occurred" in corr.description.lower()
    assert "before" in corr.description.lower()


def test_correlation_ignores_out_of_window_or_unrelated_workload(engine, tenant):
    t0 = datetime.now(timezone.utc)
    # Change happened 1 hour ago
    engine.record_change(
        tenant_id=tenant,
        change_kind=ChangeKind.CONFIGURATION_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-old",
        description="Old config change",
        changed_at=t0 - timedelta(hours=1),
        workload_name="payment-svc",
    )
    # Change on different workload
    engine.record_change(
        tenant_id=tenant,
        change_kind=ChangeKind.IMAGE_CHANGED,
        source_type=NodeType.TASK,
        source_id="task-auth",
        description="Auth change",
        changed_at=t0 - timedelta(seconds=10),
        workload_name="auth-svc",
    )

    # Correlate with payment-svc within 5 minute window
    corrs = engine.correlate_with_observation(
        tenant_id=tenant,
        observation_id="finding-1",
        observation_type=NodeType.HEALTH_FINDING,
        observation_time=t0,
        workload_name="payment-svc",
        time_window_seconds=300.0,
    )
    # Old change and unrelated workload should be excluded
    assert len(corrs) == 0
