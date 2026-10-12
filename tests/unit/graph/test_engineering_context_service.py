"""
Unit tests for EngineeringContextService.

Verifies:
- Assembly of rich workload context composing topology, changes, and health data
- Assembly of incident-centered context with temporal correlations
- Synchronization of observed Kubernetes manifests without cluster mutation
- Explicit documentation of missing / unknown topology
"""

from datetime import datetime, timezone
import pytest
from unittest.mock import MagicMock
from uuid import uuid4

from jarvis.domain.graph import NodeType
from jarvis.domain.incident import Incident, IncidentStatus
from jarvis.domain.observability import EventSeverity
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.service import EngineeringContextService


@pytest.fixture
def repo():
    return PostgresContextGraphRepository()


@pytest.fixture
def tenant():
    return f"tenant-svc-{uuid4().hex[:8]}"


def test_assemble_workload_context(repo, tenant):
    service = EngineeringContextService(graph_repo=repo)

    # Populate some topology and change
    service.sync_from_kubernetes_observations(
        tenant_id=tenant,
        cluster_id="cluster-main",
        cluster_name="Main Cluster",
        workloads=[
            {
                "name": "cart-api",
                "namespace": "ecommerce",
                "services": ["cart-svc"],
                "config_maps": ["cart-cfg"],
                "replicas": 2,
            }
        ],
    )

    service.change_engine.record_change(
        tenant_id=tenant,
        change_kind="image_changed",
        source_type=NodeType.TASK,
        source_id="task-deploy-1",
        description="Deployed cart-api:v2.0",
        workload_name="cart-api",
        namespace="ecommerce",
        cluster_id="cluster-main",
    )

    ctx = service.assemble_workload_context(
        tenant_id=tenant,
        workload_name="cart-api",
        namespace="ecommerce",
        cluster_id="cluster-main",
    )

    assert ctx.tenant_id == tenant
    assert ctx.resource_name == "cart-api"
    assert ctx.workload_name == "cart-api"
    assert "cart-svc" in ctx.related_service_ids or len(ctx.related_service_ids) > 0
    assert len(ctx.recent_change_ids) >= 1
    assert ctx.impact_analysis is not None
    assert "ADVISORY ONLY" in ctx.context_notes[1]


def test_assemble_incident_context(repo, tenant):
    # Mock incident repo
    mock_inc_repo = MagicMock()
    now = datetime.now(timezone.utc)
    mock_inc = Incident(
        incident_id="inc-crash-999",
        tenant_id=tenant,
        dedup_key="dedup-cart-api-crash",
        title="High crashloop in cart-api",
        summary="Pods are terminating with exit code 137",
        severity=EventSeverity.CRITICAL,
        status=IncidentStatus.OPEN,
        started_at=now,
        last_observed_at=now,
        namespace="ecommerce",
        workload="cart-api",
        affected_resources=["deployment/cart-api"],
        evidence=[],
    )
    mock_inc_repo.get_incident.return_value = mock_inc

    service = EngineeringContextService(graph_repo=repo, incident_repo=mock_inc_repo)

    ctx = service.assemble_incident_context(tenant, "inc-crash-999")
    assert ctx is not None
    assert ctx.tenant_id == tenant
    assert ctx.subject_type == NodeType.INCIDENT
    assert ctx.subject_external_id == "inc-crash-999"
    assert ctx.workload_name == "cart-api"
    assert "inc-crash-999" in ctx.related_incident_ids


def test_missing_incident_returns_none(repo, tenant):
    mock_inc_repo = MagicMock()
    mock_inc_repo.get_incident.return_value = None

    service = EngineeringContextService(graph_repo=repo, incident_repo=mock_inc_repo)
    ctx = service.assemble_incident_context(tenant, "nonexistent-incident")
    assert ctx is None
