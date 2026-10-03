"""
Unit tests for RemediationBridge failover validation and IntentSchema synthesis.
"""

import pytest

from jarvis.domain.cluster import (
    Cluster,
    ClusterHealthStatus,
    RoutingCandidate,
    RoutingDecision,
    RoutingDecisionStatus,
)
from jarvis.domain.failover import (
    FailoverProposalStatus,
    WorkloadFailoverProposal,
    WorkloadIdentity,
)
from jarvis.domain.intent import IntentSchema
from jarvis.remediation.bridge import RemediationBridge
from jarvis.remediation.exceptions import (
    FailoverClusterIneligibleError,
    FailoverTargetLockError,
    RemediationValidationError,
    StatelessBoundaryViolationError,
    TenantMismatchError,
)


@pytest.fixture
def source_cluster():
    return Cluster(
        cluster_id="cluster-dev-01",
        tenant_id="tenant-acme",
        name="dev-cluster",
        provider="minikube",
        environment="development",
        endpoint_ref="context://dev",
        credential_ref="vault://dev",
        namespace_policy=["default", "apps"],
        enabled=True,
    )


@pytest.fixture
def target_cluster():
    return Cluster(
        cluster_id="cluster-stage-01",
        tenant_id="tenant-acme",
        name="stage-cluster",
        provider="minikube",
        environment="staging",
        endpoint_ref="context://stage",
        credential_ref="vault://stage",
        namespace_policy=["default", "apps"],
        enabled=True,
    )


@pytest.fixture
def routing_decision(target_cluster):
    candidate = RoutingCandidate(
        cluster_id=target_cluster.cluster_id,
        tenant_id=target_cluster.tenant_id,
        environment=target_cluster.environment,
        region="local",
        provider=target_cluster.provider,
        health_status=ClusterHealthStatus.HEALTHY,
        capacity_score=1.0,
        latency_score=1.0,
        reliability_score=1.0,
        policy_eligible=True,
        availability=1.0,
        composite_score=0.95,
        eligible=True,
    )
    return RoutingDecision(
        decision_id="decision-100",
        tenant_id=target_cluster.tenant_id,
        requested_environment="staging",
        selected_cluster_id=target_cluster.cluster_id,
        status=RoutingDecisionStatus.SELECTED,
        candidate_cluster_ids=[target_cluster.cluster_id],
        candidates=[candidate],
        decision_reasons=["SELECTED", "HEALTHY"],
    )


@pytest.fixture
def valid_proposal(source_cluster, target_cluster, routing_decision):
    identity = WorkloadIdentity(
        name="cart-service",
        namespace="apps",
        kind="Deployment",
        container_image="cart-service",
        image_tag="v1.0.0",
        replicas=3,
    )
    return WorkloadFailoverProposal(
        proposal_id="proposal-200",
        tenant_id="tenant-acme",
        source_cluster_id=source_cluster.cluster_id,
        source_environment=source_cluster.environment,
        target_cluster_id=target_cluster.cluster_id,
        target_environment=target_cluster.environment,
        target_provider=target_cluster.provider,
        workload_identity=identity,
        namespace="apps",
        workload_name="cart-service",
        workload_kind="Deployment",
        routing_decision_id=routing_decision.decision_id,
    )


def test_validate_and_translate_failover_success(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    # Validation must pass without error
    RemediationBridge.validate_failover(
        valid_proposal,
        routing_decision,
        source_cluster,
        target_cluster,
    )

    # Translation to IntentSchema
    intent = RemediationBridge.translate_failover(valid_proposal, target_cluster)

    assert isinstance(intent, IntentSchema)
    assert intent.tenant_id == "tenant-acme"
    assert intent.action == "deploy"
    assert intent.service == "cart-service"
    assert intent.environment == "staging"
    assert intent.cluster_id == target_cluster.cluster_id
    assert intent.cluster_name == target_cluster.name
    assert intent.version == "v1.0.0"
    assert intent.replicas == 3
    assert intent.request_id.startswith("failover-proposal")


def test_cross_tenant_routing_decision_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    routing_decision.tenant_id = "tenant-other"
    with pytest.raises(TenantMismatchError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "Cross-tenant failover rejected" in str(exc.value)


def test_cross_tenant_source_cluster_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    source_cluster.tenant_id = "tenant-other"
    with pytest.raises(TenantMismatchError):
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )


def test_identical_source_and_target_rejected(
    valid_proposal, routing_decision, source_cluster
):
    with pytest.raises(RemediationValidationError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, source_cluster
        )
    assert "identical" in str(exc.value)


def test_source_cluster_lock_mutation_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    valid_proposal.source_cluster_id = "different-source-id"
    with pytest.raises(FailoverTargetLockError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "Source cluster mismatch" in str(exc.value)


def test_target_cluster_lock_mutation_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    valid_proposal.target_cluster_id = "different-target-id"
    with pytest.raises(FailoverTargetLockError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "Target cluster mismatch" in str(exc.value)


def test_target_environment_lock_mutation_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    valid_proposal.target_environment = "production"
    with pytest.raises(FailoverTargetLockError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "Target environment mismatch" in str(exc.value)


def test_target_provider_lock_mutation_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    valid_proposal.target_provider = "gke"
    with pytest.raises(FailoverTargetLockError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "Target provider mismatch" in str(exc.value)


def test_target_disabled_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    target_cluster.enabled = False
    with pytest.raises(FailoverClusterIneligibleError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "disabled" in str(exc.value)


def test_target_unhealthy_or_unavailable_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    routing_decision.candidates[0].health_status = ClusterHealthStatus.UNAVAILABLE
    with pytest.raises(FailoverClusterIneligibleError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "UNAVAILABLE" in str(exc.value)


def test_target_active_critical_incident_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    routing_decision.candidates[0].incident_penalty = 0.8
    with pytest.raises(FailoverClusterIneligibleError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "active critical incidents" in str(exc.value)


def test_target_namespace_policy_violation_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    target_cluster.namespace_policy = ["restricted-only"]
    with pytest.raises(FailoverClusterIneligibleError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "Namespace 'apps' is not permitted" in str(exc.value)


def test_stateful_workload_kind_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    # Manually bypass pydantic validation to test bridge defence-in-depth
    valid_proposal.workload_identity.__dict__["kind"] = "StatefulSet"
    with pytest.raises(StatelessBoundaryViolationError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "unsupported for failover" in str(exc.value)


def test_persistent_storage_workload_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster
):
    valid_proposal.workload_identity.__dict__["has_persistent_storage"] = True
    with pytest.raises(StatelessBoundaryViolationError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "persistent storage" in str(exc.value)


@pytest.mark.parametrize(
    "prohibited_name",
    [
        "cart; rm -rf /",
        "cart | kubectl delete",
        "cart & bash",
        "cart`curl bad.com`",
        "cart$(whoami)",
    ],
)
def test_prohibited_injection_patterns_rejected(
    valid_proposal, routing_decision, source_cluster, target_cluster, prohibited_name
):
    valid_proposal.__dict__["workload_name"] = prohibited_name
    with pytest.raises(RemediationValidationError) as exc:
        RemediationBridge.validate_failover(
            valid_proposal, routing_decision, source_cluster, target_cluster
        )
    assert "potential command injection rejected" in str(exc.value)
