"""
Unit tests for WorkloadFailoverProposal domain model and repository.
"""

from datetime import datetime, timezone
import pytest
from pydantic import ValidationError

from jarvis.domain.failover import (
    FailoverProposalStatus,
    WorkloadFailoverProposal,
    WorkloadIdentity,
    WorkloadKind,
)
from jarvis.remediation.failover_repository import (
    InMemoryFailoverProposalRepository,
)


def test_valid_stateless_workload_identity():
    identity = WorkloadIdentity(
        name="payment-service",
        namespace="default",
        kind="Deployment",
        container_image="payment-api",
        image_tag="v1.2.0",
        replicas=3,
        has_persistent_storage=False,
    )
    assert identity.name == "payment-service"
    assert identity.namespace == "default"
    assert identity.kind == "Deployment"
    assert identity.replicas == 3
    assert not identity.has_persistent_storage


def test_replicaset_workload_identity_accepted():
    identity = WorkloadIdentity(
        name="web-frontend",
        namespace="prod",
        kind="ReplicaSet",
        container_image="nginx",
        image_tag="1.25",
        replicas=2,
    )
    assert identity.kind == "ReplicaSet"


@pytest.mark.parametrize(
    "unsupported_kind",
    [
        "StatefulSet",
        "DaemonSet",
        "Job",
        "CronJob",
        "PersistentVolume",
        "PersistentVolumeClaim",
        "Database",
        "CustomResource",
    ],
)
def test_stateful_and_unsupported_kinds_rejected(unsupported_kind: str):
    with pytest.raises(ValidationError) as exc:
        WorkloadIdentity(
            name="db-workload",
            namespace="default",
            kind=unsupported_kind,
        )
    assert "Unsupported workload kind" in str(exc.value)


def test_workload_with_persistent_storage_rejected():
    with pytest.raises(ValidationError) as exc:
        WorkloadIdentity(
            name="payment-cache",
            namespace="default",
            kind="Deployment",
            has_persistent_storage=True,
        )
    assert "persistent storage" in str(exc.value)


@pytest.mark.parametrize(
    "invalid_name",
    [
        "Payment_Service",  # Uppercase and underscore
        "-leading-hyphen",
        "trailing-hyphen-",
        "has spaces",
        "semi;colon",
        "eval$(rm -rf)",
        "a" * 64,  # Too long (>63)
    ],
)
def test_workload_name_and_namespace_dns_validation(invalid_name: str):
    with pytest.raises(ValidationError):
        WorkloadIdentity(
            name=invalid_name,
            namespace="default",
            kind="Deployment",
        )


def test_failover_proposal_creation_and_locking():
    identity = WorkloadIdentity(
        name="order-api",
        namespace="production",
        kind="Deployment",
        container_image="order-service",
        image_tag="v2.1.0",
        replicas=2,
    )
    proposal = WorkloadFailoverProposal(
        tenant_id="tenant-acme",
        source_cluster_id="cluster-dev-01",
        source_environment="development",
        target_cluster_id="cluster-stage-02",
        target_environment="staging",
        target_provider="eks",
        workload_identity=identity,
        namespace="production",
        workload_name="order-api",
        workload_kind="Deployment",
        routing_decision_id="decision-12345",
        reason_codes=["HEALTHY_TARGET", "LOW_LATENCY"],
        triggering_incident_id="inc-999",
    )

    assert proposal.proposal_id is not None
    assert proposal.tenant_id == "tenant-acme"
    assert proposal.source_cluster_id == "cluster-dev-01"
    assert proposal.target_cluster_id == "cluster-stage-02"
    assert proposal.status == FailoverProposalStatus.PROPOSED
    assert proposal.reversibility is True
    assert proposal.requires_approval is True


def test_failover_proposal_scrubs_credentials():
    identity = WorkloadIdentity(
        name="order-api",
        namespace="production",
        kind="Deployment",
    )
    with pytest.raises(ValidationError) as exc:
        WorkloadFailoverProposal(
            tenant_id="tenant-acme",
            source_cluster_id="cluster-dev-01",
            source_environment="development",
            target_cluster_id="cluster-stage-02",
            target_environment="staging",
            workload_identity=identity,
            namespace="production",
            workload_name="order-api",
            routing_decision_id="decision-12345",
            metadata={"admin_token": "secret-token-12345"},
        )
    assert "Prohibited sensitive credential key" in str(exc.value)


def test_in_memory_failover_repository():
    repo = InMemoryFailoverProposalRepository()
    identity = WorkloadIdentity(
        name="auth-service",
        namespace="auth-ns",
        kind="Deployment",
    )
    p1 = WorkloadFailoverProposal(
        tenant_id="tenant-1",
        source_cluster_id="src-1",
        source_environment="development",
        target_cluster_id="tgt-1",
        target_environment="staging",
        workload_identity=identity,
        namespace="auth-ns",
        workload_name="auth-service",
        routing_decision_id="dec-1",
        triggering_incident_id="inc-1",
    )

    repo.save(p1)

    # Retrieval
    retrieved = repo.get(p1.proposal_id, tenant_id="tenant-1")
    assert retrieved is not None
    assert retrieved.proposal_id == p1.proposal_id

    # Wrong tenant
    assert repo.get(p1.proposal_id, tenant_id="tenant-wrong") is None

    # Update
    p1.status = FailoverProposalStatus.APPROVED
    repo.update(p1)
    updated = repo.get(p1.proposal_id, tenant_id="tenant-1")
    assert updated.status == FailoverProposalStatus.APPROVED

    # List
    proposals = repo.list_for_tenant("tenant-1")
    assert len(proposals) == 1
    assert repo.list_for_tenant("tenant-other") == []

    # List for workload
    workload_props = repo.list_for_workload("tenant-1", "auth-ns", "auth-service")
    assert len(workload_props) == 1

    # List for incident
    inc_props = repo.list_for_incident("tenant-1", "inc-1")
    assert len(inc_props) == 1
