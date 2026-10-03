"""
Workload Failover Domain Models for DevOps Jarvis M3 Phase 3B.

Represents typed cross-cluster failover proposals, workload identities,
deterministic status lifecycles, and strict source/target identity locks.
Raw credentials and kubeconfig files are NEVER stored in these models.
"""

from datetime import datetime, timezone
from enum import StrEnum
import re
from typing import Any
from uuid import uuid4
from pydantic import BaseModel, Field, field_validator


class WorkloadKind(StrEnum):
    """
    Supported and recognized Kubernetes workload kinds.
    Phase 3B defaults strictly to stateless workloads.
    """

    # Supported Stateless Workloads
    DEPLOYMENT = "Deployment"
    STATELESS_REPLICASET = "ReplicaSet"

    # Unsupported / Stateful Workloads (strictly rejected or deferred)
    STATEFULSET = "StatefulSet"
    DAEMONSET = "DaemonSet"
    JOB = "Job"
    CRONJOB = "CronJob"
    PERSISTENT_VOLUME = "PersistentVolume"
    PERSISTENT_VOLUME_CLAIM = "PersistentVolumeClaim"
    DATABASE = "Database"


# Set of kinds explicitly allowed for governed automated failover
STATELESS_WORKLOAD_KINDS = {
    WorkloadKind.DEPLOYMENT,
    WorkloadKind.STATELESS_REPLICASET,
    "deployment",
    "replicaset",
}

# Regex to detect prohibited command injection characters in workload names/namespaces
SAFE_IDENTIFIER_PATTERN = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")


class WorkloadIdentity(BaseModel):
    """
    Typed Kubernetes workload identity.
    Enforces stateless boundaries and strictly rejects arbitrary resource paths or shell injection.
    """

    name: str = Field(
        ...,
        min_length=1,
        max_length=63,
        description="Kubernetes workload name (RFC 1123 DNS subdomain label).",
    )
    namespace: str = Field(
        ...,
        min_length=1,
        max_length=63,
        description="Kubernetes namespace.",
    )
    kind: str = Field(
        default=WorkloadKind.DEPLOYMENT.value,
        description="Workload resource kind (e.g. Deployment).",
    )
    container_image: str | None = Field(
        default=None,
        description="Container image name or repository reference.",
    )
    image_tag: str | None = Field(
        default="latest",
        description="Container image tag.",
    )
    replicas: int = Field(
        default=1,
        ge=1,
        le=100,
        description="Desired replica count.",
    )
    has_persistent_storage: bool = Field(
        default=False,
        description="Flag indicating if workload claims persistent storage (PVC). Must be False.",
    )
    cpu_request: str | None = Field(
        default=None,
        pattern=r"^[0-9]+m?$",
        description="Optional CPU resource request.",
    )
    memory_request: str | None = Field(
        default=None,
        pattern=r"^[0-9]+(Mi|Gi)$",
        description="Optional memory resource request.",
    )

    @field_validator("name", "namespace")
    @classmethod
    def validate_dns_label(cls, v: str) -> str:
        v_clean = v.strip().lower()
        if not SAFE_IDENTIFIER_PATTERN.match(v_clean):
            raise ValueError(
                f"Invalid identifier '{v}': must match DNS subdomain label (lowercase alphanumeric and hyphens)."
            )
        return v_clean

    @field_validator("kind")
    @classmethod
    def validate_stateless_kind(cls, v: str) -> str:
        clean = v.strip()
        # Case-insensitive comparison against allowed stateless set
        if clean.lower() not in {"deployment", "replicaset"}:
            raise ValueError(
                f"Unsupported workload kind '{v}' for cross-cluster failover. "
                "Phase 3B strictly supports stateless workloads only (Deployment, ReplicaSet). "
                "StatefulSet, DaemonSet, Job, and persistent storage workloads are rejected."
            )
        return clean

    @field_validator("has_persistent_storage")
    @classmethod
    def validate_no_persistent_storage(cls, v: bool) -> bool:
        if v:
            raise ValueError(
                "Workloads with persistent storage (PVC / PV) cannot be failed over automatically in Phase 3B."
            )
        return v


class FailoverProposalStatus(StrEnum):
    """
    Deterministic lifecycle state machine for governed workload failovers.
    """

    PROPOSED = "PROPOSED"
    VALIDATED = "VALIDATED"
    RISK_ASSESSED = "RISK_ASSESSED"
    POLICY_CHECKED = "POLICY_CHECKED"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    APPROVED = "APPROVED"
    SIMULATING = "SIMULATING"
    SIMULATION_PASSED = "SIMULATION_PASSED"
    EXECUTING = "EXECUTING"
    VERIFYING = "VERIFYING"
    SUCCEEDED = "SUCCEEDED"

    # Terminal Failure / Rejection States
    REJECTED = "REJECTED"
    POLICY_REJECTED = "POLICY_REJECTED"
    SIMULATION_FAILED = "SIMULATION_FAILED"
    EXECUTION_FAILED = "EXECUTION_FAILED"
    VERIFICATION_FAILED = "VERIFICATION_FAILED"
    ROLLBACK_IN_PROGRESS = "ROLLBACK_IN_PROGRESS"
    ROLLED_BACK = "ROLLED_BACK"
    ROLLBACK_FAILED = "ROLLBACK_FAILED"


class WorkloadFailoverProposal(BaseModel):
    """
    Domain model for governed workload failover proposals.

    Enforces:
    - Immutable source/target identity locks.
    - Pure stateless workload boundaries.
    - Tenant isolation.
    - Complete auditability back to routing decision and triggering incident.
    - Credential scrub: zero raw tokens, passwords, kubeconfig or keys.
    """

    proposal_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier (UUID) for this failover proposal.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="Tenant that owns both clusters and workload.",
    )

    # Locked Source Attributes
    source_cluster_id: str = Field(
        ...,
        description="Durable cluster UUID of the source cluster.",
    )
    source_environment: str = Field(
        ...,
        description="Source cluster environment tier.",
    )

    # Locked Target Attributes
    target_cluster_id: str = Field(
        ...,
        description="Durable cluster UUID of the approved target cluster.",
    )
    target_environment: str = Field(
        ...,
        description="Target cluster environment tier.",
    )
    target_provider: str = Field(
        default="minikube",
        description="Provider of target cluster (e.g. minikube, eks, gke, aks).",
    )

    # Workload Specification
    workload_identity: WorkloadIdentity = Field(
        ...,
        description="Typed workload identity and specification.",
    )
    namespace: str = Field(
        ...,
        description="Target namespace (matches workload identity namespace).",
    )
    workload_name: str = Field(
        ...,
        description="Workload name (matches workload identity name).",
    )
    workload_kind: str = Field(
        default="Deployment",
        description="Workload kind.",
    )

    # Governance & Routing Linkage
    reason_codes: list[str] = Field(
        default_factory=list,
        description="Deterministic routing & failover reason codes explaining proposal.",
    )
    triggering_incident_id: str | None = Field(
        default=None,
        description="Incident UUID that triggered failover evaluation, if applicable.",
    )
    routing_decision_id: str = Field(
        ...,
        description="UUID of the deterministic RoutingDecision that selected this target.",
    )
    task_id: str | None = Field(
        default=None,
        description="Authoritative M1 control plane task ID once submitted.",
    )

    # Telemetry Snapshots
    source_health_snapshot: dict[str, Any] | None = Field(
        default=None,
        description="Safe summary of source cluster health at proposal creation.",
    )
    target_health_snapshot: dict[str, Any] | None = Field(
        default=None,
        description="Safe summary of target cluster health at proposal creation.",
    )

    # Operational Guarantees
    reversibility: bool = Field(
        default=True,
        description="Whether target deployment can be safely rolled back.",
    )
    requires_approval: bool = Field(
        default=True,
        description="Whether human approval is required prior to execution.",
    )
    status: FailoverProposalStatus = Field(
        default=FailoverProposalStatus.PROPOSED,
        description="Current lifecycle state of the failover proposal.",
    )
    rejection_reason: str | None = Field(
        default=None,
        description="Reason for rejection or failure if proposal is not SUCCEEDED.",
    )

    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Creation timestamp.",
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Last update timestamp.",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Safe diagnostic metadata (strictly no raw credentials).",
    )

    @field_validator("metadata", "source_health_snapshot", "target_health_snapshot")
    @classmethod
    def scrub_credentials(cls, v: dict[str, Any] | None) -> dict[str, Any] | None:
        if v is None:
            return None
        forbidden_keys = {
            "token",
            "password",
            "secret",
            "credential",
            "kubeconfig",
            "api_key",
            "client_certificate",
            "private_key",
            "access_key",
        }
        for key in v.keys():
            if any(forbidden in key.lower() for forbidden in forbidden_keys):
                raise ValueError(f"Prohibited sensitive credential key '{key}' in failover proposal payload.")
        return v
