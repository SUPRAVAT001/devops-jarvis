"""
Execution Controller for DevOps Jarvis.

Serves as the final deterministic control boundary before infrastructure execution.
Coordinates action validation, tenant scoping, target cluster verification,
policy enforcement, human approval gates, retry semantics, and idempotency caching.
"""

import logging
import re
import time
from typing import Any, Protocol
from uuid import uuid4

from jarvis.cluster.repository import ClusterRepository
from jarvis.domain.actions import (
    AbortCanaryAction,
    ActionType,
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    DeploymentAction,
    PromoteCanaryAction,
    RollbackAction,
)
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.cluster import Cluster, ClusterHealthStatus
from jarvis.domain.execution import (
    ConcurrentExecutionConflictError,
    ConflictingIdempotencyPayloadError,
    ExecutionLeaseError,
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
    LeaseAcquisitionResult,
    LeaseAcquisitionStatus,
    StaleFencingTokenError,
)
from jarvis.domain.policy import PolicyDecisionType
from jarvis.domain.task import TaskState
from jarvis.execution.idempotency import IdempotencyStore
from jarvis.tasks.repository import TaskRepository

logger = logging.getLogger("jarvis.execution.controller")


class ActionExecutor(Protocol):
    """Interface implemented by infrastructure-specific executors."""

    def execute(
        self,
        action: (
            DeploymentAction
            | RollbackAction
            | DeployCanaryAction
            | ConfigureTrafficRoutingAction
            | PromoteCanaryAction
            | AbortCanaryAction
        ),
        *,
        cluster: Cluster | None = None,
    ) -> ExecutionResult:
        """Execute a validated progressive delivery or rollback action."""
        ...



class ExecutionController:
    """
    Final deterministic control boundary before infrastructure execution.

    No infrastructure executor is called until all controller checks pass.
    """

    ALLOWED_ACTION_TYPES = {
        ActionType.DEPLOY_WORKLOAD,
        ActionType.ROLLBACK_WORKLOAD,
        ActionType.DEPLOY_CANARY_WORKLOAD,
        ActionType.CONFIGURE_TRAFFIC_ROUTING,
        ActionType.PROMOTE_CANARY_WORKLOAD,
        ActionType.ABORT_CANARY_WORKLOAD,
    }

    ALLOWED_CLUSTERS = {
        "minikube",
    }

    ALLOWED_NAMESPACES = {
        "development",
        "staging",
        "jarvis-test",
    }

    ALLOWED_IMAGE_REPOSITORIES = {
        "payment-service",
        "nginx",
        "jarvis-demo",
        "jarvis-nginx-development",
        "jarvis-nginx-staging",
        "python",
    }

    MAX_REPLICAS = 5
    MAX_EXECUTION_ATTEMPTS = 3
    EXECUTION_TIMEOUT_SECONDS = 600

    IMAGE_TAG_PATTERN = re.compile(
        r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$"
    )

    def __init__(
        self,
        executor: ActionExecutor,
        idempotency_store: IdempotencyStore,
        task_repository: TaskRepository,
        cluster_repository: ClusterRepository | None = None,
        client_factory: Any | None = None,
    ) -> None:
        self._executor = executor
        self._idempotency_store = idempotency_store
        self._task_repository = task_repository
        self._cluster_repository = cluster_repository
        self._client_factory = client_factory

    def execute(
        self,
        request: ExecutionRequest,
        *,
        approval: ApprovalRequest | None = None,
        cluster: Cluster | None = None,
    ) -> ExecutionResult:
        self._validate_action_type(request)
        self._validate_tenant(request)
        self._validate_task(request)
        resolved_cluster = self._validate_target(request, cluster=cluster)
        self._validate_resources(request)

        # Strengthen idempotency key with target cluster identity
        idempotency_lookup_key = self._build_idempotency_key(request)
        payload_hash = self._compute_payload_hash(request.action)
        owner_id = getattr(request, "owner_id", None) or f"worker-{uuid4().hex[:12]}"

        has_lease_support = hasattr(self._idempotency_store, "acquire_lease")
        fencing_token = None

        if has_lease_support:
            try:
                lease_res = self._idempotency_store.acquire_lease(
                    idempotency_lookup_key,
                    tenant_id=request.tenant_id,
                    owner_id=owner_id,
                    ttl_seconds=self.EXECUTION_TIMEOUT_SECONDS,
                    payload_hash=payload_hash,
                    task_id=request.task_id,
                    action_id=request.action.action_id,
                    action_type=request.action.action_type.value,
                )
            except (AttributeError, NotImplementedError):
                lease_res = None

            if isinstance(lease_res, LeaseAcquisitionResult):
                if lease_res.status == LeaseAcquisitionStatus.ALREADY_COMPLETED:
                    return lease_res.cached_result

                if lease_res.status == LeaseAcquisitionStatus.CONFLICT_PAYLOAD_MISMATCH:
                    raise ConflictingIdempotencyPayloadError(
                        lease_res.message
                        or f"Idempotency key '{idempotency_lookup_key}' was already registered with a conflicting action payload."
                    )

                if lease_res.status == LeaseAcquisitionStatus.CONFLICT_IN_PROGRESS:
                    raise ConcurrentExecutionConflictError(
                        lease_res.message
                        or f"Operation '{idempotency_lookup_key}' is currently leased by another worker."
                    )

                fencing_token = lease_res.fencing_token or 1

                # If an expired lease was reclaimed (token > 1), check if operation already succeeded
                if isinstance(fencing_token, int) and fencing_token > 1:
                    reconciled = self._reconcile_uncertain_execution(request, resolved_cluster)
                    if reconciled is not None:
                        self._idempotency_store.commit_result(
                            idempotency_lookup_key,
                            reconciled,
                            tenant_id=request.tenant_id,
                            owner_id=owner_id,
                            fencing_token=fencing_token,
                            payload_hash=payload_hash,
                        )
                        return reconciled
            else:
                has_lease_support = False

        if not has_lease_support:
            cached_result = self._idempotency_store.get(
                idempotency_lookup_key,
                tenant_id=request.tenant_id,
            )
            if cached_result is not None:
                return cached_result

        try:
            self._validate_task_state(request)
            self._validate_policy(request)
            self._validate_approval(request, approval)
        except Exception:
            if has_lease_support and fencing_token is not None:
                try:
                    self._idempotency_store.release_lease(
                        idempotency_lookup_key,
                        tenant_id=request.tenant_id,
                        owner_id=owner_id,
                        fencing_token=fencing_token,
                    )
                except Exception:
                    pass
            raise

        result = None
        execution_deadline = (
            time.monotonic() + self.EXECUTION_TIMEOUT_SECONDS
        )

        try:
            for attempt in range(self.MAX_EXECUTION_ATTEMPTS):
                if time.monotonic() >= execution_deadline:
                    break

                if has_lease_support and fencing_token is not None:
                    self._idempotency_store.renew_lease(
                        idempotency_lookup_key,
                        tenant_id=request.tenant_id,
                        owner_id=owner_id,
                        fencing_token=fencing_token,
                        ttl_seconds=self.EXECUTION_TIMEOUT_SECONDS,
                    )

                if resolved_cluster is not None:
                    try:
                        result = self._executor.execute(request.action, cluster=resolved_cluster)
                    except TypeError:
                        result = self._executor.execute(request.action)
                else:
                    result = self._executor.execute(request.action)

                if result.status == ExecutionStatus.SUCCEEDED:
                    break

                if not result.retryable:
                    break

                if time.monotonic() >= execution_deadline:
                    break

            if result is None:
                result = ExecutionResult(
                    task_id=request.task_id,
                    action_id=request.action.action_id,
                    status=ExecutionStatus.FAILED,
                    message="Execution attempts timed out.",
                    timed_out=True,
                )

            if has_lease_support and fencing_token is not None:
                self._idempotency_store.commit_result(
                    idempotency_lookup_key,
                    result,
                    tenant_id=request.tenant_id,
                    owner_id=owner_id,
                    fencing_token=fencing_token,
                    payload_hash=payload_hash,
                )
            else:
                self._idempotency_store.save(
                    idempotency_lookup_key,
                    result,
                    tenant_id=request.tenant_id,
                )

            return result

        except Exception:
            if has_lease_support and fencing_token is not None:
                try:
                    self._idempotency_store.release_lease(
                        idempotency_lookup_key,
                        tenant_id=request.tenant_id,
                        owner_id=owner_id,
                        fencing_token=fencing_token,
                    )
                except Exception:
                    pass
            raise

    @staticmethod
    def _compute_payload_hash(action: Any) -> str:
        """Compute a deterministic SHA-256 hash of normalized semantic action payload."""
        import hashlib
        import json

        try:
            data = action.model_dump(mode="json")
        except AttributeError:
            data = dict(action.__dict__)

        # Exclude ephemeral per-instance identifiers so semantically identical requests match
        data.pop("action_id", None)
        serialized = json.dumps(data, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(serialized.encode("utf-8")).hexdigest()

    def _reconcile_uncertain_execution(
        self,
        request: ExecutionRequest,
        resolved_cluster: Cluster | None,
    ) -> ExecutionResult | None:
        """Inspect authoritative cluster / workload records before retrying an expired lease."""
        if hasattr(self._executor, "inspect_action_state"):
            try:
                return self._executor.inspect_action_state(request.action, cluster=resolved_cluster)
            except Exception as exc:
                logger.warning("Uncertain execution inspection failed: %s", exc)
        return None

    @staticmethod
    def _build_idempotency_key(request: ExecutionRequest) -> str:
        """Strengthen idempotency key to include target cluster identity."""
        raw_key = request.action.idempotency_key
        cluster = request.action.cluster
        if not cluster:
            return raw_key

        if f":{cluster}:" in raw_key or raw_key.startswith(f"{cluster}:"):
            return raw_key

        return f"{cluster}:{raw_key}"

    @classmethod
    def _validate_action_type(cls, request: ExecutionRequest) -> None:
        from jarvis.execution.registry import ActionRegistry

        if (
            request.action.action_type not in cls.ALLOWED_ACTION_TYPES
            or not ActionRegistry.is_registered(request.action.action_type)
        ):
            raise PermissionError(
                f"Action type '{request.action.action_type}' "
                "is not allowed by the execution controller."
            )

    @staticmethod
    def _validate_tenant(request: ExecutionRequest) -> None:
        if request.action.tenant_id != request.tenant_id:
            raise ValueError(
                "Execution request tenant does not match action tenant."
            )

    @staticmethod
    def _validate_task(request: ExecutionRequest) -> None:
        if request.action.task_id != request.task_id:
            raise ValueError(
                "Execution request task does not match action task."
            )

    def _validate_task_state(self, request: ExecutionRequest) -> None:
        task = self._task_repository.get(
            request.task_id,
            tenant_id=request.tenant_id,
        )

        if isinstance(request.action, (RollbackAction, AbortCanaryAction)):
            allowed_states = {TaskState.ROLLING_BACK, TaskState.EXECUTING}
        else:
            allowed_states = {TaskState.EXECUTING}

        if task.state not in allowed_states:
            raise PermissionError(
                f"Task '{request.task_id}' is not in an executable state."
            )

    def _validate_target(
        self,
        request: ExecutionRequest,
        cluster: Cluster | None = None,
    ) -> Cluster | None:
        action = request.action
        target_cluster = cluster

        if target_cluster is None and self._cluster_repository is not None:
            target_cluster = self._cluster_repository.get(
                action.cluster,
                tenant_id=request.tenant_id,
            ) or self._cluster_repository.get_by_name(
                action.cluster,
                tenant_id=request.tenant_id,
            )

        if target_cluster is not None:
            # Validate tenant isolation
            if target_cluster.tenant_id != request.tenant_id:
                raise PermissionError(
                    f"Cross-tenant cluster access denied: cluster '{target_cluster.name}' "
                    f"does not belong to tenant '{request.tenant_id}'."
                )

            # Validate cluster is enabled
            if not target_cluster.enabled:
                raise PermissionError(
                    f"Cluster '{target_cluster.name}' ({target_cluster.cluster_id}) is disabled."
                )

            # Validate cluster health
            if target_cluster.health_status == ClusterHealthStatus.UNHEALTHY:
                raise PermissionError(
                    f"Cluster '{target_cluster.name}' ({target_cluster.cluster_id}) is unhealthy."
                )

            # Validate namespace policy
            if not target_cluster.is_namespace_permitted(action.namespace):
                raise PermissionError(
                    f"Namespace '{action.namespace}' is not permitted on cluster '{target_cluster.name}'."
                )

            # Validate action cluster identity matches
            if action.cluster not in (target_cluster.name, target_cluster.cluster_id):
                raise PermissionError(
                    f"Action cluster '{action.cluster}' does not match authorized target cluster '{target_cluster.name}'."
                )

            # Validate cluster provider capabilities
            self._validate_cluster_capabilities(target_cluster, action)

            return target_cluster

        # Fallback to single-cluster legacy validation if no cluster_repository is provided
        if action.cluster not in self.ALLOWED_CLUSTERS:
            raise PermissionError(
                f"Cluster '{action.cluster}' is not allowed "
                "by the execution controller."
            )

        if action.namespace not in self.ALLOWED_NAMESPACES:
            raise PermissionError(
                f"Namespace '{action.namespace}' is not allowed "
                "by the execution controller."
            )

        return None

    def _validate_cluster_capabilities(
        self,
        cluster: Cluster,
        action: (
            DeploymentAction
            | RollbackAction
            | DeployCanaryAction
            | ConfigureTrafficRoutingAction
            | PromoteCanaryAction
            | AbortCanaryAction
        ),
    ) -> None:
        from jarvis.cluster.provider import get_default_provider_registry

        caps = None
        if self._client_factory is not None and hasattr(self._client_factory, "get_capabilities"):
            try:
                caps = self._client_factory.get_capabilities(cluster)
            except Exception:
                caps = None

        if caps is None:
            try:
                provider = get_default_provider_registry().get(cluster.provider)
                caps = provider.capabilities
            except Exception:
                # If provider is unsupported, fail closed
                raise PermissionError(
                    f"Cluster '{cluster.name}' uses unsupported provider '{cluster.provider}'."
                )

        if not caps.is_action_supported(action.action_type.value):
            raise PermissionError(
                f"Cluster '{cluster.name}' (provider '{cluster.provider}') does not support action '{action.action_type.value}'."
            )

    @classmethod
    def _validate_resources(cls, request: ExecutionRequest) -> None:
        action = request.action

        if isinstance(action, RollbackAction):
            if not action.source_action_id:
                raise ValueError("Rollback source action is required.")

            if not action.rollback_state_ref:
                raise ValueError("Rollback state reference is required.")

            return

        if isinstance(action, AbortCanaryAction):
            if not action.workload_name:
                raise ValueError("Workload name is required.")
            if not action.canary_workload_name:
                raise ValueError("Canary workload name is required.")
            if not action.reason:
                raise ValueError("Abort reason is required.")
            return

        if isinstance(action, ConfigureTrafficRoutingAction):
            if not action.workload_name:
                raise ValueError("Workload name is required.")
            if not (0.0 <= action.target_weight <= 100.0):
                raise ValueError("Target weight must be between 0.0 and 100.0.")
            return

        if isinstance(action, PromoteCanaryAction):
            if not action.workload_name:
                raise ValueError("Workload name is required.")
            if not action.target_image_repository:
                raise ValueError("Target image repository is required.")
            if action.target_image_repository not in cls.ALLOWED_IMAGE_REPOSITORIES:
                raise PermissionError(
                    f"Image repository '{action.target_image_repository}' "
                    "is not allowed by the execution controller."
                )
            if not cls.IMAGE_TAG_PATTERN.fullmatch(action.target_image_tag):
                raise ValueError(
                    f"Invalid image tag '{action.target_image_tag}'."
                )
            return

        if isinstance(action, DeployCanaryAction):
            if not action.workload_name:
                raise ValueError("Workload name is required.")
            if action.image_repository not in cls.ALLOWED_IMAGE_REPOSITORIES:
                raise PermissionError(
                    f"Image repository '{action.image_repository}' "
                    "is not allowed by the execution controller."
                )
            if not cls.IMAGE_TAG_PATTERN.fullmatch(action.image_tag):
                raise ValueError(
                    f"Invalid image tag '{action.image_tag}'."
                )
            if action.replicas > cls.MAX_REPLICAS:
                raise ValueError(
                    f"Requested replicas '{action.replicas}' exceed "
                    f"the maximum allowed value of {cls.MAX_REPLICAS}."
                )
            return

        if not isinstance(action, DeploymentAction):
            raise TypeError("Unsupported action type.")

        if action.image_repository not in cls.ALLOWED_IMAGE_REPOSITORIES:
            raise PermissionError(
                f"Image repository '{action.image_repository}' "
                "is not allowed by the execution controller."
            )

        if not cls.IMAGE_TAG_PATTERN.fullmatch(action.image_tag):
            raise ValueError(
                f"Invalid image tag '{action.image_tag}'."
            )

        if action.replicas > cls.MAX_REPLICAS:
            raise ValueError(
                f"Requested replicas '{action.replicas}' exceed "
                f"the maximum allowed value of {cls.MAX_REPLICAS}."
            )

    @staticmethod
    def _validate_policy(request: ExecutionRequest) -> None:
        if request.policy_decision.decision == PolicyDecisionType.DENY:
            raise PermissionError(
                "Execution denied by policy."
            )

    @staticmethod
    def _validate_approval(
        request: ExecutionRequest,
        approval: ApprovalRequest | None,
    ) -> None:
        if request.policy_decision.decision != PolicyDecisionType.REQUIRE_APPROVAL:
            return

        if approval is None:
            raise PermissionError(
                "Execution requires approval."
            )

        if approval.status != ApprovalStatus.APPROVED:
            raise PermissionError(
                "Execution requires an approved approval request."
            )

        if approval.task_id != request.task_id:
            raise ValueError(
                "Approval task does not match execution task."
            )

        if approval.action_id != request.action.action_id:
            raise ValueError(
                "Approval action does not match execution action."
            )

        if approval.tenant_id != request.tenant_id:
            raise ValueError(
                "Approval tenant does not match execution tenant."
            )
