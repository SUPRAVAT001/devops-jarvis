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
    HostRollbackAction,
    HostServiceAction,
    PromoteCanaryAction,
    RollbackAction,
    ServiceTargetState,
    _HOST_ACTION_TYPES,
    _HOST_ID_RE,
    _SERVICE_NAME_RE,
)
from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
from jarvis.domain.auth import AuthenticatedPrincipal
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
from jarvis.host.dispatcher import GovernedHostDispatcher, GovernedHostExecutionResult
from jarvis.host.pre_dispatch import PreDispatchContractRequest
from jarvis.host.transport import HostTransportStatus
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
            | HostServiceAction
            | HostRollbackAction
        ),
        *,
        cluster: Cluster | None = None,
    ) -> ExecutionResult:
        """Execute a validated progressive delivery, host service, or rollback action."""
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
        ActionType.HOST_SERVICE_START,
        ActionType.HOST_SERVICE_STOP,
        ActionType.HOST_SERVICE_RESTART,
        ActionType.HOST_SERVICE_STATUS,
        ActionType.HOST_SERVICE_ROLLBACK,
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
        host_dispatcher: GovernedHostDispatcher | None = None,
        allow_simulated_host_execution: bool = True,
    ) -> None:
        self._executor = executor
        self._idempotency_store = idempotency_store
        self._task_repository = task_repository
        self._cluster_repository = cluster_repository
        self._client_factory = client_factory
        self._host_dispatcher = host_dispatcher
        self._allow_simulated_host_execution = allow_simulated_host_execution
        self.last_host_execution_result: GovernedHostExecutionResult | None = None

    def execute(
        self,
        request: ExecutionRequest,
        *,
        approval: ApprovalRequest | None = None,
        cluster: Cluster | None = None,
        principal: AuthenticatedPrincipal | None = None,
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
                elif self._host_dispatcher is not None and isinstance(request.action, (HostServiceAction, HostRollbackAction)):
                    result = self._execute_host_action(request, approval=approval, principal=principal)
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

    def _execute_host_action(
        self,
        request: ExecutionRequest,
        *,
        approval: ApprovalRequest | None = None,
        principal: AuthenticatedPrincipal | None = None,
    ) -> ExecutionResult:
        if principal is None:
            principal = getattr(request, "principal", None)
        if principal is None:
            task = self._task_repository.get(request.task_id, tenant_id=request.tenant_id)
            user_id = getattr(task, "user_id", "operator")
            principal = AuthenticatedPrincipal(
                user_id=user_id,
                tenant_id=request.tenant_id,
                roles=["operator"],
            )

        pre_dispatch_req = PreDispatchContractRequest(
            task_id=request.task_id,
            action=request.action,
            principal=principal,
            approval_id=approval.approval_id if approval else getattr(request, "approval_id", None),
            allow_live_host_actuation=False,  # STRICT DEFAULT-DENY
            allow_simulation=self._allow_simulated_host_execution,
        )

        disp_result = self._host_dispatcher.dispatch(
            pre_dispatch_req,
            allow_simulation=self._allow_simulated_host_execution,
        )
        self.last_host_execution_result = disp_result

        # If not dispatched, governance failed or actuation gate blocked
        if not disp_result.dispatched:
            reasons = "; ".join(disp_result.pre_dispatch_result.reasons) if disp_result.pre_dispatch_result else ""
            err_msg = disp_result.error or "Pre-dispatch governance failed."
            if reasons:
                err_msg = f"{err_msg} ({reasons})"

            # If actuation gate is closed and simulation is disabled:
            if not disp_result.pre_dispatch_result.actuation_gate_open and not self._allow_simulated_host_execution:
                raise PermissionError(err_msg)

            # If tenant mismatch:
            if any("Tenant ownership mismatch" in r for r in (disp_result.pre_dispatch_result.reasons if disp_result.pre_dispatch_result else [])):
                raise ValueError(err_msg)

            # Default to PermissionError for pre-dispatch rejection (authz, approval, risk, policy, etc.)
            raise PermissionError(err_msg)

        # Transport was executed
        tr = disp_result.transport_result
        if tr is None:
            return ExecutionResult(
                task_id=request.task_id,
                action_id=request.action.action_id,
                status=ExecutionStatus.FAILED,
                message="Transport produced no result.",
                retryable=False,
                is_simulated=True,
                signed_audit_envelope=disp_result.signed_audit_envelope,
            )

        if tr.status == HostTransportStatus.COMPLETED and tr.state_verified:
            return ExecutionResult(
                task_id=request.task_id,
                action_id=request.action.action_id,
                status=ExecutionStatus.SUCCEEDED,
                message=f"[SIMULATED] {tr.message}",
                observed_state=tr.observed_state.value,
                is_simulated=True,
                retryable=False,
                signed_audit_envelope=disp_result.signed_audit_envelope,
            )

        timed_out = (tr.status == HostTransportStatus.TIMEOUT)
        return ExecutionResult(
            task_id=request.task_id,
            action_id=request.action.action_id,
            status=ExecutionStatus.FAILED,
            message=f"[SIMULATED] {tr.message}" + (f" Details: {tr.error_details}" if tr.error_details else ""),
            observed_state=tr.observed_state.value,
            is_simulated=True,
            retryable=False,
            timed_out=timed_out,
            signed_audit_envelope=disp_result.signed_audit_envelope,
        )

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
                res = self._executor.inspect_action_state(request.action, cluster=resolved_cluster)
                if isinstance(res, ExecutionResult):
                    return res
            except Exception as exc:
                logger.warning("Uncertain execution inspection failed: %s", exc)

        # Reconcile host action state from transport adapter or observation
        if self._host_dispatcher is not None and isinstance(request.action, (HostServiceAction, HostRollbackAction)):
            try:
                adapter = getattr(self._host_dispatcher, "_transport_adapter", None)
                if adapter is not None and hasattr(adapter, "_service_states"):
                    is_simulated = getattr(adapter, "is_simulated", True)
                    # Evidence from a simulated adapter must not be represented as proof of actual external infrastructure state
                    if not self._allow_simulated_host_execution and is_simulated:
                        logger.warning("Simulated adapter evidence cannot establish real host execution state.")
                        return None

                    key = (request.action.host_id, request.action.service_name)
                    observed = adapter._service_states.get(key)
                    if observed is None and isinstance(adapter._service_states, dict):
                        # Support nested dict {host_id: {svc_name: ...}}
                        observed = adapter._service_states.get(request.action.host_id, {}).get(request.action.service_name)

                    if observed is not None:
                        act_type = getattr(request.action, "action_type", None)
                        if hasattr(observed, "active_state") and isinstance(observed.active_state, str):
                            obs_str = observed.active_state.lower()
                        elif hasattr(observed, "value") and isinstance(observed.value, str):
                            obs_str = observed.value.lower()
                        else:
                            obs_str = str(getattr(observed, "value", observed)).lower()

                        # 1. HOST_SERVICE_START
                        if act_type == ActionType.HOST_SERVICE_START:
                            if obs_str in ("active", "running"):
                                return ExecutionResult(
                                    task_id=request.task_id,
                                    action_id=request.action.action_id,
                                    status=ExecutionStatus.SUCCEEDED,
                                    message=f"[RECONCILED] Host service '{request.action.service_name}' verified active.",
                                    observed_state=obs_str,
                                    is_simulated=is_simulated,
                                    retryable=False,
                                )

                        # 2. HOST_SERVICE_STOP
                        elif act_type == ActionType.HOST_SERVICE_STOP:
                            if obs_str in ("inactive", "stopped"):
                                return ExecutionResult(
                                    task_id=request.task_id,
                                    action_id=request.action.action_id,
                                    status=ExecutionStatus.SUCCEEDED,
                                    message=f"[RECONCILED] Host service '{request.action.service_name}' verified inactive.",
                                    observed_state=obs_str,
                                    is_simulated=is_simulated,
                                    retryable=False,
                                )
                            # If service remains active, must not mark the action completed
                            logger.info("Host service '%s' remains active; STOP action not reconciled.", request.action.service_name)
                            return None

                        # 3. HOST_SERVICE_RESTART
                        elif act_type == ActionType.HOST_SERVICE_RESTART:
                            # An active service alone must not prove that a restart occurred.
                            # Require evidence sufficient under the contract to establish restart happened.
                            restart_ts = getattr(observed, "last_changed_at", None) or getattr(observed, "restart_timestamp", None)
                            action_start = getattr(request.action, "created_at", None)
                            if restart_ts is not None and (action_start is None or restart_ts >= action_start) and obs_str in ("active", "running"):
                                return ExecutionResult(
                                    task_id=request.task_id,
                                    action_id=request.action.action_id,
                                    status=ExecutionStatus.SUCCEEDED,
                                    message=f"[RECONCILED] Host service '{request.action.service_name}' restart verified at {restart_ts}.",
                                    observed_state=obs_str,
                                    is_simulated=is_simulated,
                                    retryable=False,
                                )
                            # Active service alone without restart evidence cannot establish restart
                            logger.info("Host service '%s' is active, but no restart evidence exists; preserving uncertain outcome.", request.action.service_name)
                            return None

                        # 4. HOST_SERVICE_ROLLBACK
                        elif act_type == ActionType.HOST_SERVICE_ROLLBACK:
                            target = getattr(request.action, "target_state", None)
                            target_str = target.value if hasattr(target, "value") else str(target).lower() if target else "active"
                            matched = (target_str == "active" and obs_str in ("active", "running")) or (target_str == "inactive" and obs_str in ("inactive", "stopped"))
                            if matched:
                                return ExecutionResult(
                                    task_id=request.task_id,
                                    action_id=request.action.action_id,
                                    status=ExecutionStatus.SUCCEEDED,
                                    message=f"[RECONCILED] Host service '{request.action.service_name}' rollback matches target '{target_str}'.",
                                    observed_state=obs_str,
                                    is_simulated=is_simulated,
                                    retryable=False,
                                )
            except Exception as exc:
                logger.warning("Host action reconciliation failed: %s", exc)

        return None

    @staticmethod
    def _build_idempotency_key(request: ExecutionRequest) -> str:
        """Strengthen idempotency key to include target cluster or host identity."""
        raw_key = request.action.idempotency_key
        cluster = getattr(request.action, "cluster", None)
        if cluster:
            if f":{cluster}:" in raw_key or raw_key.startswith(f"{cluster}:"):
                return raw_key
            return f"{cluster}:{raw_key}"

        host_id = getattr(request.action, "host_id", None)
        if host_id:
            if f":{host_id}:" in raw_key or raw_key.startswith(f"{host_id}:"):
                return raw_key
            return f"{host_id}:{raw_key}"

        return raw_key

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

        if isinstance(request.action, (RollbackAction, AbortCanaryAction, HostRollbackAction)):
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

        # Branch to host target validation for host-scoped actions (no Kubernetes cluster/namespace validation)
        if isinstance(action, (HostServiceAction, HostRollbackAction)) or action.action_type in _HOST_ACTION_TYPES:
            self._validate_host_target(request)
            return None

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

    @staticmethod
    def _validate_host_target(request: ExecutionRequest) -> None:
        """Validate host target syntax without routing through Kubernetes cluster checks."""
        action = request.action
        host_id = getattr(action, "host_id", None)
        if not host_id or not _HOST_ID_RE.fullmatch(host_id):
            raise ValueError(f"Invalid host_id '{host_id}' in execution request.")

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

        if isinstance(action, HostServiceAction):
            if not action.host_id or not _HOST_ID_RE.fullmatch(action.host_id):
                raise ValueError(f"Invalid host_id '{action.host_id}'.")
            if not action.service_name or not _SERVICE_NAME_RE.fullmatch(action.service_name):
                raise ValueError(f"Invalid service_name '{action.service_name}'.")
            if not (1 <= action.timeout_seconds <= 300):
                raise ValueError(f"timeout_seconds '{action.timeout_seconds}' must be between 1 and 300.")
            if not action.tenant_id:
                raise ValueError("tenant_id is required.")

            if action.action_type == ActionType.HOST_SERVICE_START:
                if action.target_state is None:
                    raise ValueError("target_state is required for HOST_SERVICE_START.")
                if action.target_state != ServiceTargetState.ACTIVE:
                    raise ValueError(
                        f"HOST_SERVICE_START requires target_state 'active', got '{action.target_state}'."
                    )
            elif action.action_type == ActionType.HOST_SERVICE_STOP:
                if action.target_state is None:
                    raise ValueError("target_state is required for HOST_SERVICE_STOP.")
                if action.target_state != ServiceTargetState.INACTIVE:
                    raise ValueError(
                        f"HOST_SERVICE_STOP requires target_state 'inactive', got '{action.target_state}'."
                    )
            elif action.action_type == ActionType.HOST_SERVICE_RESTART:
                if action.target_state is None:
                    raise ValueError("target_state is required for HOST_SERVICE_RESTART.")
                if action.target_state != ServiceTargetState.ACTIVE:
                    raise ValueError(
                        f"HOST_SERVICE_RESTART requires target_state 'active', got '{action.target_state}'."
                    )
            return

        if isinstance(action, HostRollbackAction):
            if not action.original_action_id:
                raise ValueError("original_action_id is required for HostRollbackAction.")
            if not action.host_id or not _HOST_ID_RE.fullmatch(action.host_id):
                raise ValueError(f"Invalid host_id '{action.host_id}'.")
            if not action.service_name or not _SERVICE_NAME_RE.fullmatch(action.service_name):
                raise ValueError(f"Invalid service_name '{action.service_name}'.")
            if not (1 <= action.timeout_seconds <= 300):
                raise ValueError(f"timeout_seconds '{action.timeout_seconds}' must be between 1 and 300.")
            if not action.tenant_id:
                raise ValueError("tenant_id is required.")
            if action.prior_state == action.target_state:
                raise ValueError("prior_state and target_state must differ.")

            if action.original_action_type == ActionType.HOST_SERVICE_START and action.target_state != ServiceTargetState.INACTIVE:
                raise ValueError("Rolling back a START action requires target_state 'inactive'.")
            if action.original_action_type == ActionType.HOST_SERVICE_STOP and action.target_state != ServiceTargetState.ACTIVE:
                raise ValueError("Rolling back a STOP action requires target_state 'active'.")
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
