"""
Kubernetes Executor for DevOps Jarvis M3 Phase 1.

Executes validated DeploymentAction and RollbackAction objects against
explicitly authorized Kubernetes clusters through typed client routing.

Invariants:
- Never inspects arbitrary kubeconfig paths.
- Never accepts arbitrary API endpoints from user input.
- Never executes kubectl or invokes shell commands.
- Routes execution to authorized target clusters using typed Kubernetes API clients.
"""

from typing import Any
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from jarvis.cluster.client_factory import (
    ClusterClientFactory,
    DefaultClusterClientFactory,
)
from jarvis.cluster.repository import ClusterRepository
from jarvis.domain.actions import DeploymentAction, RollbackAction, SecretRef
from jarvis.domain.cluster import Cluster
from jarvis.domain.execution import ExecutionResult, ExecutionStatus
from jarvis.execution.rollback_state import RollbackState, RollbackStateStore


class KubernetesExecutor:
    """
    Executes validated DeploymentAction objects against Kubernetes.

    This class does not perform authorization. The ExecutionController
    must be the component that calls it.
    """

    ALLOWED_CLUSTER = "minikube"
    ALLOWED_CLUSTERS = {"minikube"}
    ALLOWED_NAMESPACES = {"development", "staging", "jarvis-test"}
    MAX_REPLICAS = 5
    READINESS_TIMEOUT_SECONDS = 60
    READINESS_POLL_SECONDS = 2

    def __init__(
        self,
        rollback_state_store: RollbackStateStore,
        client_factory: ClusterClientFactory | None = None,
        cluster_repository: ClusterRepository | None = None,
    ) -> None:
        try:
            config.load_kube_config()
            self._apps_api = client.AppsV1Api()
            self._core_api = client.CoreV1Api()
            self._api_client = client.ApiClient()
        except Exception:
            self._apps_api = client.AppsV1Api()
            self._core_api = client.CoreV1Api()
            self._api_client = client.ApiClient()

        self._client_factory = client_factory or DefaultClusterClientFactory()
        self._cluster_repository = cluster_repository
        self._rollback_state_store = rollback_state_store

    def _resolve_apis(
        self,
        action: DeploymentAction | RollbackAction,
        cluster: Cluster | None = None,
    ) -> tuple[client.AppsV1Api, client.CoreV1Api, client.ApiClient]:
        target_cluster = cluster
        if target_cluster is None and self._cluster_repository is not None:
            target_cluster = self._cluster_repository.get(
                action.cluster,
                tenant_id=action.tenant_id,
            ) or self._cluster_repository.get_by_name(
                action.cluster,
                tenant_id=action.tenant_id,
            )

        if target_cluster is not None:
            if action.cluster not in (target_cluster.name, target_cluster.cluster_id):
                raise PermissionError(
                    f"Action cluster '{action.cluster}' does not match authorized target cluster '{target_cluster.name}'."
                )
            if not target_cluster.is_namespace_permitted(action.namespace):
                raise PermissionError(
                    f"Namespace '{action.namespace}' is not permitted on target cluster '{target_cluster.name}'."
                )
            return (
                self._client_factory.get_apps_api(target_cluster),
                self._client_factory.get_core_api(target_cluster),
                self._client_factory.get_api_client(target_cluster),
            )

        # Fallback to single-cluster default
        self._validate_cluster(action)
        self._validate_namespace(action)
        return self._apps_api, self._core_api, self._api_client

    def _serialize_deployment(
        self,
        deployment: Any,
        api_client: client.ApiClient | None = None,
    ) -> dict[str, Any]:
        c = api_client or self._api_client
        if hasattr(deployment, "to_dict"):
            raw = deployment.to_dict()
        elif isinstance(deployment, dict):
            raw = deployment
        else:
            raw = deployment
        return c.sanitize_for_serialization(raw)

    def execute(
        self,
        action: DeploymentAction | RollbackAction,
        *,
        cluster: Cluster | None = None,
    ) -> ExecutionResult:
        """Create or update a Kubernetes Deployment against an authorized cluster."""
        if isinstance(action, RollbackAction):
            return self._execute_rollback(action, cluster=cluster)

        try:
            apps_api, core_api, api_client = self._resolve_apis(action, cluster=cluster)
            self._validate_replicas(action)
            self._ensure_namespace(action.namespace, core_api=core_api)

            deployment = self._build_deployment(action)

            try:
                existing_deployment = apps_api.read_namespaced_deployment(
                    name=action.workload_name,
                    namespace=action.namespace,
                )

                self._rollback_state_store.save(
                    RollbackState(
                        state_ref=(
                            f"{action.task_id}:{action.action_id}:{action.tenant_id}:rollback-state"
                        ),
                        workload_existed=True,
                        deployment=self._serialize_deployment(existing_deployment, api_client=api_client),
                    ),
                    tenant_id=action.tenant_id,
                )

                apps_api.patch_namespaced_deployment(
                    name=action.workload_name,
                    namespace=action.namespace,
                    body=deployment,
                )
                message = (
                    f"Deployment '{action.workload_name}' updated successfully."
                )

            except ApiException as exc:
                if exc.status != 404:
                    raise

                self._rollback_state_store.save(
                    RollbackState(
                        state_ref=(
                            f"{action.task_id}:{action.action_id}:{action.tenant_id}:rollback-state"
                        ),
                        workload_existed=False,
                        deployment=None,
                    ),
                    tenant_id=action.tenant_id,
                )

                apps_api.create_namespaced_deployment(
                    namespace=action.namespace,
                    body=deployment,
                )

                message = (
                    f"Deployment '{action.workload_name}' created successfully."
                )

            self._wait_for_readiness(
                name=action.workload_name,
                namespace=action.namespace,
                apps_api=apps_api,
            )

            return ExecutionResult(
                task_id=action.task_id,
                action_id=action.action_id,
                status=ExecutionStatus.SUCCEEDED,
                message=f"{message} Deployment is ready.",
            )

        except ApiException as exc:
            return ExecutionResult(
                task_id=action.task_id,
                action_id=action.action_id,
                status=ExecutionStatus.FAILED,
                message=(
                    f"Kubernetes API error "
                    f"({exc.status}): {exc.reason}"
                    f"details: {exc.reason}"
                ),
                retryable=exc.status == 409,
            )

        except TimeoutError as exc:
            return ExecutionResult(
                task_id=action.task_id,
                action_id=action.action_id,
                status=ExecutionStatus.FAILED,
                message=f"Kubernetes execution timed out: {exc}",
                timed_out=True,
            )

        except Exception as exc:
            return ExecutionResult(
                task_id=action.task_id,
                action_id=action.action_id,
                status=ExecutionStatus.FAILED,
                message=f"Kubernetes execution failed: {exc}",
            )

    def _execute_rollback(
        self,
        action: RollbackAction,
        *,
        cluster: Cluster | None = None,
    ) -> ExecutionResult:
        try:
            apps_api, core_api, _ = self._resolve_apis(action, cluster=cluster)

            rollback_state = self._rollback_state_store.get(
                action.rollback_state_ref,
                tenant_id=action.tenant_id,
            )

            if rollback_state is None and f":{action.tenant_id}:" not in action.rollback_state_ref:
                candidate_ref = action.rollback_state_ref.replace(
                    ":rollback-state",
                    f":{action.tenant_id}:rollback-state",
                )
                rollback_state = self._rollback_state_store.get(
                    candidate_ref,
                    tenant_id=action.tenant_id,
                )

            if rollback_state is None:
                raise ValueError(
                    f"Rollback state not found: "
                    f"{action.rollback_state_ref}"
                )

            if rollback_state.workload_existed:
                if rollback_state.deployment is None:
                    raise ValueError(
                        "Rollback state is missing the previous deployment."
                    )

                apps_api.replace_namespaced_deployment(
                    name=action.workload_name,
                    namespace=action.namespace,
                    body=rollback_state.deployment,
                )

                message = (
                    f"Deployment '{action.workload_name}' "
                    "restored successfully."
                )

            else:
                apps_api.delete_namespaced_deployment(
                    name=action.workload_name,
                    namespace=action.namespace,
                )

                message = (
                    f"Deployment '{action.workload_name}' "
                    "deleted successfully."
                )

            return ExecutionResult(
                task_id=action.task_id,
                action_id=action.action_id,
                status=ExecutionStatus.SUCCEEDED,
                message=message,
            )

        except ApiException as exc:
            return ExecutionResult(
                task_id=action.task_id,
                action_id=action.action_id,
                status=ExecutionStatus.FAILED,
                message=(
                    f"Kubernetes rollback API error "
                    f"({exc.status}): {exc.reason}"
                ),
            )

        except Exception as exc:
            return ExecutionResult(
                task_id=action.task_id,
                action_id=action.action_id,
                status=ExecutionStatus.FAILED,
                message=f"Kubernetes rollback failed: {exc}",
            )

    @classmethod
    def _validate_cluster(cls, action: DeploymentAction | RollbackAction) -> None:
        if action.cluster not in cls.ALLOWED_CLUSTERS and action.cluster != cls.ALLOWED_CLUSTER:
            raise PermissionError(
                f"Cluster '{action.cluster}' is not allowed by "
                f"the Kubernetes executor."
            )

    @classmethod
    def _validate_namespace(cls, action: DeploymentAction | RollbackAction) -> None:
        if action.namespace not in cls.ALLOWED_NAMESPACES:
            raise PermissionError(
                f"Namespace '{action.namespace}' is not allowed by "
                f"the Kubernetes executor."
            )

    @classmethod
    def _validate_replicas(cls, action: DeploymentAction) -> None:
        if action.replicas > cls.MAX_REPLICAS:
            raise PermissionError(
                f"Replica count '{action.replicas}' exceeds the "
                f"maximum allowed value of {cls.MAX_REPLICAS}."
            )

    def _wait_for_readiness(
        self,
        *,
        name: str,
        namespace: str,
        apps_api: client.AppsV1Api | None = None,
    ) -> None:
        import time
        api = apps_api or self._apps_api

        deadline = time.monotonic() + self.READINESS_TIMEOUT_SECONDS

        while time.monotonic() < deadline:
            deployment = api.read_namespaced_deployment(
                name=name,
                namespace=namespace,
            )

            status = deployment.status

            if (
                status is not None
                and status.ready_replicas == deployment.spec.replicas
            ):
                return

            time.sleep(self.READINESS_POLL_SECONDS)

        raise TimeoutError(
            f"Deployment '{name}' did not become ready within "
            f"{self.READINESS_TIMEOUT_SECONDS} seconds."
        )

    def _ensure_namespace(
        self,
        namespace: str,
        core_api: client.CoreV1Api | None = None,
    ) -> None:
        api = core_api or self._core_api
        try:
            api.read_namespace(name=namespace)
        except ApiException as exc:
            if exc.status != 404:
                raise

            namespace_body = client.V1Namespace(
                metadata=client.V1ObjectMeta(
                    name=namespace,
                )
            )

            api.create_namespace(
                body=namespace_body,
            )

    @staticmethod
    def _build_deployment(
        action: DeploymentAction,
    ) -> client.V1Deployment:
        requests = {}
        if action.cpu_request is not None:
            requests["cpu"] = action.cpu_request
        if action.memory_request is not None:
            requests["memory"] = action.memory_request

        limits = {}
        if action.cpu_limit is not None:
            limits["cpu"] = action.cpu_limit
        if action.memory_limit is not None:
            limits["memory"] = action.memory_limit

        resources = client.V1ResourceRequirements(
            requests=requests or None,
            limits=limits or None,
        )

        env = []

        if action.env_vars:
            env.extend(
                client.V1EnvVar(
                    name=name,
                    value=value,
                )
                for name, value in action.env_vars.items()
            )

        if action.secret_refs:
            env.extend(
                client.V1EnvVar(
                    name=secret_ref.key,
                    value_from=client.V1EnvVarSource(
                        secret_key_ref=client.V1SecretKeySelector(
                            name=secret_ref.name,
                            key=secret_ref.key,
                        )
                    ),
                )
                for secret_ref in action.secret_refs
            )

        if not env:
            env = None

        container = client.V1Container(
            name=action.workload_name,
            image=f"{action.image_repository}:{action.image_tag}",
            resources=resources,
            env=env,
        )

        template = client.V1PodTemplateSpec(
            metadata=client.V1ObjectMeta(
                labels={"app": action.workload_name},
            ),
            spec=client.V1PodSpec(
                containers=[container],
            ),
        )

        rolling_update = client.V1RollingUpdateDeployment(
            max_surge=action.max_surge,
            max_unavailable=action.max_unavailable,
        )

        strategy = client.V1DeploymentStrategy(
            type="RollingUpdate" if action.strategy == "ROLLING" else "Recreate",
            rolling_update=rolling_update if action.strategy == "ROLLING" else None,
        )

        spec = client.V1DeploymentSpec(
            replicas=action.replicas,
            selector=client.V1LabelSelector(
                match_labels={"app": action.workload_name},
            ),
            template=template,
            strategy=strategy,
        )

        return client.V1Deployment(
            api_version="apps/v1",
            kind="Deployment",
            metadata=client.V1ObjectMeta(
                name=action.workload_name,
                namespace=action.namespace,
            ),
            spec=spec,
        )
