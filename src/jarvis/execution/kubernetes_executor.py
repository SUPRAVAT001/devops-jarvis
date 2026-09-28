from typing import Any

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from jarvis.execution.rollback_state import RollbackState, RollbackStateStore
from jarvis.domain.actions import DeploymentAction,SecretRef,RollbackAction
from jarvis.domain.execution import ExecutionResult, ExecutionStatus


class KubernetesExecutor:
    ALLOWED_CLUSTER = "minikube"
    ALLOWED_NAMESPACES = {"development", "staging", "jarvis-test"}
    MAX_REPLICAS = 5
    READINESS_TIMEOUT_SECONDS = 60
    READINESS_POLL_SECONDS = 2
    """
    Executes validated DeploymentAction objects against Kubernetes.

    This class does not perform authorization. The ExecutionController
    must be the component that calls it.
    """

    def __init__(self, rollback_state_store: RollbackStateStore) -> None:
        config.load_kube_config()
        self._apps_api = client.AppsV1Api()
        self._core_api = client.CoreV1Api()
        self._api_client = client.ApiClient()
        self._rollback_state_store = rollback_state_store

    def _serialize_deployment(self, deployment: Any) -> dict[str, Any]:
        if hasattr(deployment, "to_dict"):
            raw = deployment.to_dict()
        elif isinstance(deployment, dict):
            raw = deployment
        else:
            raw = deployment
        return self._api_client.sanitize_for_serialization(raw)

    def execute(self, action: DeploymentAction | RollbackAction) -> ExecutionResult:
        """
        Create or update a Kubernetes Deployment.
        """
        if isinstance(action, RollbackAction):
            return self._execute_rollback(action)

        try:
            self._validate_cluster(action)
            self._validate_namespace(action)
            self._validate_replicas(action)
            self._ensure_namespace(action.namespace)

            deployment = self._build_deployment(action)

            try:
                existing_deployment = self._apps_api.read_namespaced_deployment(
                    name=action.workload_name,
                    namespace=action.namespace,
                )

                self._rollback_state_store.save(
                    RollbackState(
                        state_ref=(
                            f"{action.task_id}:{action.action_id}:{action.tenant_id}:rollback-state"
                        ),
                        workload_existed=True,
                        deployment=self._serialize_deployment(existing_deployment),
                    ),
                    tenant_id=action.tenant_id,
                )

                self._apps_api.patch_namespaced_deployment(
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

                self._apps_api.create_namespaced_deployment(
                    namespace=action.namespace,
                    body=deployment,
                )

                message = (
                    f"Deployment '{action.workload_name}' created successfully."
                )

            self._wait_for_readiness(
                    name=action.workload_name,
                    namespace=action.namespace,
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
    ) -> ExecutionResult:
        try:
            self._validate_cluster(action)
            self._validate_namespace(action)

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

                self._apps_api.replace_namespaced_deployment(
                    name=action.workload_name,
                    namespace=action.namespace,
                    body=rollback_state.deployment,
                )

                message = (
                    f"Deployment '{action.workload_name}' "
                    "restored successfully."
                )

            else:
                self._apps_api.delete_namespaced_deployment(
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
    def _validate_cluster(cls, action: DeploymentAction) -> None:
        if action.cluster != cls.ALLOWED_CLUSTER:
            raise PermissionError(
                f"Cluster '{action.cluster}' is not allowed by "
                f"the Kubernetes executor."
            )
    @classmethod
    def _validate_namespace(cls, action: DeploymentAction) -> None:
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
    ) -> None:
        import time

        deadline = time.monotonic() + self.READINESS_TIMEOUT_SECONDS

        while time.monotonic() < deadline:
            deployment = self._apps_api.read_namespaced_deployment(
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
    def _ensure_namespace(self, namespace: str) -> None:
        try:
            self._core_api.read_namespace(name=namespace)
        except ApiException as exc:
            if exc.status != 404:
                raise

            namespace_body = client.V1Namespace(
                metadata=client.V1ObjectMeta(
                    name=namespace,
                )
            )

            self._core_api.create_namespace(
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

        pod_spec = client.V1PodSpec(
            containers=[container],
        )

        pod_template = client.V1PodTemplateSpec(
            metadata=client.V1ObjectMeta(
                labels={
                    "app": action.workload_name,
                }
            ),
            spec=pod_spec,
        )

        selector = client.V1LabelSelector(
            match_labels={
                "app": action.workload_name,
            }
        )

        rolling_update = client.V1RollingUpdateDeployment(
            max_surge=action.max_surge,
            max_unavailable=action.max_unavailable,
        )

        kubernetes_strategy_type = {
            "ROLLING": "RollingUpdate",
            "RECREATE": "Recreate",
        }[action.strategy]

        strategy = client.V1DeploymentStrategy(
            type=kubernetes_strategy_type,
            rolling_update=rolling_update if action.strategy == "ROLLING" else None,
        )

        deployment_spec = client.V1DeploymentSpec(
            replicas=action.replicas,
            selector=selector,
            template=pod_template,
            strategy=strategy,
        )

        return client.V1Deployment(
            metadata=client.V1ObjectMeta(
                name=action.workload_name,
            ),
            spec=deployment_spec,
        )
