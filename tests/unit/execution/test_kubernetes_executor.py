from unittest.mock import MagicMock, patch
from jarvis.domain.actions import DeploymentAction,SecretRef

from jarvis.domain.execution import ExecutionStatus
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from kubernetes.client.exceptions import ApiException

def make_action() -> DeploymentAction:
    return DeploymentAction(
        action_id="action-001",
        action_type="kubernetes.deploy_workload",
        schema_version="1.0",
        idempotency_key="task-001:action-001",
        tenant_id="tenant-001",
        task_id="task-001",
        cluster="minikube",
        namespace="jarvis-test",
        workload_name="jarvis-demo",
        image_repository="nginx",
        image_tag="stable",
        replicas=1,
        strategy="ROLLING",
        max_surge=1,
        max_unavailable=0,
        cpu_request="500m",
        cpu_limit="1",
        memory_request="256Mi",
        memory_limit="1Gi",
        requested_by="550e8400-e29b-41d4-a716-446655440000",
    )


@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_creates_deployment(mock_load_config):
    executor = KubernetesExecutor()

    executor._core_api = MagicMock()
    executor._apps_api = MagicMock()

    executor._apps_api.read_namespaced_deployment.side_effect = (
    ApiException(status=404, reason="Not Found")
)
    executor._apps_api.read_namespaced_deployment.side_effect = [
        ApiException(status=404, reason="Not Found"),
        mock_ready_deployment(),
    ]

    result = executor.execute(make_action())

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "created successfully" in result.message

    executor._apps_api.create_namespaced_deployment.assert_called_once()


@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_builds_expected_deployment(mock_load_config):
    executor = KubernetesExecutor()

    action = make_action()

    deployment = executor._build_deployment(action)
    resources = deployment.spec.template.spec.containers[0].resources

    assert resources.requests["cpu"] == "500m"
    assert resources.requests["memory"] == "256Mi"
    assert resources.limits["cpu"] == "1"
    assert resources.limits["memory"] == "1Gi"

    assert deployment.metadata.name == "jarvis-demo"
    assert deployment.spec.replicas == 1
    assert deployment.spec.strategy.type == "RollingUpdate"
    assert deployment.spec.strategy.rolling_update.max_surge == 1
    assert deployment.spec.strategy.rolling_update.max_unavailable == 0
    assert (
        deployment.spec.template.spec.containers[0].image
        == "nginx:stable"
    )
    assert (
        deployment.spec.template.spec.containers[0].name
        == "jarvis-demo"
    )
@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_rejects_unsupported_cluster(mock_load_config):
    executor = KubernetesExecutor()

    action = make_action()
    action.cluster = "production-cluster"

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert "not allowed" in result.message
@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_rejects_unsupported_namespace(mock_load_config):
    executor = KubernetesExecutor()

    action = make_action()
    action.namespace = "kube-system"

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert "not allowed" in result.message
@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_rejects_excessive_replicas(mock_load_config):
    executor = KubernetesExecutor()

    action = make_action()
    action.replicas = 6

    result = executor.execute(action)

    assert result.status == ExecutionStatus.FAILED
    assert "exceeds" in result.message
@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_accepts_maximum_allowed_replicas(mock_load_config):
    
    executor = KubernetesExecutor()

    action = make_action()
    action.replicas = 5

    executor._core_api = MagicMock()
    executor._apps_api = MagicMock()
    executor._apps_api.read_namespaced_deployment.side_effect = [
        mock_ready_deployment(replicas=5),
        mock_ready_deployment(replicas=5),
    ]
    result = executor.execute(action)

    assert result.status != ExecutionStatus.FAILED
def mock_ready_deployment(replicas: int = 1) -> MagicMock:
    deployment = MagicMock()
    deployment.spec.replicas = replicas
    deployment.status.ready_replicas = replicas
    return deployment
@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_patches_existing_deployment(mock_load_config):
    
    executor = KubernetesExecutor()

    executor._core_api = MagicMock()
    executor._apps_api = MagicMock()
    executor._apps_api.read_namespaced_deployment.side_effect = [
        mock_ready_deployment(),
        mock_ready_deployment(),
   ]
    result = executor.execute(make_action())

    assert result.status == ExecutionStatus.SUCCEEDED
    assert "updated successfully" in result.message

    executor._apps_api.patch_namespaced_deployment.assert_called_once()
    executor._apps_api.create_namespaced_deployment.assert_not_called()
@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_returns_failed_when_create_fails(mock_load_config):
    executor = KubernetesExecutor()

    executor._core_api = MagicMock()
    executor._apps_api = MagicMock()

    executor._apps_api.read_namespaced_deployment.side_effect = (
        ApiException(status=404, reason="Not Found")
    )
    executor._apps_api.create_namespaced_deployment.side_effect = (
        ApiException(status=500, reason="Internal Server Error")
    )

    result = executor.execute(make_action())

    assert result.status == ExecutionStatus.FAILED
    assert "Kubernetes API error" in result.message
    assert "500" in result.message
@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_returns_failed_when_patch_fails(mock_load_config):
    executor = KubernetesExecutor()

    executor._core_api = MagicMock()
    executor._apps_api = MagicMock()

    executor._apps_api.patch_namespaced_deployment.side_effect = (
        ApiException(status=500, reason="Internal Server Error")
    )

    result = executor.execute(make_action())

    assert result.status == ExecutionStatus.FAILED
    assert "Kubernetes API error" in result.message
    assert "500" in result.message
@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_waits_until_deployment_is_ready(mock_load_config):
    executor = KubernetesExecutor()

    executor._apps_api = MagicMock()

    deployment = MagicMock()
    deployment.spec.replicas = 1
    deployment.status.ready_replicas = 1

    executor._apps_api.read_namespaced_deployment.return_value = deployment

    executor._wait_for_readiness(
        name="jarvis-demo",
        namespace="jarvis-test",
    )

    executor._apps_api.read_namespaced_deployment.assert_called_once_with(
        name="jarvis-demo",
        namespace="jarvis-test",
    )
@patch(
    "jarvis.execution.kubernetes_executor.config.load_kube_config"
)
def test_executor_readiness_times_out(mock_load_config):
    executor = KubernetesExecutor()

    executor.READINESS_TIMEOUT_SECONDS = 0
    executor._apps_api = MagicMock()

    deployment = MagicMock()
    deployment.spec.replicas = 1
    deployment.status.ready_replicas = 0

    executor._apps_api.read_namespaced_deployment.return_value = deployment

    try:
        executor._wait_for_readiness(
            name="jarvis-demo",
            namespace="jarvis-test",
        )
        assert False, "Expected TimeoutError"
    except TimeoutError as exc:
        assert "did not become ready" in str(exc)
def test_executor_propagates_environment_variables():
    action = make_action()

    action = action.model_copy(
        update={
            "env_vars": {
                "APP_ENV": "staging",
                "LOG_LEVEL": "info",
            }
        }
    )

    deployment = KubernetesExecutor._build_deployment(action)

    container = deployment.spec.template.spec.containers[0]

    assert container.env is not None

    env = {item.name: item.value for item in container.env}

    assert env == {
        "APP_ENV": "staging",
        "LOG_LEVEL": "info",
    }
def test_executor_propagates_secret_references():
    action = make_action()

    action = action.model_copy(
        update={
            "secret_refs": [
                SecretRef(
                    name="payment-secret",
                    key="DATABASE_PASSWORD",
                )
            ]
        }
    )

    deployment = KubernetesExecutor._build_deployment(action)

    container = deployment.spec.template.spec.containers[0]

    assert container.env is not None

    assert len(container.env) == 1

    secret_env = container.env[0]

    assert secret_env.name == "DATABASE_PASSWORD"
    assert secret_env.value is None
    assert secret_env.value_from is not None

    assert secret_env.value_from.secret_key_ref is not None
    assert secret_env.value_from.secret_key_ref.name == "payment-secret"
    assert secret_env.value_from.secret_key_ref.key == "DATABASE_PASSWORD"
def test_executor_propagates_environment_variables_and_secret_references():
    action = make_action()

    action = action.model_copy(
        update={
            "env_vars": {
                "APP_ENV": "staging",
            },
            "secret_refs": [
                SecretRef(
                    name="payment-secret",
                    key="DATABASE_PASSWORD",
                )
            ],
        }
    )

    deployment = KubernetesExecutor._build_deployment(action)

    container = deployment.spec.template.spec.containers[0]

    assert container.env is not None
    assert len(container.env) == 2

    normal_env = next(
        item for item in container.env
        if item.name == "APP_ENV"
    )
    secret_env = next(
        item for item in container.env
        if item.name == "DATABASE_PASSWORD"
    )

    assert normal_env.value == "staging"
    assert normal_env.value_from is None

    assert secret_env.value is None
    assert secret_env.value_from is not None
    assert secret_env.value_from.secret_key_ref is not None
    assert secret_env.value_from.secret_key_ref.name == "payment-secret"
    assert secret_env.value_from.secret_key_ref.key == "DATABASE_PASSWORD"