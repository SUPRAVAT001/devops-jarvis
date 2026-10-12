"""
M8 Phase 2 — Real Data-Plane Ingress Routing Integration Test.

Verifies:
1. NGINX Ingress controller capability discovery on Minikube.
2. Governed execution of ConfigureTrafficRoutingAction through ExecutionController.
3. Control-plane verification: Ingress annotation read-back via Kubernetes API.
4. Data-plane verification: Real HTTP traffic generation (N=100 requests) against Minikube Ingress.
5. Empirical traffic splitting measurement: stable vs canary distribution within statistical tolerance (+/-15%).
6. Governed traffic reset to 0% and data-plane confirmation of 100% baseline traffic.
7. Clean lifecycle teardown of isolated test resources in 'jarvis-test'.
"""

import time
import urllib.request
from uuid import uuid4
import pytest

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from jarvis.canary.routing import (
    NginxIngressCanaryAdapter,
    RoutingContext,
    RoutingVerificationStatus,
)
from jarvis.domain.actions import ConfigureTrafficRoutingAction
from jarvis.domain.execution import ExecutionRequest, ExecutionStatus
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.rollback_state import InMemoryRollbackStateStore

NAMESPACE = "jarvis-test"
WORKLOAD_NAME = "canary-routing-probe-test"
CANARY_NAME = "canary-routing-probe-test-canary"
INGRESS_HOST = "canary-routing-probe-test.jarvis.local"
MINIKUBE_IP = "192.168.49.2"
TARGET_WEIGHT = 25.0
PROBE_COUNT = 100
STATISTICAL_TOLERANCE = 15.0


def is_minikube_ingress_ready() -> bool:
    """Check if Minikube and NGINX Ingress controller are reachable."""
    try:
        config.load_kube_config()
        networking_api = client.NetworkingV1Api()
        classes = networking_api.list_ingress_class().items
        if not any(cls.metadata.name == "nginx" for cls in classes):
            return False
        # Verify port 80 connects
        req = urllib.request.Request(f"http://{MINIKUBE_IP}/", headers={"Host": "probe.test"})
        with urllib.request.urlopen(req, timeout=3) as _:
            pass
        return True
    except urllib.error.HTTPError as exc:
        # 404 Not Found from NGINX ingress controller confirms it is actively listening
        return exc.code == 404
    except Exception:
        return False


minikube_ingress_available = is_minikube_ingress_ready()


def send_probe(url: str, host: str) -> str:
    req = urllib.request.Request(url, headers={"Host": host})
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.read().decode("utf-8").strip()


@pytest.mark.skipif(not minikube_ingress_available, reason="Minikube NGINX Ingress controller not reachable")
def test_m8_real_data_plane_routing_actuation_and_verification():
    """Execute end-to-end governed Ingress routing and measure live traffic splitting."""
    config.load_kube_config()
    apps_api = client.AppsV1Api()
    core_api = client.CoreV1Api()
    networking_api = client.NetworkingV1Api()

    # Preflight capability check
    adapter = NginxIngressCanaryAdapter()
    context = RoutingContext(
        tenant_id="tenant-system",
        workload_name=WORKLOAD_NAME,
        canary_workload_name=CANARY_NAME,
        namespace=NAMESPACE,
        cluster="minikube",
        environment="development",
        requested_weight=TARGET_WEIGHT,
        metadata={"ingress_host": INGRESS_HOST, "service_port": 80},
    )

    preflight = adapter.validate_preflight(context)
    assert preflight.is_valid, f"Preflight failed: {preflight.reasons}"

    # Setup isolated test workloads in jarvis-test
    # 1. Primary Deployment
    primary_dep = client.V1Deployment(
        api_version="apps/v1",
        kind="Deployment",
        metadata=client.V1ObjectMeta(
            name=WORKLOAD_NAME,
            namespace=NAMESPACE,
            labels={"app": WORKLOAD_NAME, "role": "primary", "jarvis.io/tenant": "tenant-system"},
        ),
        spec=client.V1DeploymentSpec(
            replicas=1,
            selector=client.V1LabelSelector(match_labels={"app": WORKLOAD_NAME, "role": "primary"}),
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(labels={"app": WORKLOAD_NAME, "role": "primary"}),
                spec=client.V1PodSpec(
                    containers=[
                        client.V1Container(
                            name=WORKLOAD_NAME,
                            image="nginx:alpine",
                            image_pull_policy="IfNotPresent",
                            command=[
                                "/bin/sh",
                                "-c",
                                "echo 'WORKLOAD_STABLE' > /usr/share/nginx/html/index.html && nginx -g 'daemon off;'",
                            ],
                            ports=[client.V1ContainerPort(container_port=80)],
                        )
                    ]
                ),
            ),
        ),
    )
    try:
        apps_api.create_namespaced_deployment(namespace=NAMESPACE, body=primary_dep)
    except ApiException as exc:
        if exc.status == 409:
            apps_api.patch_namespaced_deployment(name=WORKLOAD_NAME, namespace=NAMESPACE, body=primary_dep)
        else:
            raise

    # 2. Primary Service
    primary_svc = client.V1Service(
        api_version="v1",
        kind="Service",
        metadata=client.V1ObjectMeta(
            name=WORKLOAD_NAME,
            namespace=NAMESPACE,
            labels={"app": WORKLOAD_NAME, "role": "primary"},
        ),
        spec=client.V1ServiceSpec(
            selector={"app": WORKLOAD_NAME, "role": "primary"},
            ports=[client.V1ServicePort(port=80, target_port=80, protocol="TCP")],
        ),
    )
    try:
        core_api.create_namespaced_service(namespace=NAMESPACE, body=primary_svc)
    except ApiException as exc:
        if exc.status != 409:
            raise

    # 3. Primary Ingress
    primary_ing = client.V1Ingress(
        api_version="networking.k8s.io/v1",
        kind="Ingress",
        metadata=client.V1ObjectMeta(
            name=WORKLOAD_NAME,
            namespace=NAMESPACE,
        ),
        spec=client.V1IngressSpec(
            ingress_class_name="nginx",
            rules=[
                client.V1IngressRule(
                    host=INGRESS_HOST,
                    http=client.V1HTTPIngressRuleValue(
                        paths=[
                            client.V1HTTPIngressPath(
                                path="/",
                                path_type="Prefix",
                                backend=client.V1IngressBackend(
                                    service=client.V1IngressServiceBackend(
                                        name=WORKLOAD_NAME,
                                        port=client.V1ServiceBackendPort(number=80),
                                    )
                                ),
                            )
                        ]
                    ),
                )
            ],
        ),
    )
    try:
        networking_api.create_namespaced_ingress(namespace=NAMESPACE, body=primary_ing)
    except ApiException as exc:
        if exc.status != 409:
            raise

    # 4. Canary Deployment
    canary_dep = client.V1Deployment(
        api_version="apps/v1",
        kind="Deployment",
        metadata=client.V1ObjectMeta(
            name=CANARY_NAME,
            namespace=NAMESPACE,
            labels={"app": WORKLOAD_NAME, "role": "canary", "jarvis.io/tenant": "tenant-system"},
        ),
        spec=client.V1DeploymentSpec(
            replicas=1,
            selector=client.V1LabelSelector(match_labels={"app": WORKLOAD_NAME, "role": "canary"}),
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(labels={"app": WORKLOAD_NAME, "role": "canary"}),
                spec=client.V1PodSpec(
                    containers=[
                        client.V1Container(
                            name=CANARY_NAME,
                            image="nginx:alpine",
                            image_pull_policy="IfNotPresent",
                            command=[
                                "/bin/sh",
                                "-c",
                                "echo 'WORKLOAD_CANARY' > /usr/share/nginx/html/index.html && nginx -g 'daemon off;'",
                            ],
                            ports=[client.V1ContainerPort(container_port=80)],
                        )
                    ]
                ),
            ),
        ),
    )
    try:
        apps_api.create_namespaced_deployment(namespace=NAMESPACE, body=canary_dep)
    except ApiException as exc:
        if exc.status == 409:
            apps_api.patch_namespaced_deployment(name=CANARY_NAME, namespace=NAMESPACE, body=canary_dep)
        else:
            raise

    # 5. Canary Service
    canary_svc = client.V1Service(
        api_version="v1",
        kind="Service",
        metadata=client.V1ObjectMeta(
            name=CANARY_NAME,
            namespace=NAMESPACE,
            labels={"app": WORKLOAD_NAME, "role": "canary"},
        ),
        spec=client.V1ServiceSpec(
            selector={"app": WORKLOAD_NAME, "role": "canary"},
            ports=[client.V1ServicePort(port=80, target_port=80, protocol="TCP")],
        ),
    )
    try:
        core_api.create_namespaced_service(namespace=NAMESPACE, body=canary_svc)
    except ApiException as exc:
        if exc.status != 409:
            raise

    try:
        # Wait for readiness
        for _ in range(60):
            p_dep = apps_api.read_namespaced_deployment(name=WORKLOAD_NAME, namespace=NAMESPACE)
            c_dep = apps_api.read_namespaced_deployment(name=CANARY_NAME, namespace=NAMESPACE)
            p_ready = (p_dep.status.ready_replicas or 0) if p_dep.status else 0
            c_ready = (c_dep.status.ready_replicas or 0) if c_dep.status else 0
            if p_ready >= 1 and c_ready >= 1:
                break
            time.sleep(1)
        else:
            pytest.fail("Workloads failed to report ready replicas.")

        # Governed Execution through ExecutionController
        rollback_store = InMemoryRollbackStateStore()
        executor = KubernetesExecutor(
            rollback_state_store=rollback_store,
            allow_live_canary_actuation=True,
        )

        task = Task(task_id="tsk-integ-route", tenant_id="tenant-system", user_id="u-sys")
        task.state = TaskState.EXECUTING
        task_repo = client.ApiClient()  # dummy
        task_repo_mock = type("MockTaskRepo", (), {"get": lambda self, tid, tenant_id=None: task})()
        idempotency_mock = type(
            "MockIdempotencyStore",
            (),
            {"get": lambda self, k, tenant_id=None: None, "save": lambda self, *a, **k: None},
        )()

        controller = ExecutionController(
            executor=executor,
            idempotency_store=idempotency_mock,
            task_repository=task_repo_mock,
        )

        action = adapter.build_routing_action(
            context=context,
            target_weight=TARGET_WEIGHT,
            task_id="tsk-integ-route",
            idempotency_key=f"minikube:{uuid4().hex[:8]}:integ-route",
            requested_by=uuid4(),
        )

        exec_req = ExecutionRequest(
            task_id=action.task_id,
            action=action,
            cluster="minikube",
            tenant_id="tenant-system",
            task_state="IN_PROGRESS",
            policy_decision=PolicyDecision(
                decision=PolicyDecisionType.ALLOW,
                reasons=["Governed integration test authorization"],
                policy="m8_integration_test",
            ),
        )

        res = controller.execute(exec_req)
        assert res.status == ExecutionStatus.SUCCEEDED
        assert "25.0%" in res.message

        # Control Plane Read-back verification
        canary_ing = networking_api.read_namespaced_ingress(name=f"{WORKLOAD_NAME}-canary", namespace=NAMESPACE)
        annotations = canary_ing.metadata.annotations or {}
        assert annotations.get("nginx.ingress.kubernetes.io/canary") == "true"
        assert annotations.get("nginx.ingress.kubernetes.io/canary-weight") == "25"

        # Warmup and wait for Ingress reload to activate
        probe_url = f"http://{MINIKUBE_IP}/"
        for _ in range(40):
            try:
                resp = send_probe(probe_url, INGRESS_HOST)
                if "WORKLOAD_CANARY" in resp:
                    break
            except Exception:
                pass
            time.sleep(0.3)
        else:
            pytest.fail("Ingress reload did not activate canary endpoint within deadline.")

        # Data-plane traffic probing: N=100 requests
        stable_count = 0
        canary_count = 0
        for _ in range(PROBE_COUNT):
            body = send_probe(probe_url, INGRESS_HOST)
            if "WORKLOAD_CANARY" in body:
                canary_count += 1
            elif "WORKLOAD_STABLE" in body:
                stable_count += 1
            time.sleep(0.01)

        total_probes = stable_count + canary_count
        assert total_probes == PROBE_COUNT
        observed_fraction = (canary_count / total_probes) * 100.0

        # Statistical tolerance evaluation (+/-15% around 25%)
        assert abs(observed_fraction - TARGET_WEIGHT) <= STATISTICAL_TOLERANCE
        assert canary_count > 0, "No requests reached canary workload!"
        assert stable_count > 0, "No requests reached stable workload!"

        # Adapter verification result
        adapter_res = adapter.verify_routing(
            context,
            target_weight=TARGET_WEIGHT,
            probe_data_plane=True,
            tolerance=STATISTICAL_TOLERANCE,
        )
        assert adapter_res.status == RoutingVerificationStatus.VERIFIED
        assert adapter_res.configured_weight == 25.0

        # Reset routing to 0% (teardown routing)
        reset_action = adapter.build_routing_action(
            context=context,
            target_weight=0.0,
            task_id="tsk-integ-reset",
            idempotency_key=f"minikube:{uuid4().hex[:8]}:integ-reset",
            requested_by=uuid4(),
        )
        reset_req = ExecutionRequest(
            task_id=reset_action.task_id,
            action=reset_action,
            cluster="minikube",
            tenant_id="tenant-system",
            task_state="IN_PROGRESS",
            policy_decision=PolicyDecision(
                decision=PolicyDecisionType.ALLOW,
                reasons=["Governed integration test reset authorization"],
                policy="m8_integration_test",
            ),
        )
        reset_res = controller.execute(reset_req)
        assert reset_res.status == ExecutionStatus.SUCCEEDED

        # Wait for reload to deactivate canary endpoint
        for _ in range(40):
            try:
                body = send_probe(probe_url, INGRESS_HOST)
                if "WORKLOAD_CANARY" not in body:
                    # Confirm stable over multiple consecutive checks
                    stable_streak = 0
                    for _ in range(5):
                        if "WORKLOAD_STABLE" in send_probe(probe_url, INGRESS_HOST):
                            stable_streak += 1
                        time.sleep(0.1)
                    if stable_streak == 5:
                        break
            except Exception:
                pass
            time.sleep(0.3)

        post_stable = 0
        post_canary = 0
        for _ in range(30):
            body = send_probe(probe_url, INGRESS_HOST)
            if "WORKLOAD_CANARY" in body:
                post_canary += 1
            elif "WORKLOAD_STABLE" in body:
                post_stable += 1
            time.sleep(0.01)

        assert post_canary == 0, f"Expected 0 canary requests post-reset, got {post_canary}"
        assert post_stable == 30, f"Expected 30 stable requests post-reset, got {post_stable}"

    finally:
        # Teardown test resources cleanly
        for ing in [f"{WORKLOAD_NAME}-canary", WORKLOAD_NAME]:
            try:
                networking_api.delete_namespaced_ingress(name=ing, namespace=NAMESPACE)
            except Exception:
                pass
        for svc in [CANARY_NAME, WORKLOAD_NAME]:
            try:
                core_api.delete_namespaced_service(name=svc, namespace=NAMESPACE)
            except Exception:
                pass
        for dep in [CANARY_NAME, WORKLOAD_NAME]:
            try:
                apps_api.delete_namespaced_deployment(name=dep, namespace=NAMESPACE)
            except Exception:
                pass
