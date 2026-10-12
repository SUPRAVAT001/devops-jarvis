#!/usr/bin/env python3
"""
M8 Phase 2 — Real Data-Plane Verification Script.

Executes controlled data-plane traffic verification against an isolated test workload
in the 'jarvis-test' namespace on Minikube:
1. Deploys isolated primary workload 'canary-routing-probe' (returns 'WORKLOAD_STABLE').
2. Deploys isolated primary Service and primary Ingress with host 'canary-routing-probe.jarvis.local'.
3. Deploys isolated shadow canary workload 'canary-routing-probe-canary' (returns 'WORKLOAD_CANARY').
4. Dispatches governed ConfigureTrafficRoutingAction (target_weight=25.0%) via ExecutionController.
5. Verifies control-plane configuration read-back via Kubernetes API (annotations: canary=true, canary-weight=25).
6. Generates N=100 bounded data-plane HTTP requests to Minikube Ingress (192.168.49.2) with Host header.
7. Measures empirical distribution: stable count, canary count, observed fraction, test duration.
8. Evaluates statistical tolerance bounds (target 25% +/- 15%).
9. Dispatches governed ConfigureTrafficRoutingAction (target_weight=0.0%) to reset traffic.
10. Generates N=30 probe requests to confirm 100% stable routing post-reset.
11. Cleans up isolated test resources from 'jarvis-test'.
"""

import json
import logging
import time
import urllib.request
from datetime import datetime, timezone
from unittest.mock import MagicMock
from uuid import uuid4

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from jarvis.canary.routing import (
    NginxIngressCanaryAdapter,
    RoutingContext,
    RoutingVerificationResult,
    RoutingVerificationStatus,
)
from jarvis.domain.actions import ConfigureTrafficRoutingAction
from jarvis.domain.execution import ExecutionRequest, ExecutionStatus
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.rollback_state import InMemoryRollbackStateStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("m8-phase2-verification")

NAMESPACE = "jarvis-test"
WORKLOAD_NAME = "canary-routing-probe"
CANARY_NAME = "canary-routing-probe-canary"
INGRESS_HOST = "canary-routing-probe.jarvis.local"
MINIKUBE_IP = "192.168.49.2"
TARGET_WEIGHT = 25.0
PROBE_COUNT = 100
STATISTICAL_TOLERANCE = 15.0  # +/- 15% tolerance for N=100 binomial samples (p=0.25, 3*sigma ~ 13%)


def setup_k8s_clients():
    config.load_kube_config()
    apps_api = client.AppsV1Api()
    core_api = client.CoreV1Api()
    networking_api = client.NetworkingV1Api()
    return apps_api, core_api, networking_api


def deploy_isolated_test_workload(apps_api, core_api, networking_api):
    logger.info("Setting up isolated primary workload in namespace '%s'...", NAMESPACE)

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
        logger.info("Created primary deployment '%s'", WORKLOAD_NAME)
    except ApiException as exc:
        if exc.status == 409:
            apps_api.patch_namespaced_deployment(name=WORKLOAD_NAME, namespace=NAMESPACE, body=primary_dep)
            logger.info("Patched existing primary deployment '%s'", WORKLOAD_NAME)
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
        logger.info("Created primary service '%s'", WORKLOAD_NAME)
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
        logger.info("Created primary Ingress '%s'", WORKLOAD_NAME)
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
        logger.info("Created canary deployment '%s'", CANARY_NAME)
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
        logger.info("Created canary service '%s'", CANARY_NAME)
    except ApiException as exc:
        if exc.status != 409:
            raise

    # Wait for readiness
    logger.info("Waiting for pods to report ready replicas...")
    for _ in range(60):
        try:
            p_dep = apps_api.read_namespaced_deployment(name=WORKLOAD_NAME, namespace=NAMESPACE)
            c_dep = apps_api.read_namespaced_deployment(name=CANARY_NAME, namespace=NAMESPACE)
            p_ready = (p_dep.status.ready_replicas or 0) if p_dep.status else 0
            c_ready = (c_dep.status.ready_replicas or 0) if c_dep.status else 0
            if p_ready >= 1 and c_ready >= 1:
                logger.info("Both primary and canary workloads are READY (1/1 replicas each).")
                break
        except Exception:
            pass
        time.sleep(1)
    else:
        raise TimeoutError("Workloads failed to become ready within deadline.")


def send_probe_request(url: str, host_header: str) -> str:
    """Send a single HTTP probe request and return response body."""
    req = urllib.request.Request(url, headers={"Host": host_header})
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.read().decode("utf-8").strip()


def run_data_plane_probes(n_requests: int = PROBE_COUNT, expect_canary: bool = True) -> dict:
    """Send bounded test traffic and measure responses."""
    probe_url = f"http://{MINIKUBE_IP}/"
    stable_count = 0
    canary_count = 0
    errors = []

    # Warmup probe: wait until ingress data-plane syncs and returns expected route
    logger.info("Warming up probes and waiting for Ingress reload to activate...")
    for attempt in range(40):
        try:
            resp = send_probe_request(probe_url, INGRESS_HOST)
            if expect_canary and "WORKLOAD_CANARY" in resp:
                logger.info("Canary route confirmed active on data plane after attempt %d.", attempt + 1)
                break
            elif not expect_canary and "WORKLOAD_STABLE" in resp:
                if attempt >= 5:  # Confirmed stable over multiple checks
                    break
        except Exception:
            pass
        time.sleep(0.3)
    else:
        logger.warning("Warmup completed deadline without seeing expected response pattern.")

    start_time = time.perf_counter()
    for i in range(n_requests):
        try:
            body = send_probe_request(probe_url, INGRESS_HOST)
            if "WORKLOAD_CANARY" in body:
                canary_count += 1
            elif "WORKLOAD_STABLE" in body:
                stable_count += 1
            else:
                errors.append(f"Unexpected response: {body[:64]}")
        except Exception as exc:
            errors.append(f"Request {i+1} failed: {exc}")
        # Small delay between probes
        time.sleep(0.02)

    duration = time.perf_counter() - start_time
    total = stable_count + canary_count

    return {
        "total_requests": n_requests,
        "completed_requests": total,
        "stable_count": stable_count,
        "canary_count": canary_count,
        "observed_traffic_fraction": (canary_count / total * 100.0) if total > 0 else 0.0,
        "test_duration_seconds": round(duration, 3),
        "errors": errors,
    }


def teardown_isolated_test_workload(apps_api, core_api, networking_api):
    logger.info("Cleaning up isolated test resources from '%s'...", NAMESPACE)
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
    logger.info("Cleaned up isolated test workload.")


def main():
    logger.info("=== Starting M8 Phase 2 Ingress Routing & Data-Plane Verification ===")
    apps_api, core_api, networking_api = setup_k8s_clients()

    # Step 1: Preflight check via NginxIngressCanaryAdapter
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

    adapter = NginxIngressCanaryAdapter()
    preflight = adapter.validate_preflight(context)
    logger.info("Preflight validation result: valid=%s, capability=%s", preflight.is_valid, preflight.capability)
    assert preflight.is_valid, f"Preflight failed: {preflight.reasons}"

    # Step 2: Deploy isolated test workloads
    deploy_isolated_test_workload(apps_api, core_api, networking_api)

    try:
        # Step 3: Governed actuation through ExecutionController
        rollback_store = InMemoryRollbackStateStore()
        executor = KubernetesExecutor(
            rollback_state_store=rollback_store,
            allow_live_canary_actuation=True,  # Explicitly authorized for isolated test execution
        )

        task_repo = MagicMock()
        task_1 = Task(task_id="tsk-m8-phase2-route", tenant_id="tenant-system", user_id="u-system")
        task_1.state = TaskState.EXECUTING
        task_2 = Task(task_id="tsk-m8-phase2-reset", tenant_id="tenant-system", user_id="u-system")
        task_2.state = TaskState.EXECUTING
        task_repo.get.side_effect = lambda tid, tenant_id=None: task_1 if tid == "tsk-m8-phase2-route" else task_2

        idempotency_store = MagicMock()
        idempotency_store.get.return_value = None

        controller = ExecutionController(
            executor=executor,
            idempotency_store=idempotency_store,
            task_repository=task_repo,
        )

        action = adapter.build_routing_action(
            context=context,
            target_weight=TARGET_WEIGHT,
            task_id="tsk-m8-phase2-route",
            idempotency_key=f"minikube:{uuid4().hex[:8]}:route-25",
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
                reasons=["Governed M8 Phase 2 live routing verification authorized"],
                policy="m8_phase2_isolated_test",
            ),
        )

        logger.info("Executing governed ConfigureTrafficRoutingAction (target_weight=%.1f%%)...", TARGET_WEIGHT)
        exec_res = controller.execute(exec_req)
        logger.info("Actuation outcome: status=%s, message='%s'", exec_res.status, exec_res.message)
        assert exec_res.status == ExecutionStatus.SUCCEEDED, f"Actuation failed: {exec_res.message}"

        # Step 4: Control-Plane Configuration Verification
        logger.info("Verifying control-plane Ingress configuration via Kubernetes API...")
        canary_ing = networking_api.read_namespaced_ingress(name=f"{WORKLOAD_NAME}-canary", namespace=NAMESPACE)
        annotations = canary_ing.metadata.annotations or {}
        configured_canary = annotations.get("nginx.ingress.kubernetes.io/canary")
        configured_weight = annotations.get("nginx.ingress.kubernetes.io/canary-weight")
        logger.info("Observed Ingress annotations: canary=%s, canary-weight=%s", configured_canary, configured_weight)
        assert configured_canary == "true", "Annotation 'canary' is not true!"
        assert configured_weight == str(int(TARGET_WEIGHT)), f"Expected canary-weight '{int(TARGET_WEIGHT)}', got '{configured_weight}'"

        # Step 5: Real Data-Plane Traffic Verification
        logger.info("Generating N=%d bounded test requests to http://%s/ with Host: %s ...", PROBE_COUNT, MINIKUBE_IP, INGRESS_HOST)
        probe_results = run_data_plane_probes(n_requests=PROBE_COUNT)

        logger.info("=== Data-Plane Traffic Verification Results ===")
        logger.info("Total Requests:              %d", probe_results["total_requests"])
        logger.info("Stable Requests (Baseline):  %d (%.1f%%)", probe_results["stable_count"], probe_results["stable_count"] / probe_results["total_requests"] * 100.0)
        logger.info("Canary Requests:             %d (%.1f%%)", probe_results["canary_count"], probe_results["canary_count"] / probe_results["total_requests"] * 100.0)
        logger.info("Requested Weight:            %.1f%%", TARGET_WEIGHT)
        logger.info("Observed Traffic Fraction:   %.1f%%", probe_results["observed_traffic_fraction"])
        logger.info("Test Duration:               %.3f seconds", probe_results["test_duration_seconds"])
        logger.info("Unexpected Errors:           %d", len(probe_results["errors"]))

        # Step 6: Statistical Tolerance Evaluation
        diff = abs(probe_results["observed_traffic_fraction"] - TARGET_WEIGHT)
        logger.info("Statistical Deviation from Target: %.1f%% (Allowed Tolerance: +/-%.1f%%)", diff, STATISTICAL_TOLERANCE)
        assert diff <= STATISTICAL_TOLERANCE, (
            f"Observed canary fraction {probe_results['observed_traffic_fraction']:.1f}% "
            f"exceeds tolerance +/-{STATISTICAL_TOLERANCE}% from target {TARGET_WEIGHT}%"
        )
        assert probe_results["canary_count"] > 0, "Zero requests reached canary workload!"
        assert probe_results["stable_count"] > 0, "Zero requests reached stable workload!"

        # Step 7: Adapter Verification Integration
        adapter_with_reader = NginxIngressCanaryAdapter(
            ingress_reader=lambda name, ns: networking_api.read_namespaced_ingress(name=name, namespace=ns),
            data_plane_prober=lambda ctx, target: {
                "sample_count": probe_results["completed_requests"],
                "stable_count": probe_results["stable_count"],
                "canary_count": probe_results["canary_count"],
                "duration": probe_results["test_duration_seconds"],
                "error": None,
            },
        )
        verif_res = adapter_with_reader.verify_routing(context, target_weight=TARGET_WEIGHT, probe_data_plane=True)
        logger.info("Adapter verify_routing outcome: status=%s, data_plane_verified=%s, observed=%.1f%%",
                    verif_res.status, verif_res.data_plane_verified, verif_res.observed_traffic_fraction)
        assert verif_res.status == RoutingVerificationStatus.VERIFIED
        assert verif_res.data_plane_verified is True
        assert verif_res.is_data_plane_verified is True

        # Step 8: Governed Reset to 0% (Teardown Routing)
        logger.info("Resetting traffic routing to 0.0%% canary (100%% baseline)...")
        reset_action = adapter.build_routing_action(
            context=context,
            target_weight=0.0,
            task_id="tsk-m8-phase2-reset",
            idempotency_key=f"minikube:{uuid4().hex[:8]}:route-0",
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
                reasons=["Governed M8 Phase 2 live routing reset authorized"],
                policy="m8_phase2_isolated_test",
            ),
        )
        reset_res = controller.execute(reset_req)
        logger.info("Reset outcome: status=%s, message='%s'", reset_res.status, reset_res.message)
        assert reset_res.status == ExecutionStatus.SUCCEEDED

        # Step 9: Verify 100% traffic on baseline after reset
        # Allow NGINX Ingress controller reload window to flush the deleted canary route
        time.sleep(3)
        logger.info("Probing traffic after reset to 0%% (N=30 requests)...")
        post_reset_probes = run_data_plane_probes(n_requests=30, expect_canary=False)
        logger.info("Post-reset Stable Count: %d, Canary Count: %d", post_reset_probes["stable_count"], post_reset_probes["canary_count"])
        assert post_reset_probes["canary_count"] == 0, f"Expected 0 canary requests after reset, got {post_reset_probes['canary_count']}"
        assert post_reset_probes["stable_count"] == 30, f"Expected 30 stable requests, got {post_reset_probes['stable_count']}"

        report = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "status": "DATA_PLANE_VERIFIED",
            "cluster": "minikube",
            "namespace": NAMESPACE,
            "workload": WORKLOAD_NAME,
            "canary_workload": CANARY_NAME,
            "ingress_host": INGRESS_HOST,
            "minikube_ip": MINIKUBE_IP,
            "control_plane": {
                "requested_weight": TARGET_WEIGHT,
                "configured_weight": float(configured_weight),
                "canary_annotation": configured_canary,
                "canary_weight_annotation": configured_weight,
            },
            "data_plane": probe_results,
            "post_reset_traffic": {
                "requested_weight": 0.0,
                "stable_count": post_reset_probes["stable_count"],
                "canary_count": post_reset_probes["canary_count"],
            },
        }

        print("\n" + "=" * 60)
        print("M8 PHASE 2 DATA-PLANE VERIFICATION REPORT")
        print("=" * 60)
        print(json.dumps(report, indent=2))
        print("=" * 60 + "\n")

    finally:
        teardown_isolated_test_workload(apps_api, core_api, networking_api)


if __name__ == "__main__":
    main()
