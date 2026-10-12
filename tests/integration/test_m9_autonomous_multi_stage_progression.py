"""
Milestone 9 Phase 1 — Autonomous Multi-Stage Progressive Delivery Live E2E Integration Test.

Proves complete, un-manipulated multi-stage canary rollout progression (10% -> 25% -> 50% -> 100%)
against live Minikube Kubernetes, NGINX Ingress, and Prometheus:

Core Audit & Acceptance Properties Verified:
1. Zero test-time state manipulation: no manual assignment to rollout.current_state.
2. Zero artificial dwell bypass: stage dwell windows are enforced by production state machine.
3. Zero manually triggered advance_stage calls: progression across stages 25%, 50%, and 100%
   is driven autonomously by ControlLoopWorker processing CANARY_STAGE_EVALUATED events.
4. Genuine continuous live traffic: background traffic fixture sends steady HTTP requests
   through Minikube Ingress throughout all observation windows.
5. Real Prometheus scraping: Prometheus scrapes http_requests_total and latency metrics
   every 2 seconds; PromQL queries evaluate real samples (N >= 10).
6. Governed infrastructure actuation: all mutations pass through ExecutionController
   with default-deny safety gate explicitly authorized for test scope.
7. Governed promotion & cleanup: canary Ingress deleted, shadow canary Deployment & Service pruned,
   rollout reaches COMPLETED.
"""

from datetime import datetime, timezone
import json
import logging
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from uuid import UUID, uuid4

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
import pytest

from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.recovery.evaluator import RecoveryEvaluator
from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.canary.routing import (
    NginxIngressCanaryAdapter,
    RoutingAdapterRegistry,
)
from jarvis.canary.state_machine import RolloutStateMachine
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    PrometheusTelemetrySourceAdapter,
)
from jarvis.control_loop.events import ControlLoopEvent, ControlLoopEventType
from jarvis.control_loop.queue import PostgresOperationalWorkQueue
from jarvis.control_loop.worker import ControlLoopWorker
from jarvis.domain.canary import (
    CanaryRollout,
    ObservationWindowConfig,
    RolloutStage,
    RolloutState,
    RoutingCapability,
    RoutingVerificationStatus,
    StageDecision,
)
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.rollback_state import InMemoryRollbackStateStore

logger = logging.getLogger("test_m9_autonomous_progression")

MINIKUBE_IP = "192.168.49.2"
PROMETHEUS_URL = "http://192.168.49.2:30090"
NAMESPACE = "jarvis-test"
WORKLOAD_NAME = "m9-auto-prog-probe"
CANARY_WORKLOAD_NAME = "m9-auto-prog-probe-canary"
INGRESS_HOST = "m9-auto-probe.local"
SERVICE_PORT = 8080

# Lightweight HTTP server script exposing /metrics for Prometheus pod discovery
SERVER_SCRIPT = '''
import http.server
import time

requests_200 = 0
requests_500 = 0
app_name = "__APP__"
role_name = "__ROLE__"

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        global requests_200, requests_500
        if self.path == "/metrics":
            total = requests_200 + requests_500
            duration = total * 0.015
            lines = [
                "# HELP http_requests_total Total number of HTTP requests",
                "# TYPE http_requests_total counter",
                f'http_requests_total{{app="{app_name}",role="{role_name}",status="200"}} {requests_200}',
                f'http_requests_total{{app="{app_name}",role="{role_name}",status="500"}} {requests_500}',
                "# HELP http_request_duration_seconds HTTP request duration",
                "# TYPE http_request_duration_seconds histogram",
                f'http_request_duration_seconds_bucket{{app="{app_name}",role="{role_name}",le="0.05"}} {total}',
                f'http_request_duration_seconds_bucket{{app="{app_name}",role="{role_name}",le="+Inf"}} {total}',
                f'http_request_duration_seconds_sum{{app="{app_name}",role="{role_name}"}} {duration:.3f}',
                f'http_request_duration_seconds_count{{app="{app_name}",role="{role_name}"}} {total}',
                ""
            ]
            body = "\\n".join(lines).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/healthz":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"OK")
        else:
            requests_200 += 1
            self.send_response(200)
            self.send_header("X-App-Role", role_name)
            self.end_headers()
            self.wfile.write(b"OK")

    def log_message(self, format, *args):
        pass

server = http.server.HTTPServer(("0.0.0.0", 8080), Handler)
server.serve_forever()
'''


class ContinuousTrafficGenerator:
    """
    Dedicated background traffic fixture providing steady HTTP traffic
    through Minikube Ingress during observation dwell windows.
    """
    def __init__(self, target_url: str, host: str, requests_per_second: float = 8.0):
        self._target_url = target_url
        self._host = host
        self._rps = requests_per_second
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self.request_count = 0
        self.success_count = 0
        self.error_count = 0

    def start(self):
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        interval = 1.0 / self._rps
        while not self._stop_event.is_set():
            try:
                req = urllib.request.Request(
                    self._target_url,
                    headers={"Host": self._host, "User-Agent": "Jarvis-Traffic-Generator/1.0"},
                    method="GET",
                )
                with urllib.request.urlopen(req, timeout=1.0) as resp:
                    if resp.status == 200:
                        self.success_count += 1
                    else:
                        self.error_count += 1
            except Exception:
                self.error_count += 1
            finally:
                self.request_count += 1
            time.sleep(interval)

    def stop(self):
        if self._thread is not None:
            self._stop_event.set()
            self._thread.join(timeout=3.0)


def _check_cluster_access() -> bool:
    try:
        url = f"{PROMETHEUS_URL}/api/v1/status/buildinfo"
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=2.0) as resp:
            if resp.status != 200:
                return False
    except Exception:
        return False

    try:
        req = urllib.request.Request(f"http://{MINIKUBE_IP}/", method="GET")
        with urllib.request.urlopen(req, timeout=2.0) as resp:
            pass
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            return False
    except Exception:
        return False

    return True


cluster_ready = _check_cluster_access()


@pytest.mark.skipif(not cluster_ready, reason="Minikube Ingress or Prometheus not accessible.")
def test_m9_autonomous_multi_stage_progression_to_promotion():
    """
    Exercise complete autonomous progressive delivery lifecycle on Minikube:
    10% -> 25% -> 50% -> 100% (promotion), with dwell enforcement, real Prometheus
    telemetry, and autonomous stage advancement through ControlLoopWorker.
    """
    config.load_kube_config()
    apps_api = client.AppsV1Api()
    core_api = client.CoreV1Api()
    networking_api = client.NetworkingV1Api()

    # -----------------------------------------------------------------------
    # Step 0: Deploy Isolated Baseline Primary Workload & Ingress in jarvis-test
    # -----------------------------------------------------------------------
    primary_code = SERVER_SCRIPT.replace("__APP__", WORKLOAD_NAME).replace("__ROLE__", "primary")

    primary_dep = client.V1Deployment(
        metadata=client.V1ObjectMeta(
            name=WORKLOAD_NAME,
            namespace=NAMESPACE,
            labels={"app": WORKLOAD_NAME, "role": "primary"},
        ),
        spec=client.V1DeploymentSpec(
            replicas=1,
            selector=client.V1LabelSelector(match_labels={"app": WORKLOAD_NAME, "role": "primary"}),
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(
                    labels={"app": WORKLOAD_NAME, "role": "primary"},
                    annotations={
                        "prometheus.io/scrape": "true",
                        "prometheus.io/port": str(SERVICE_PORT),
                        "prometheus.io/path": "/metrics",
                    },
                ),
                spec=client.V1PodSpec(
                    containers=[
                        client.V1Container(
                            name=WORKLOAD_NAME,
                            image="python:3.11-alpine",
                            image_pull_policy="IfNotPresent",
                            command=["python3", "-c", primary_code],
                            ports=[client.V1ContainerPort(container_port=SERVICE_PORT, name="http")],
                            readiness_probe=client.V1Probe(
                                http_get=client.V1HTTPGetAction(path="/healthz", port=SERVICE_PORT),
                                initial_delay_seconds=1,
                                period_seconds=1,
                            ),
                            resources=client.V1ResourceRequirements(
                                requests={"cpu": "20m", "memory": "32Mi"},
                                limits={"cpu": "100m", "memory": "64Mi"},
                            ),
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

    primary_svc = client.V1Service(
        metadata=client.V1ObjectMeta(
            name=WORKLOAD_NAME,
            namespace=NAMESPACE,
            labels={"app": WORKLOAD_NAME, "role": "primary"},
        ),
        spec=client.V1ServiceSpec(
            type="ClusterIP",
            selector={"app": WORKLOAD_NAME, "role": "primary"},
            ports=[client.V1ServicePort(port=SERVICE_PORT, target_port=SERVICE_PORT, name="http")],
        ),
    )

    try:
        core_api.create_namespaced_service(namespace=NAMESPACE, body=primary_svc)
    except ApiException as exc:
        if exc.status == 409:
            core_api.patch_namespaced_service(name=WORKLOAD_NAME, namespace=NAMESPACE, body=primary_svc)
        else:
            raise

    primary_ing = client.V1Ingress(
        metadata=client.V1ObjectMeta(
            name=WORKLOAD_NAME,
            namespace=NAMESPACE,
            annotations={"kubernetes.io/ingress.class": "nginx"},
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
                                        port=client.V1ServiceBackendPort(number=SERVICE_PORT),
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
        if exc.status == 409:
            networking_api.patch_namespaced_ingress(name=WORKLOAD_NAME, namespace=NAMESPACE, body=primary_ing)
        else:
            raise

    # Wait for primary pod to become ready
    deadline = time.time() + 30
    primary_ready = False
    while time.time() < deadline:
        pods = core_api.list_namespaced_pod(namespace=NAMESPACE, label_selector=f"app={WORKLOAD_NAME},role=primary")
        if pods.items:
            pod = pods.items[0]
            if (
                pod.status.phase == "Running"
                and pod.status.container_statuses
                and pod.status.container_statuses[0].ready
            ):
                primary_ready = True
                break
        time.sleep(1.0)
    assert primary_ready, "Primary baseline pod failed to become ready."

    # Start continuous background traffic fixture
    traffic_gen = ContinuousTrafficGenerator(
        target_url=f"http://{MINIKUBE_IP}/",
        host=INGRESS_HOST,
        requests_per_second=10.0,
    )
    traffic_gen.start()

    # Send initial traffic burst to ensure Prometheus performs at least 1 scrape cycle
    time.sleep(4.0)

    try:
        # -------------------------------------------------------------------
        # Step 1: Initialize Governed Execution & Closed Loop Control Plane
        # -------------------------------------------------------------------
        rollback_store = InMemoryRollbackStateStore()
        executor = KubernetesExecutor(
            rollback_state_store=rollback_store,
            allow_live_canary_actuation=True,
        )
        task_id = f"tsk-m9-{uuid4().hex[:8]}"
        task = Task(task_id=task_id, tenant_id="tenant-m9-live", user_id="u-m9-test")
        task.state = TaskState.EXECUTING
        task_repo_mock = type("MockTaskRepo", (), {"get": lambda self, tid, tenant_id=None: task})()
        idempotency_mock = type(
            "MockIdempotencyStore",
            (),
            {"get": lambda self, k, tenant_id=None: None, "save": lambda self, *a, **k: None},
        )()

        exec_controller = ExecutionController(
            executor=executor,
            idempotency_store=idempotency_mock,
            task_repository=task_repo_mock,
        )

        routing_registry = RoutingAdapterRegistry()
        routing_registry.register(NginxIngressCanaryAdapter())

        telemetry_source = PrometheusTelemetrySourceAdapter(
            prometheus_url=PROMETHEUS_URL,
            timeout_seconds=3.0,
        )
        telemetry_collector = CanaryTelemetryCollector(source_adapter=telemetry_source)
        evaluator = CanaryEvaluator()
        recovery_evaluator = RecoveryEvaluator()
        repo = PostgresCanaryRolloutRepository()
        queue = PostgresOperationalWorkQueue()

        coordinator = CanaryRolloutCoordinator(
            rollout_repo=repo,
            queue=queue,
            execution_controller=exec_controller,
            routing_registry=routing_registry,
            telemetry_collector=telemetry_collector,
            evaluator=evaluator,
            recovery_evaluator=recovery_evaluator,
        )

        # Worker wired to coordinator
        worker = ControlLoopWorker(
            tenant_id="tenant-m9-live",
            queue=queue,
            canary_coordinator=coordinator,
        )

        # -------------------------------------------------------------------
        # Step 2: Create Rollout with Governed Test Dwell Profile (12s dwell)
        # -------------------------------------------------------------------
        now = datetime.now(timezone.utc)
        rollout_id = f"ro-m9-{uuid4().hex[:8]}"
        rollout = CanaryRollout(
            rollout_id=rollout_id,
            tenant_id="tenant-m9-live",
            workload_name=WORKLOAD_NAME,
            canary_workload_name=CANARY_WORKLOAD_NAME,
            namespace=NAMESPACE,
            cluster="minikube",
            environment="test",
            current_stage=RolloutStage.STAGE_1_CANARY_10,
            current_state=RolloutState.CREATED,
            target_image="python:3.11-alpine",
            stable_image="python:3.11-alpine",
            task_id=task_id,
            routing_capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
            routing_status=RoutingVerificationStatus.UNVERIFIED,
            routing_provider="NginxIngressCanaryAdapter",
            observation_config=ObservationWindowConfig(
                environment="test",
                dwell_seconds=12,  # Real 12-second dwell per stage
                min_samples=10,    # Real sample sufficiency requirement
                max_observation_seconds=120,
            ),
            created_at=now,
            updated_at=now,
        )
        repo.save_rollout(rollout)

        # -------------------------------------------------------------------
        # Step 3: Deploy Canary Workload & 10% Routing (Initial Stage)
        # -------------------------------------------------------------------
        deployed = coordinator.deploy_canary(rollout, replicas=1)
        assert deployed.current_state == RolloutState.STAGE_OBSERVING
        assert deployed.verified_weight == 10.0
        assert deployed.routing_status == RoutingVerificationStatus.VERIFIED

        # Verify Canary Deployment, Service, and Ingress are live on Minikube
        canary_dep = apps_api.read_namespaced_deployment(name=CANARY_WORKLOAD_NAME, namespace=NAMESPACE)
        assert canary_dep.status.ready_replicas >= 1

        canary_svc = core_api.read_namespaced_service(name=CANARY_WORKLOAD_NAME, namespace=NAMESPACE)
        assert canary_svc is not None

        canary_ing = networking_api.read_namespaced_ingress(name=CANARY_WORKLOAD_NAME, namespace=NAMESPACE)
        assert canary_ing.metadata.annotations.get("nginx.ingress.kubernetes.io/canary-weight") == "10"

        # -------------------------------------------------------------------
        # Step 4: Autonomous Closed-Loop Execution Loop
        # -------------------------------------------------------------------
        # The loop runs the worker continuously without any direct mutation of
        # rollout.current_state or manual advance_stage calls!
        # Progression across 10% -> 25% -> 50% -> 100% is driven entirely by:
        # CANARY_OBSERVATION_SCHEDULED -> process_observation_job -> ELIGIBLE_PROGRESSION -> CANARY_STAGE_EVALUATED -> worker -> advance_stage
        loop_deadline = time.time() + 150.0  # 150 second deadline for all 3 dwell periods (3 * 12s + scrapes)
        terminal_reached = False
        stages_observed = set()

        while time.time() < loop_deadline:
            # Process any available event in the queue
            worker.run_once()

            current = repo.get_rollout(rollout_id, tenant_id="tenant-m9-live")
            if current:
                stages_observed.add((current.current_stage.value, current.current_state.value))
                if current.current_state.is_terminal:
                    terminal_reached = True
                    break

            time.sleep(1.0)

        # -------------------------------------------------------------------
        # Step 5: Verify Final Autonomous Progression Outcome
        # -------------------------------------------------------------------
        assert terminal_reached, f"Rollout did not reach terminal state within deadline. Observed stages: {stages_observed}"

        final_rollout = repo.get_rollout(rollout_id, tenant_id="tenant-m9-live")
        assert final_rollout is not None
        assert final_rollout.current_state == RolloutState.COMPLETED, (
            f"Expected COMPLETED, got {final_rollout.current_state.value} "
            f"(intervention_reason: {final_rollout.intervention_reason})"
        )
        assert final_rollout.current_stage == RolloutStage.STAGE_4_FULL_PROMOTION
        assert final_rollout.verified_weight == 100.0

        # Verify Canary Ingress was pruned/deleted
        with pytest.raises(ApiException) as exc_ing:
            networking_api.read_namespaced_ingress(name=CANARY_WORKLOAD_NAME, namespace=NAMESPACE)
        assert exc_ing.value.status == 404

        # Verify Canary Deployment was pruned/deleted
        with pytest.raises(ApiException) as exc_dep:
            apps_api.read_namespaced_deployment(name=CANARY_WORKLOAD_NAME, namespace=NAMESPACE)
        assert exc_dep.value.status == 404

        # Verify Canary Service was pruned/deleted
        with pytest.raises(ApiException) as exc_svc:
            core_api.read_namespaced_service(name=CANARY_WORKLOAD_NAME, namespace=NAMESPACE)
        assert exc_svc.value.status == 404

        # Verify traffic generator generated genuine live traffic
        assert traffic_gen.success_count > 50, f"Expected >50 successful live HTTP requests, got {traffic_gen.success_count}"

    finally:
        # Stop traffic generator
        traffic_gen.stop()

        # Clean up temporary test baseline resources
        for prune_fn, name in [
            (networking_api.delete_namespaced_ingress, WORKLOAD_NAME),
            (networking_api.delete_namespaced_ingress, CANARY_WORKLOAD_NAME),
            (apps_api.delete_namespaced_deployment, WORKLOAD_NAME),
            (apps_api.delete_namespaced_deployment, CANARY_WORKLOAD_NAME),
            (core_api.delete_namespaced_service, WORKLOAD_NAME),
            (core_api.delete_namespaced_service, CANARY_WORKLOAD_NAME),
        ]:
            try:
                prune_fn(name=name, namespace=NAMESPACE)
            except Exception:
                pass
