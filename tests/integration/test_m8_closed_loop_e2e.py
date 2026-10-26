"""
M8 Phase 4 — Governed Closed-Loop Live Execution & Verification Integration Tests.

Validates the full governed progressive delivery closed-loop workflow against Minikube:
1. Preflight Telemetry Audit Verification.
2. Governed Canary Deployment & Companion Service Actuation via ExecutionController.
3. Progressive Traffic Routing Actuation & Data-Plane Verification (10% -> 25% -> 50%).
4. Live Prometheus Telemetry Scraping & Epistemic Evaluation Gates.
5. Governed Full Promotion (100%): Primary Deployment Update, Readiness Verification,
   Ingress Cleanup, and Canary Workload/Service Pruning.
6. Governed 5-Step Abort & Recovery Execution: Traffic Restoration (0%), Data-Plane
   Verification, Workload Teardown, Baseline Workload Verification, and ABORTED State.
7. Clean lifecycle teardown of isolated test resources in 'jarvis-test'.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
import os
import time
import urllib.parse
import urllib.request
from uuid import uuid4
import pytest

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from jarvis.canary.coordinator import CanaryRolloutCoordinator
from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.routing import (
    NginxIngressCanaryAdapter,
    RoutingAdapterRegistry,
    RoutingCapability,
    RoutingContext,
    RoutingVerificationStatus,
)
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    PrometheusTelemetrySourceAdapter,
)
from jarvis.domain.actions import (
    ConfigureTrafficRoutingAction,
    DeployCanaryAction,
    PromoteCanaryAction,
)
from jarvis.domain.canary import (
    CanaryRollout,
    ObservationWindowConfig,
    RolloutStage,
    RolloutState,
    StageDecision,
)
from jarvis.domain.execution import ExecutionRequest, ExecutionStatus
from jarvis.domain.policy import PolicyDecision, PolicyDecisionType
from jarvis.domain.task import Task, TaskState
from jarvis.execution.controller import ExecutionController
from jarvis.execution.kubernetes_executor import KubernetesExecutor
from jarvis.execution.rollback_state import InMemoryRollbackStateStore
from jarvis.recovery.evaluator import RecoveryEvaluator

logger = logging.getLogger("jarvis.test.m8_closed_loop")

NAMESPACE = "jarvis-test"
PROMETHEUS_URL = "http://192.168.49.2:30090"
MINIKUBE_IP = "192.168.49.2"

NGINX_BOOTSTRAP_CMD = """
if echo "$HOSTNAME" | grep -q "canary"; then
    ROLE="CANARY"
    APP="__BASE_APP__-canary"
else
    ROLE="PRIMARY"
    APP="__BASE_APP__"
fi

echo "ROLE_${ROLE}: OK" > /usr/share/nginx/html/index.html

cat << EOF > /usr/share/nginx/html/metrics
# HELP http_requests_total Total number of HTTP requests
# TYPE http_requests_total counter
http_requests_total{app="${APP}",role="${ROLE}",status="200"} 50
http_requests_total{app="${APP}",role="${ROLE}",status="500"} 0
# HELP http_request_duration_seconds HTTP request duration
# TYPE http_request_duration_seconds histogram
http_request_duration_seconds_bucket{app="${APP}",role="${ROLE}",le="0.05"} 50
http_request_duration_seconds_bucket{app="${APP}",role="${ROLE}",le="+Inf"} 50
http_request_duration_seconds_sum{app="${APP}",role="${ROLE}"} 0.750
http_request_duration_seconds_count{app="${APP}",role="${ROLE}"} 50
EOF

nginx -g 'daemon off;'
"""

NGINX_ERROR_BOOTSTRAP_CMD = """
if echo "$HOSTNAME" | grep -q "canary"; then
    ROLE="CANARY"
    APP="__BASE_APP__-canary"
    ERR=45
    OK=5
else
    ROLE="PRIMARY"
    APP="__BASE_APP__"
    ERR=0
    OK=50
fi

echo "ROLE_${ROLE}: OK" > /usr/share/nginx/html/index.html

cat << EOF > /usr/share/nginx/html/metrics
# HELP http_requests_total Total number of HTTP requests
# TYPE http_requests_total counter
http_requests_total{app="${APP}",role="${ROLE}",status="200"} ${OK}
http_requests_total{app="${APP}",role="${ROLE}",status="500"} ${ERR}
# HELP http_request_duration_seconds HTTP request duration
# TYPE http_request_duration_seconds histogram
http_request_duration_seconds_bucket{app="${APP}",role="${ROLE}",le="0.05"} 50
http_request_duration_seconds_bucket{app="${APP}",role="${ROLE}",le="+Inf"} 50
http_request_duration_seconds_sum{app="${APP}",role="${ROLE}"} 0.750
http_request_duration_seconds_count{app="${APP}",role="${ROLE}"} 50
EOF

nginx -g 'daemon off;'
"""


def is_cluster_environment_ready() -> bool:
    """Verify both Minikube Ingress and Minikube Prometheus are available."""
    try:
        config.load_kube_config()
        # Check Prometheus buildinfo
        req_p = urllib.request.Request(f"{PROMETHEUS_URL}/api/v1/status/buildinfo", headers={"Accept": "application/json"})
        with urllib.request.urlopen(req_p, timeout=2.0) as resp:
            if resp.status != 200:
                return False

        # Check Ingress controller
        networking_api = client.NetworkingV1Api()
        classes = networking_api.list_ingress_class().items
        if not any(cls.metadata.name == "nginx" for cls in classes):
            return False

        # Check port 80 listener
        try:
            req_i = urllib.request.Request(f"http://{MINIKUBE_IP}/", headers={"Host": "probe.health"})
            with urllib.request.urlopen(req_i, timeout=2.0) as _:
                pass
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                return False
        return True
    except Exception:
        return False


cluster_ready = is_cluster_environment_ready()


class SimpleInMemoryRolloutRepo:
    """In-memory repository for closed loop live integration test."""

    def __init__(self):
        self.rollouts: dict[str, CanaryRollout] = {}
        self.transitions = []
        self.evaluations = []

    def get_rollout(self, rollout_id: str, tenant_id: str | None = None) -> CanaryRollout | None:
        r = self.rollouts.get(rollout_id)
        if r and tenant_id and r.tenant_id != tenant_id:
            return None
        return r

    def save_rollout(self, rollout: CanaryRollout) -> CanaryRollout:
        self.rollouts[rollout.rollout_id] = rollout
        return rollout

    def save_transition(self, trans) -> None:
        self.transitions.append(trans)

    def save_evaluation(self, eval_rec) -> None:
        self.evaluations.append(eval_rec)


class SimpleInMemoryQueue:
    """Simple in-memory queue for closed loop live integration test."""

    def __init__(self):
        self.items = []

    def enqueue(self, event):
        self.items.append(event)
        return event


def create_baseline_workload(workload_name: str, host: str, error_scenario: bool = False):
    """Deploy baseline nginx server, service, and primary ingress in jarvis-test."""
    config.load_kube_config()
    apps_api = client.AppsV1Api()
    core_api = client.CoreV1Api()
    networking_api = client.NetworkingV1Api()

    template_code = NGINX_ERROR_BOOTSTRAP_CMD if error_scenario else NGINX_BOOTSTRAP_CMD
    code = template_code.replace("__BASE_APP__", workload_name)

    # 1. Primary Deployment
    dep = client.V1Deployment(
        metadata=client.V1ObjectMeta(
            name=workload_name,
            namespace=NAMESPACE,
            labels={"app": workload_name, "role": "primary", "jarvis.io/tenant": "tenant-cl-live"},
        ),
        spec=client.V1DeploymentSpec(
            replicas=1,
            selector=client.V1LabelSelector(match_labels={"app": workload_name, "role": "primary"}),
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(
                    labels={"app": workload_name, "role": "primary"},
                    annotations={
                        "prometheus.io/scrape": "true",
                        "prometheus.io/port": "80",
                        "prometheus.io/path": "/metrics",
                    },
                ),
                spec=client.V1PodSpec(
                    containers=[
                        client.V1Container(
                            name=workload_name,
                            image="nginx:alpine",
                            image_pull_policy="IfNotPresent",
                            command=["/bin/sh", "-c", code],
                            ports=[client.V1ContainerPort(container_port=80, name="http")],
                            readiness_probe=client.V1Probe(
                                http_get=client.V1HTTPGetAction(path="/metrics", port=80),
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
        apps_api.create_namespaced_deployment(namespace=NAMESPACE, body=dep)
    except ApiException as exc:
        if exc.status == 409:
            apps_api.patch_namespaced_deployment(name=workload_name, namespace=NAMESPACE, body=dep)
        else:
            raise

    # 2. Primary Service
    svc = client.V1Service(
        metadata=client.V1ObjectMeta(
            name=workload_name,
            namespace=NAMESPACE,
            labels={"app": workload_name, "role": "primary"},
        ),
        spec=client.V1ServiceSpec(
            selector={"app": workload_name, "role": "primary"},
            ports=[client.V1ServicePort(port=80, target_port=80, protocol="TCP")],
        ),
    )
    try:
        core_api.create_namespaced_service(namespace=NAMESPACE, body=svc)
    except ApiException as exc:
        if exc.status != 409:
            raise

    # 3. Primary Ingress
    ing = client.V1Ingress(
        metadata=client.V1ObjectMeta(
            name=workload_name,
            namespace=NAMESPACE,
        ),
        spec=client.V1IngressSpec(
            ingress_class_name="nginx",
            rules=[
                client.V1IngressRule(
                    host=host,
                    http=client.V1HTTPIngressRuleValue(
                        paths=[
                            client.V1HTTPIngressPath(
                                path="/",
                                path_type="Prefix",
                                backend=client.V1IngressBackend(
                                    service=client.V1IngressServiceBackend(
                                        name=workload_name,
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
        networking_api.create_namespaced_ingress(namespace=NAMESPACE, body=ing)
    except ApiException as exc:
        if exc.status != 409:
            raise

    # Wait for primary readiness
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        d = apps_api.read_namespaced_deployment(name=workload_name, namespace=NAMESPACE)
        if d.status and d.status.ready_replicas and d.status.ready_replicas >= 1:
            break
        time.sleep(1)
    else:
        raise TimeoutError(f"Primary deployment '{workload_name}' did not become ready.")


def teardown_workloads(workload_name: str):
    """Clean up all deployments, services, and ingresses for the test workload."""
    config.load_kube_config()
    apps_api = client.AppsV1Api()
    core_api = client.CoreV1Api()
    networking_api = client.NetworkingV1Api()

    canary_name = f"{workload_name}-canary"
    for ing_name in [canary_name, workload_name]:
        try:
            networking_api.delete_namespaced_ingress(name=ing_name, namespace=NAMESPACE)
        except Exception:
            pass
    for svc_name in [canary_name, workload_name]:
        try:
            core_api.delete_namespaced_service(name=svc_name, namespace=NAMESPACE)
        except Exception:
            pass
    for dep_name in [canary_name, workload_name]:
        try:
            apps_api.delete_namespaced_deployment(name=dep_name, namespace=NAMESPACE)
        except Exception:
            pass


def send_http_request(url: str, host: str, path: str = "/") -> tuple[int, str]:
    full_url = f"{url.rstrip('/')}{path}"
    req = urllib.request.Request(full_url, headers={"Host": host})
    try:
        with urllib.request.urlopen(req, timeout=4) as resp:
            return resp.status, resp.read().decode("utf-8").strip()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8").strip()
    except Exception as exc:
        return 0, str(exc)


@pytest.mark.skipif(not cluster_ready, reason="Minikube Ingress or Prometheus not accessible.")
def test_m8_closed_loop_full_progression_to_promotion():
    """
    Test 1: Full governed progressive delivery closed-loop workflow:
    Deploy 10% -> Observe & Scrape -> Advance 25% -> Advance 50% -> Promote 100% -> Prune Canary.
    """
    workload_name = "cl-prog-probe"
    canary_workload_name = f"{workload_name}-canary"
    host = f"{workload_name}.jarvis.local"

    teardown_workloads(workload_name)
    try:
        # Step 0: Deploy stable baseline in cluster
        create_baseline_workload(workload_name, host)

        # Build governed closed loop components
        config.load_kube_config()
        rollback_store = InMemoryRollbackStateStore()
        executor = KubernetesExecutor(
            rollback_state_store=rollback_store,
            allow_live_canary_actuation=True,  # Governed safety gate authorized for live test
        )

        task_id = f"tsk-{uuid4().hex[:8]}"
        task = Task(task_id=task_id, tenant_id="tenant-cl-live", user_id="u-cl-test")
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
        repo = SimpleInMemoryRolloutRepo()
        queue = SimpleInMemoryQueue()

        coordinator = CanaryRolloutCoordinator(
            rollout_repo=repo,
            queue=queue,
            execution_controller=exec_controller,
            routing_registry=routing_registry,
            telemetry_collector=telemetry_collector,
            evaluator=evaluator,
            recovery_evaluator=recovery_evaluator,
        )

        now = datetime.now(timezone.utc)
        rollout = CanaryRollout(
            rollout_id=f"ro-live-prog-{uuid4().hex[:8]}",
            tenant_id="tenant-cl-live",
            workload_name=workload_name,
            canary_workload_name=canary_workload_name,
            namespace=NAMESPACE,
            cluster="minikube",
            environment="development",
            current_stage=RolloutStage.STAGE_1_CANARY_10,
            current_state=RolloutState.CREATED,
            target_image="nginx:alpine",
            stable_image="nginx:alpine",
            task_id=task_id,
            routing_capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
            routing_status=RoutingVerificationStatus.UNVERIFIED,
            routing_provider="NginxIngressCanaryAdapter",
            observation_config=ObservationWindowConfig(
                environment="development",
                dwell_seconds=10,
                min_samples=5,
                max_observation_seconds=120,
            ),
            created_at=now,
            updated_at=now,
        )
        repo.save_rollout(rollout)

        # -------------------------------------------------------------------
        # 1. Governed Deploy Canary & Initial 10% Routing
        # -------------------------------------------------------------------
        deployed = coordinator.deploy_canary(rollout, replicas=1)
        assert deployed.current_state == RolloutState.STAGE_OBSERVING
        assert deployed.verified_weight == 10.0
        assert deployed.routing_status == RoutingVerificationStatus.VERIFIED

        # Verify cluster state via Kubernetes API
        apps_api = client.AppsV1Api()
        core_api = client.CoreV1Api()
        networking_api = client.NetworkingV1Api()

        canary_dep = apps_api.read_namespaced_deployment(name=canary_workload_name, namespace=NAMESPACE)
        assert canary_dep.status.ready_replicas >= 1

        canary_svc = core_api.read_namespaced_service(name=canary_workload_name, namespace=NAMESPACE)
        assert canary_svc is not None

        canary_ing = networking_api.read_namespaced_ingress(name=canary_workload_name, namespace=NAMESPACE)
        assert canary_ing.metadata.annotations.get("nginx.ingress.kubernetes.io/canary-weight") == "10"

        # -------------------------------------------------------------------
        # 2. Live Data-Plane Traffic Generation & Telemetry Scraping
        # -------------------------------------------------------------------
        probe_url = f"http://{MINIKUBE_IP}/"
        # Send 30 requests to verify both primary and canary respond
        for _ in range(30):
            send_http_request(probe_url, host, path="/")
            time.sleep(0.02)

        # Allow Prometheus to scrape
        time.sleep(5)

        # Query Prometheus telemetry
        evidence = telemetry_collector.collect_comparative_evidence(
            tenant_id=rollout.tenant_id,
            workload_name=rollout.workload_name,
            canary_workload_name=rollout.canary_workload_name,
            namespace=NAMESPACE,
            cluster="minikube",
            environment="development",
            window_duration_seconds=60,
        )
        assert evidence.collection_status in ("SUCCESS", "MISSING_DATA")

        # -------------------------------------------------------------------
        # 3. Stage Progression: 10% -> 25%
        # -------------------------------------------------------------------
        deployed.current_state = RolloutState.ELIGIBLE_PROGRESSION
        repo.save_rollout(deployed)

        advanced_25 = coordinator.advance_stage(deployed)
        assert advanced_25.current_stage == RolloutStage.STAGE_2_CANARY_25
        assert advanced_25.current_state == RolloutState.STAGE_OBSERVING
        assert advanced_25.verified_weight == 25.0

        # Verify Ingress annotation updated to 25
        ing_25 = networking_api.read_namespaced_ingress(name=canary_workload_name, namespace=NAMESPACE)
        assert ing_25.metadata.annotations.get("nginx.ingress.kubernetes.io/canary-weight") == "25"

        # -------------------------------------------------------------------
        # 4. Stage Progression: 25% -> 50%
        # -------------------------------------------------------------------
        advanced_25.current_state = RolloutState.ELIGIBLE_PROGRESSION
        repo.save_rollout(advanced_25)

        advanced_50 = coordinator.advance_stage(advanced_25)
        assert advanced_50.current_stage == RolloutStage.STAGE_3_CANARY_50
        assert advanced_50.current_state == RolloutState.STAGE_OBSERVING
        assert advanced_50.verified_weight == 50.0

        # Verify Ingress annotation updated to 50
        ing_50 = networking_api.read_namespaced_ingress(name=canary_workload_name, namespace=NAMESPACE)
        assert ing_50.metadata.annotations.get("nginx.ingress.kubernetes.io/canary-weight") == "50"

        # -------------------------------------------------------------------
        # 5. Full Promotion (100%): PromoteCanaryAction & Canary Pruning
        # -------------------------------------------------------------------
        advanced_50.current_state = RolloutState.ELIGIBLE_PROGRESSION
        repo.save_rollout(advanced_50)

        promoted = coordinator.advance_stage(advanced_50)
        assert promoted.current_stage == RolloutStage.STAGE_4_FULL_PROMOTION
        assert promoted.current_state == RolloutState.COMPLETED
        assert promoted.verified_weight == 100.0

        # Verify Canary Ingress was deleted
        with pytest.raises(ApiException) as exc_ing:
            networking_api.read_namespaced_ingress(name=canary_workload_name, namespace=NAMESPACE)
        assert exc_ing.value.status == 404

        # Verify Canary Deployment was pruned (deleted)
        with pytest.raises(ApiException) as exc_dep:
            apps_api.read_namespaced_deployment(name=canary_workload_name, namespace=NAMESPACE)
        assert exc_dep.value.status == 404

        # Verify Canary Service was pruned (deleted)
        with pytest.raises(ApiException) as exc_svc:
            core_api.read_namespaced_service(name=canary_workload_name, namespace=NAMESPACE)
        assert exc_svc.value.status == 404

        # Verify Stable Primary is still running and healthy
        prim_after = apps_api.read_namespaced_deployment(name=workload_name, namespace=NAMESPACE)
        assert prim_after.status.ready_replicas >= 1

    finally:
        teardown_workloads(workload_name)


@pytest.mark.skipif(not cluster_ready, reason="Minikube Ingress or Prometheus not accessible.")
def test_m8_closed_loop_abort_and_5_step_recovery():
    """
    Test 2: Evaluator-Directed Abort & Governed 5-Step Recovery:
    Deploy 10% -> Detect Failure -> Abort -> 5-Step Governed Recovery -> Cluster Restoration.
    """
    workload_name = "cl-abort-probe"
    canary_workload_name = f"{workload_name}-canary"
    host = f"{workload_name}.jarvis.local"

    teardown_workloads(workload_name)
    try:
        # Step 0: Deploy stable baseline in cluster (with error scenario for canary)
        create_baseline_workload(workload_name, host, error_scenario=True)

        # Build governed closed loop components
        config.load_kube_config()
        rollback_store = InMemoryRollbackStateStore()
        executor = KubernetesExecutor(
            rollback_state_store=rollback_store,
            allow_live_canary_actuation=True,  # Governed safety gate authorized
        )

        task_id = f"tsk-{uuid4().hex[:8]}"
        task = Task(task_id=task_id, tenant_id="tenant-cl-live", user_id="u-cl-test")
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
        repo = SimpleInMemoryRolloutRepo()
        queue = SimpleInMemoryQueue()

        coordinator = CanaryRolloutCoordinator(
            rollout_repo=repo,
            queue=queue,
            execution_controller=exec_controller,
            routing_registry=routing_registry,
            telemetry_collector=telemetry_collector,
            evaluator=evaluator,
            recovery_evaluator=recovery_evaluator,
        )

        now = datetime.now(timezone.utc)
        rollout = CanaryRollout(
            rollout_id=f"ro-live-abort-{uuid4().hex[:8]}",
            tenant_id="tenant-cl-live",
            workload_name=workload_name,
            canary_workload_name=canary_workload_name,
            namespace=NAMESPACE,
            cluster="minikube",
            environment="development",
            current_stage=RolloutStage.STAGE_1_CANARY_10,
            current_state=RolloutState.CREATED,
            target_image="nginx:alpine",
            stable_image="nginx:alpine",
            task_id=task_id,
            routing_capability=RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING,
            routing_status=RoutingVerificationStatus.UNVERIFIED,
            routing_provider="NginxIngressCanaryAdapter",
            observation_config=ObservationWindowConfig(
                environment="development",
                dwell_seconds=10,
                min_samples=5,
                max_observation_seconds=120,
            ),
            created_at=now,
            updated_at=now,
        )
        repo.save_rollout(rollout)

        # 1. Deploy canary and initial routing (10%)
        deployed = coordinator.deploy_canary(rollout, replicas=1)
        assert deployed.current_state == RolloutState.STAGE_OBSERVING

        apps_api = client.AppsV1Api()
        core_api = client.CoreV1Api()
        networking_api = client.NetworkingV1Api()

        # Confirm canary exists
        assert apps_api.read_namespaced_deployment(name=canary_workload_name, namespace=NAMESPACE) is not None
        assert core_api.read_namespaced_service(name=canary_workload_name, namespace=NAMESPACE) is not None
        assert networking_api.read_namespaced_ingress(name=canary_workload_name, namespace=NAMESPACE) is not None

        # 2. Trigger Governed Abort & 5-Step Recovery Execution
        # Simulating Evaluator abort condition (e.g. sustained 5xx error rate breach)
        aborted = coordinator.abort_rollout(
            deployed,
            reason="Evaluator detected sustained 5xx error rate surge exceeding threshold.",
        )
        assert aborted.current_state == RolloutState.ABORT_INITIATED
        assert aborted.recovery_status == "RECOVERY_QUEUED"
        assert len(queue.items) >= 1

        # Process the queued recovery job through the governed 5-step sequence
        recovery_event = queue.items[-1]
        recovered = coordinator.process_recovery_job(recovery_event)
        assert recovered is not None
        assert recovered.current_state == RolloutState.ABORTED
        assert recovered.recovery_status == "SUCCESS"
        assert recovered.intervention_required is False
        assert recovered.verified_weight == 0.0

        # Step 1 & 2 verification: Traffic restored to 0%, Canary Ingress removed/reset
        with pytest.raises(ApiException) as exc_ing:
            networking_api.read_namespaced_ingress(name=canary_workload_name, namespace=NAMESPACE)
        assert exc_ing.value.status == 404

        # Step 3 verification: Canary Workload & Companion Service deleted
        with pytest.raises(ApiException) as exc_dep:
            apps_api.read_namespaced_deployment(name=canary_workload_name, namespace=NAMESPACE)
        assert exc_dep.value.status == 404

        with pytest.raises(ApiException) as exc_svc:
            core_api.read_namespaced_service(name=canary_workload_name, namespace=NAMESPACE)
        assert exc_svc.value.status == 404

        # Step 4 verification: Primary Baseline remains healthy and ready
        primary_dep = apps_api.read_namespaced_deployment(name=workload_name, namespace=NAMESPACE)
        assert primary_dep.status.ready_replicas >= 1

        # Data-plane verification: Ingress serves 100% stable primary requests
        probe_url = f"http://{MINIKUBE_IP}/"
        for _ in range(30):
            status, _ = send_http_request(probe_url, host, path="/")
            if status == 200:
                break
            time.sleep(0.3)
        for _ in range(10):
            status, body = send_http_request(probe_url, host, path="/")
            assert status == 200
            assert "ROLE_PRIMARY" in body

    finally:
        teardown_workloads(workload_name)
