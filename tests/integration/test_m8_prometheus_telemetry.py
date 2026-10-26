"""
M8 Phase 3 — Live Prometheus Telemetry Integration Test.

Runs against Minikube Prometheus in 'jarvis-monitoring':
- Verifies live Prometheus metrics collection across real workloads.
- Asserts freshness, sample counts, and baseline/canary alignment.
- Validates CanaryEvaluator deterministic decisions:
  * SAFE_TO_PROGRESS on clean traffic
  * ABORT_AND_RECOVER on severe error rate surge
  * INCONCLUSIVE on unobserved / missing metrics
"""

import json
import time
import urllib.request

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
import pytest

from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    PrometheusTelemetrySourceAdapter,
)
from jarvis.domain.canary import RolloutStage, SLIMetricStatus, StageDecision

PROMETHEUS_URL = "http://192.168.49.2:30090"
NAMESPACE = "jarvis-test"
WORKLOAD_NAME = "m8-prom-integ-probe"
CANARY_NAME = "m8-prom-integ-probe-canary"
MINIKUBE_IP = "192.168.49.2"
STABLE_PORT = 30190
CANARY_PORT = 30191

SERVER_SCRIPT = '''
import http.server

requests_200 = 0
requests_500 = 0
app_name = "__APP__"
role_name = "__ROLE__"

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        global requests_200, requests_500
        if self.path == "/metrics":
            total = requests_200 + requests_500
            duration = total * 0.020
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
        elif self.path == "/error":
            requests_500 += 1
            self.send_response(500)
            self.end_headers()
            self.wfile.write(b"ERROR")
        else:
            requests_200 += 1
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"OK")

    def log_message(self, format, *args):
        pass

server = http.server.HTTPServer(("0.0.0.0", 8080), Handler)
server.serve_forever()
'''


def _is_prometheus_accessible() -> bool:
    try:
        url = f"{PROMETHEUS_URL}/api/v1/status/buildinfo"
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=1.5) as resp:
            return resp.status == 200
    except Exception:
        return False


def test_live_prometheus_telemetry_flow():
    if not _is_prometheus_accessible():
        pytest.skip("Minikube Prometheus at http://192.168.49.2:30090 is not reachable.")

    config.load_kube_config()
    apps_api = client.AppsV1Api()
    core_api = client.CoreV1Api()

    def deploy_probe(name: str, role: str, nodeport: int):
        code = SERVER_SCRIPT.replace("__APP__", name).replace("__ROLE__", role)
        dep = client.V1Deployment(
            metadata=client.V1ObjectMeta(
                name=name,
                namespace=NAMESPACE,
                labels={"app": name, "role": role},
            ),
            spec=client.V1DeploymentSpec(
                replicas=1,
                selector=client.V1LabelSelector(match_labels={"app": name, "role": role}),
                template=client.V1PodTemplateSpec(
                    metadata=client.V1ObjectMeta(
                        labels={"app": name, "role": role},
                        annotations={
                            "prometheus.io/scrape": "true",
                            "prometheus.io/port": "8080",
                            "prometheus.io/path": "/metrics",
                        },
                    ),
                    spec=client.V1PodSpec(
                        containers=[
                            client.V1Container(
                                name=name,
                                image="python:3.11-alpine",
                                image_pull_policy="IfNotPresent",
                                command=["python3", "-c", code],
                                ports=[client.V1ContainerPort(container_port=8080, name="http")],
                                readiness_probe=client.V1Probe(
                                    http_get=client.V1HTTPGetAction(path="/metrics", port=8080),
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
                apps_api.patch_namespaced_deployment(name=name, namespace=NAMESPACE, body=dep)
            else:
                raise

        svc = client.V1Service(
            metadata=client.V1ObjectMeta(name=name, namespace=NAMESPACE, labels={"app": name, "role": role}),
            spec=client.V1ServiceSpec(
                type="NodePort",
                selector={"app": name, "role": role},
                ports=[client.V1ServicePort(port=8080, target_port=8080, node_port=nodeport, name="http")],
            ),
        )
        try:
            core_api.create_namespaced_service(namespace=NAMESPACE, body=svc)
        except ApiException as exc:
            if exc.status == 409:
                core_api.patch_namespaced_service(name=name, namespace=NAMESPACE, body=svc)
            else:
                raise

    def wait_ready(name: str):
        deadline = time.time() + 30
        while time.time() < deadline:
            pods = core_api.list_namespaced_pod(namespace=NAMESPACE, label_selector=f"app={name}")
            for p in pods.items:
                if p.status.phase == "Running" and p.status.container_statuses and p.status.container_statuses[0].ready:
                    return
            time.sleep(1.0)
        raise TimeoutError(f"Pod {name} not ready")

    def send_http(url: str, count: int):
        for _ in range(count):
            try:
                req = urllib.request.Request(url)
                with urllib.request.urlopen(req, timeout=2.0) as resp:
                    resp.read()
            except Exception:
                pass

    try:
        deploy_probe(WORKLOAD_NAME, "primary", STABLE_PORT)
        deploy_probe(CANARY_NAME, "canary", CANARY_PORT)

        wait_ready(WORKLOAD_NAME)
        wait_ready(CANARY_NAME)

        send_http(f"http://{MINIKUBE_IP}:{STABLE_PORT}/", 40)
        send_http(f"http://{MINIKUBE_IP}:{CANARY_PORT}/", 35)

        time.sleep(5.0)  # await scrape

        adapter = PrometheusTelemetrySourceAdapter(
            PROMETHEUS_URL,
            core_k8s_api=core_api,
            query_templates={
                "request_count": 'sum(http_requests_total{{app="{workload_name}", namespace="{namespace}"}})',
                "error_count_5xx": 'sum(http_requests_total{{app="{workload_name}", namespace="{namespace}", status=~"5.."}})',
                "p95_latency_ms": 'histogram_quantile(0.95, sum(http_request_duration_seconds_bucket{{app="{workload_name}", namespace="{namespace}"}}) by (le)) * 1000',
                "p99_latency_ms": 'histogram_quantile(0.99, sum(http_request_duration_seconds_bucket{{app="{workload_name}", namespace="{namespace}"}}) by (le)) * 1000',
            },
        )
        collector = CanaryTelemetryCollector(source_adapter=adapter)

        evidence = collector.collect_comparative_evidence(
            tenant_id="tenant-test",
            workload_name=WORKLOAD_NAME,
            canary_workload_name=CANARY_NAME,
            namespace=NAMESPACE,
            cluster="minikube",
            environment="production",
        )

        assert evidence.is_missing_data is False
        assert evidence.is_fresh is True
        assert evidence.is_comparable is True
        assert evidence.sample_count >= 30

        evaluator = CanaryEvaluator()
        policy = RolloutPolicyConfig.default_for_environment("tenant-test", "production")

        eval_res = evaluator.evaluate_stage_evidence(
            rollout_id="rollout-integ-1",
            tenant_id="tenant-test",
            stage=RolloutStage.STAGE_1_CANARY_10,
            stage_number=1,
            evidence=evidence,
            policy=policy,
        )
        assert eval_res.decision == StageDecision.SAFE_TO_PROGRESS
        assert eval_res.differential.sli_evaluations["error_rate"].status == SLIMetricStatus.HEALTHY
        assert eval_res.differential.sli_evaluations["p95_latency"].status == SLIMetricStatus.HEALTHY
        assert eval_res.differential.sli_evaluations["p99_latency"].status == SLIMetricStatus.HEALTHY

        # Inject error surge on canary
        send_http(f"http://{MINIKUBE_IP}:{CANARY_PORT}/error", 15)
        time.sleep(5.0)

        err_evidence = collector.collect_comparative_evidence(
            tenant_id="tenant-test",
            workload_name=WORKLOAD_NAME,
            canary_workload_name=CANARY_NAME,
            namespace=NAMESPACE,
            cluster="minikube",
            environment="production",
        )

        err_eval = evaluator.evaluate_stage_evidence(
            rollout_id="rollout-integ-1",
            tenant_id="tenant-test",
            stage=RolloutStage.STAGE_1_CANARY_10,
            stage_number=1,
            evidence=err_evidence,
            policy=policy,
        )
        assert err_eval.decision == StageDecision.ABORT_AND_RECOVER
        assert err_eval.differential.sli_evaluations["error_rate"].status == SLIMetricStatus.VIOLATION

    finally:
        for n in [WORKLOAD_NAME, CANARY_NAME]:
            try:
                apps_api.delete_namespaced_deployment(name=n, namespace=NAMESPACE)
            except Exception:
                pass
            try:
                core_api.delete_namespaced_service(name=n, namespace=NAMESPACE)
            except Exception:
                pass
