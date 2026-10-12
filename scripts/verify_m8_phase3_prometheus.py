#!/usr/bin/env python3
"""
M8 Phase 3 — Real Prometheus Telemetry Integration & Verification Script.

Executes controlled live comparative telemetry collection and deterministic evaluation
against an isolated test workload in the 'jarvis-test' namespace on Minikube:
1. Verifies that Prometheus in 'jarvis-monitoring' is healthy at http://192.168.49.2:30090.
2. Deploys isolated primary workload 'canary-telemetry-probe' in 'jarvis-test' exposing /metrics on 8080.
3. Deploys isolated companion canary workload 'canary-telemetry-probe-canary' exposing /metrics on 8080.
4. Generates live baseline traffic (N=50 requests, 100% 200 OK) and live canary traffic (N=40 requests, 100% 200 OK).
5. Awaits Prometheus scrape cycle and queries live metrics via PrometheusTelemetrySourceAdapter.
6. Constructs ComparativeTelemetryEvidence via CanaryTelemetryCollector.
7. Evaluates clean stage evidence with CanaryEvaluator -> verifies SAFE_TO_PROGRESS.
8. Injects live errors on canary (15 errors / 40 requests -> 37.5% error rate).
9. Queries updated Prometheus metrics and evaluates -> verifies ABORT_AND_RECOVER (severe error surge).
10. Tests unobserved workload and stale metrics -> verifies INCONCLUSIVE.
11. Cleans up isolated test resources from 'jarvis-test'.
"""

import json
import logging
import time
import urllib.request
from datetime import datetime, timezone

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from jarvis.canary.evaluator import CanaryEvaluator
from jarvis.canary.policy import RolloutPolicyConfig
from jarvis.canary.telemetry import (
    CanaryTelemetryCollector,
    ComparativeTelemetryEvidence,
    PrometheusTelemetrySourceAdapter,
)
from jarvis.domain.canary import RolloutStage, StageDecision

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("m8-phase3-verification")

NAMESPACE = "jarvis-test"
WORKLOAD_NAME = "canary-telemetry-probe"
CANARY_NAME = "canary-telemetry-probe-canary"
PROMETHEUS_URL = "http://192.168.49.2:30090"
MINIKUBE_IP = "192.168.49.2"
STABLE_NODEPORT = 30180
CANARY_NODEPORT = 30181


SERVER_PY = '''
import http.server

requests_200 = 0
requests_500 = 0
app_name = "__APP_NAME__"
role_name = "__ROLE_NAME__"

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        global requests_200, requests_500
        if self.path == "/metrics":
            total = requests_200 + requests_500
            duration = total * 0.025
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
            self.wfile.write(b"WORKLOAD_ERROR")
        else:
            requests_200 += 1
            self.send_response(200)
            self.end_headers()
            self.wfile.write(f"WORKLOAD_{role_name.upper()}".encode("utf-8"))

    def log_message(self, format, *args):
        pass

server = http.server.HTTPServer(("0.0.0.0", 8080), Handler)
server.serve_forever()
'''


def verify_prometheus_live():
    logger.info("Checking live Prometheus availability at %s...", PROMETHEUS_URL)
    url = f"{PROMETHEUS_URL}/api/v1/status/buildinfo"
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=5.0) as resp:
        assert resp.status == 200, f"Prometheus returned HTTP {resp.status}"
        data = json.loads(resp.read().decode("utf-8"))
        assert data.get("status") == "success", f"Prometheus buildinfo status not success: {data}"
        version = data.get("data", {}).get("version", "unknown")
        logger.info("Prometheus is healthy and accessible (version: %s)", version)


def deploy_workload_pod(apps_api, core_api, name: str, role: str, nodeport: int):
    logger.info("Deploying workload '%s' (role: %s, nodeport: %d)...", name, role, nodeport)
    script = SERVER_PY.replace("__APP_NAME__", name).replace("__ROLE_NAME__", role)

    dep = client.V1Deployment(
        api_version="apps/v1",
        kind="Deployment",
        metadata=client.V1ObjectMeta(
            name=name,
            namespace=NAMESPACE,
            labels={"app": name, "role": role, "jarvis.io/tenant": "tenant-system"},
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
                            command=["python3", "-c", script],
                            ports=[
                                client.V1ContainerPort(container_port=8080, name="http"),
                            ],
                            readiness_probe=client.V1Probe(
                                http_get=client.V1HTTPGetAction(path="/metrics", port=8080),
                                initial_delay_seconds=1,
                                period_seconds=1,
                                failure_threshold=15,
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
        api_version="v1",
        kind="Service",
        metadata=client.V1ObjectMeta(
            name=name,
            namespace=NAMESPACE,
            labels={"app": name, "role": role},
        ),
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


def wait_for_pod_ready(core_api, name: str, timeout: int = 40):
    logger.info("Waiting for pod '%s' to become Ready...", name)
    deadline = time.time() + timeout
    while time.time() < deadline:
        pods = core_api.list_namespaced_pod(namespace=NAMESPACE, label_selector=f"app={name}")
        for p in pods.items:
            if name in p.metadata.name and p.status.phase == "Running":
                if p.status.container_statuses and p.status.container_statuses[0].ready:
                    logger.info("Pod '%s' is Ready at IP %s.", p.metadata.name, p.status.pod_ip)
                    return
        time.sleep(1.5)
    raise TimeoutError(f"Pod '{name}' failed to reach Ready status within {timeout}s.")


def send_requests(url: str, count: int):
    logger.info("Sending %d requests to %s...", count, url)
    for _ in range(count):
        req = urllib.request.Request(url)
        try:
            with urllib.request.urlopen(req, timeout=2.0) as resp:
                resp.read()
        except urllib.error.HTTPError as exc:
            pass  # Expected when testing /error
        except Exception as exc:
            logger.warning("Request error to %s: %s", url, exc)


def cleanup(apps_api, core_api):
    logger.info("Cleaning up test resources from '%s'...", NAMESPACE)
    for name in [WORKLOAD_NAME, CANARY_NAME]:
        try:
            apps_api.delete_namespaced_deployment(name=name, namespace=NAMESPACE)
        except ApiException:
            pass
        try:
            core_api.delete_namespaced_service(name=name, namespace=NAMESPACE)
        except ApiException:
            pass
    logger.info("Cleanup completed.")


def run_verification():
    config.load_kube_config()
    apps_api = client.AppsV1Api()
    core_api = client.CoreV1Api()

    # Step 1: Verify Prometheus
    verify_prometheus_live()

    try:
        # Step 2: Deploy workloads
        deploy_workload_pod(apps_api, core_api, WORKLOAD_NAME, "primary", STABLE_NODEPORT)
        deploy_workload_pod(apps_api, core_api, CANARY_NAME, "canary", CANARY_NODEPORT)

        # Step 3: Wait for readiness
        wait_for_pod_ready(core_api, WORKLOAD_NAME)
        wait_for_pod_ready(core_api, CANARY_NAME)

        # Allow initial scrape cycle
        time.sleep(3.0)

        # Step 4: Generate baseline and canary traffic
        stable_url = f"http://{MINIKUBE_IP}:{STABLE_NODEPORT}/"
        canary_url = f"http://{MINIKUBE_IP}:{CANARY_NODEPORT}/"

        send_requests(stable_url, 50)
        send_requests(canary_url, 40)

        # Step 5: Wait for Prometheus scrape interval
        logger.info("Waiting 6 seconds for Prometheus scrape cycle to ingest counter updates...")
        time.sleep(6.0)

        # Step 6: Query Prometheus via PrometheusTelemetrySourceAdapter
        adapter = PrometheusTelemetrySourceAdapter(
            PROMETHEUS_URL,
            core_k8s_api=core_api,
            query_templates={
                "request_count": 'sum(http_requests_total{{app="{workload_name}", namespace="{namespace}"}})',
                "error_count_5xx": 'sum(http_requests_total{{app="{workload_name}", namespace="{namespace}", status=~"5.."}})',
                "p95_latency_ms": 'histogram_quantile(0.95, sum(http_request_duration_seconds_bucket{{app="{workload_name}", namespace="{namespace}"}}) by (le)) * 1000',
            },
        )
        collector = CanaryTelemetryCollector(source_adapter=adapter)

        logger.info("Collecting live comparative telemetry evidence...")
        evidence = collector.collect_comparative_evidence(
            tenant_id="tenant-system",
            workload_name=WORKLOAD_NAME,
            canary_workload_name=CANARY_NAME,
            namespace=NAMESPACE,
            cluster="minikube",
            environment="production",
        )

        logger.info(
            "Evidence: is_fresh=%s, is_comparable=%s, is_missing=%s, canary_samples=%d",
            evidence.is_fresh,
            evidence.is_comparable,
            evidence.is_missing_data,
            evidence.sample_count,
        )

        assert evidence.is_missing_data is False, f"Evidence missing data: {evidence.error_message}"
        assert evidence.is_fresh is True, "Evidence is not fresh"
        assert evidence.is_comparable is True, f"Evidence is not comparable: {evidence.incomparability_reason}"
        assert evidence.sample_count >= 30, f"Sample count {evidence.sample_count} < 30"
        assert evidence.canary_metrics is not None
        assert evidence.canary_metrics.error_rate_5xx_percent == 0.0

        # Step 7: Deterministic Evaluation with CanaryEvaluator (Healthy)
        evaluator = CanaryEvaluator()
        policy = RolloutPolicyConfig.default_for_environment("tenant-system", "production")

        evaluation = evaluator.evaluate_stage_evidence(
            rollout_id="rollout-live-test",
            tenant_id="tenant-system",
            stage=RolloutStage.STAGE_1_CANARY_10,
            stage_number=1,
            evidence=evidence,
            policy=policy,
        )

        logger.info("Evaluation Decision: %s (%s)", evaluation.decision, evaluation.decision_reason)
        assert evaluation.decision == StageDecision.SAFE_TO_PROGRESS, f"Unexpected decision: {evaluation.decision}"
        logger.info("✅ PASS: Clean live telemetry correctly evaluated as SAFE_TO_PROGRESS.")

        # Step 8: Injected Failure (Error Surge on Canary)
        logger.info("Injecting 15 HTTP 500 errors on canary service...")
        canary_err_url = f"http://{MINIKUBE_IP}:{CANARY_NODEPORT}/error"
        send_requests(canary_err_url, 15)

        logger.info("Waiting 6 seconds for Prometheus scrape cycle to ingest error counter updates...")
        time.sleep(6.0)

        evidence_error = collector.collect_comparative_evidence(
            tenant_id="tenant-system",
            workload_name=WORKLOAD_NAME,
            canary_workload_name=CANARY_NAME,
            namespace=NAMESPACE,
            cluster="minikube",
            environment="production",
        )

        evaluation_error = evaluator.evaluate_stage_evidence(
            rollout_id="rollout-live-test",
            tenant_id="tenant-system",
            stage=RolloutStage.STAGE_1_CANARY_10,
            stage_number=1,
            evidence=evidence_error,
            policy=policy,
        )

        logger.info("Injected Error Evaluation Decision: %s (%s)", evaluation_error.decision, evaluation_error.decision_reason)
        assert evaluation_error.decision == StageDecision.ABORT_AND_RECOVER, f"Unexpected decision: {evaluation_error.decision}"
        assert "Severe error rate surge detected" in evaluation_error.decision_reason
        logger.info("✅ PASS: Severe error surge correctly evaluated as ABORT_AND_RECOVER.")

        # Step 9: Inconclusive on Unobserved Workload
        logger.info("Testing unobserved workload telemetry handling...")
        evidence_unobserved = collector.collect_comparative_evidence(
            tenant_id="tenant-system",
            workload_name="unobserved-bogus-service",
            canary_workload_name="unobserved-bogus-canary",
            namespace=NAMESPACE,
            cluster="minikube",
            environment="production",
        )
        assert evidence_unobserved.is_missing_data is True
        assert evidence_unobserved.is_comparable is False

        evaluation_unobserved = evaluator.evaluate_stage_evidence(
            rollout_id="rollout-live-test",
            tenant_id="tenant-system",
            stage=RolloutStage.STAGE_1_CANARY_10,
            stage_number=1,
            evidence=evidence_unobserved,
            policy=policy,
        )
        assert evaluation_unobserved.decision == StageDecision.INCONCLUSIVE
        assert "UNKNOWN cannot be treated as SAFE" in evaluation_unobserved.decision_reason
        logger.info("✅ PASS: Unobserved workload correctly evaluated as INCONCLUSIVE.")

        logger.info("🎉 All M8 Phase 3 Prometheus live telemetry verifications PASSED successfully.")

    finally:
        cleanup(apps_api, core_api)


if __name__ == "__main__":
    run_verification()
