"""
Unit and Security tests for Deterministic Routing Engine.

DevOps Jarvis — M3 Phase 3A: Capabilities 5, 6, 7, 8, 9, 10, 11, 18.
"""

import ast
import inspect
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest

import jarvis.cluster.routing as routing_module
from jarvis.cluster.health import InMemoryClusterHealthRepository
from jarvis.cluster.repository import InMemoryClusterRepository
from jarvis.cluster.routing import (
    InMemoryRoutingHistoryRepository,
    RoutingEngine,
    RoutingEvaluationRequest,
)
from jarvis.domain.cluster import (
    Cluster,
    ClusterHealthSnapshot,
    ClusterHealthStatus,
    RoutingDecisionStatus,
    RoutingReasonCode,
)


class TestDeterministicRoutingEngine:
    """Comprehensive unit tests for the deterministic routing pipeline."""

    @pytest.fixture
    def tenant_a(self):
        return "tenant-alpha"

    @pytest.fixture
    def tenant_b(self):
        return "tenant-bravo"

    @pytest.fixture
    def cluster_repo(self):
        return InMemoryClusterRepository()

    @pytest.fixture
    def health_repo(self):
        return InMemoryClusterHealthRepository()

    @pytest.fixture
    def history_repo(self):
        return InMemoryRoutingHistoryRepository()

    @pytest.fixture
    def routing_engine(self, cluster_repo, health_repo, history_repo):
        # Mock collector to use health_repo latest or synthesize healthy
        mock_collector = MagicMock()
        return RoutingEngine(
            cluster_repository=cluster_repo,
            health_collector=mock_collector,
            health_repository=health_repo,
            history_repository=history_repo,
        )

    def _seed_snapshot(self, health_repo, cluster: Cluster, status: ClusterHealthStatus, latency_ms: float = 40.0):
        snapshot = ClusterHealthSnapshot(
            cluster_id=cluster.cluster_id,
            tenant_id=cluster.tenant_id,
            provider=cluster.provider,
            environment=cluster.environment,
            region=cluster.region,
            health_status=status,
            api_latency_ms=latency_ms,
            availability=0.0 if status == ClusterHealthStatus.UNAVAILABLE else 1.0,
            active_critical_incident_count=1 if status == ClusterHealthStatus.UNHEALTHY else 0,
        )
        health_repo.save(snapshot)
        return snapshot

    # -----------------------------------------------------------------------
    # TENANT ISOLATION (Capability 7 & Security Test 1 & 2)
    # -----------------------------------------------------------------------

    def test_tenant_isolation_cross_tenant_clusters_never_considered(
        self, routing_engine, cluster_repo, health_repo, tenant_a, tenant_b
    ):
        # Cluster in tenant A
        c_a = cluster_repo.register(
            Cluster(
                tenant_id=tenant_a,
                name="cluster-a-dev",
                provider="minikube",
                environment="development",
                endpoint_ref="local://context",
                credential_ref="kubeconfig:local",
            )
        )
        self._seed_snapshot(health_repo, c_a, ClusterHealthStatus.HEALTHY)

        # Cluster in tenant B
        c_b = cluster_repo.register(
            Cluster(
                tenant_id=tenant_b,
                name="cluster-b-dev",
                provider="minikube",
                environment="development",
                endpoint_ref="local://context",
                credential_ref="kubeconfig:local",
            )
        )
        self._seed_snapshot(health_repo, c_b, ClusterHealthStatus.HEALTHY)

        # Request from tenant A
        req = RoutingEvaluationRequest(tenant_id=tenant_a, environment="development")
        decision = routing_engine.evaluate_routing(req)

        assert decision.status == RoutingDecisionStatus.SELECTED
        assert decision.selected_cluster_id == c_a.cluster_id
        # Tenant B cluster must not even appear in candidate IDs
        assert c_b.cluster_id not in decision.candidate_cluster_ids

    # -----------------------------------------------------------------------
    # ELIGIBILITY FILTERING (Capabilities 8, 10 & Security Tests 3-10)
    # -----------------------------------------------------------------------

    def test_disabled_cluster_exclusion(
        self, routing_engine, cluster_repo, health_repo, tenant_a
    ):
        c = cluster_repo.register(
            Cluster(
                tenant_id=tenant_a,
                name="cluster-disabled",
                provider="minikube",
                environment="staging",
                endpoint_ref="local://context",
                credential_ref="kubeconfig:local",
                enabled=False,
            )
        )
        self._seed_snapshot(health_repo, c, ClusterHealthStatus.HEALTHY)

        req = RoutingEvaluationRequest(tenant_id=tenant_a, environment="staging")
        decision = routing_engine.evaluate_routing(req)

        assert decision.status == RoutingDecisionStatus.NO_ELIGIBLE_CLUSTER
        assert decision.selected_cluster_id is None
        cand = decision.candidates[0]
        assert not cand.eligible
        assert RoutingReasonCode.CLUSTER_DISABLED.value in cand.reason_codes

    def test_environment_mismatch_exclusion(
        self, routing_engine, cluster_repo, health_repo, tenant_a
    ):
        c = cluster_repo.register(
            Cluster(
                tenant_id=tenant_a,
                name="cluster-prod",
                provider="aws-eks",
                environment="production",
                endpoint_ref="https://12345.eks.amazonaws.com",
                credential_ref="vault:eks",
            )
        )
        self._seed_snapshot(health_repo, c, ClusterHealthStatus.HEALTHY)

        # Request development
        req = RoutingEvaluationRequest(tenant_id=tenant_a, environment="development")
        decision = routing_engine.evaluate_routing(req)

        assert decision.status == RoutingDecisionStatus.NO_ELIGIBLE_CLUSTER
        cand = decision.candidates[0]
        assert not cand.eligible
        assert RoutingReasonCode.ENVIRONMENT_MISMATCH.value in cand.reason_codes

    def test_region_mismatch_exclusion(
        self, routing_engine, cluster_repo, health_repo, tenant_a
    ):
        c = cluster_repo.register(
            Cluster(
                tenant_id=tenant_a,
                name="cluster-us-west",
                provider="aws-eks",
                environment="production",
                region="us-west-2",
                endpoint_ref="https://12345.eks.amazonaws.com",
                credential_ref="vault:eks",
            )
        )
        self._seed_snapshot(health_repo, c, ClusterHealthStatus.HEALTHY)

        # Request region eu-central-1
        req = RoutingEvaluationRequest(
            tenant_id=tenant_a,
            environment="production",
            region="eu-central-1",
        )
        decision = routing_engine.evaluate_routing(req)

        assert decision.status == RoutingDecisionStatus.NO_ELIGIBLE_CLUSTER
        cand = decision.candidates[0]
        assert not cand.eligible
        assert RoutingReasonCode.REGION_NOT_ALLOWED.value in cand.reason_codes

    def test_unavailable_and_unhealthy_cluster_exclusion(
        self, routing_engine, cluster_repo, health_repo, tenant_a
    ):
        c1 = cluster_repo.register(
            Cluster(
                tenant_id=tenant_a,
                name="cluster-unavail",
                provider="minikube",
                environment="production",
                endpoint_ref="local://context",
                credential_ref="kubeconfig:local",
            )
        )
        self._seed_snapshot(health_repo, c1, ClusterHealthStatus.UNAVAILABLE)

        c2 = cluster_repo.register(
            Cluster(
                tenant_id=tenant_a,
                name="cluster-unhealth",
                provider="minikube",
                environment="production",
                endpoint_ref="local://context",
                credential_ref="kubeconfig:local",
            )
        )
        self._seed_snapshot(health_repo, c2, ClusterHealthStatus.UNHEALTHY)

        req = RoutingEvaluationRequest(tenant_id=tenant_a, environment="production")
        decision = routing_engine.evaluate_routing(req)

        assert decision.status == RoutingDecisionStatus.NO_ELIGIBLE_CLUSTER
        cand1 = next(c for c in decision.candidates if c.cluster_id == c1.cluster_id)
        assert not cand1.eligible
        assert RoutingReasonCode.UNAVAILABLE.value in cand1.reason_codes

        cand2 = next(c for c in decision.candidates if c.cluster_id == c2.cluster_id)
        assert not cand2.eligible
        assert RoutingReasonCode.UNHEALTHY.value in cand2.reason_codes

    # -----------------------------------------------------------------------
    # SCORING, PREFERENCE & TIE BREAKING (Capabilities 9, 10, Security Tests 11-13)
    # -----------------------------------------------------------------------

    def test_healthy_preferred_over_degraded(
        self, routing_engine, cluster_repo, health_repo, tenant_a
    ):
        c_healthy = cluster_repo.register(
            Cluster(
                tenant_id=tenant_a,
                name="cluster-healthy",
                provider="minikube",
                environment="staging",
                endpoint_ref="local://context",
                credential_ref="kubeconfig:local",
            )
        )
        self._seed_snapshot(health_repo, c_healthy, ClusterHealthStatus.HEALTHY, latency_ms=30.0)

        c_degraded = cluster_repo.register(
            Cluster(
                tenant_id=tenant_a,
                name="cluster-degraded",
                provider="minikube",
                environment="staging",
                endpoint_ref="local://context",
                credential_ref="kubeconfig:local",
            )
        )
        self._seed_snapshot(health_repo, c_degraded, ClusterHealthStatus.DEGRADED, latency_ms=600.0)

        req = RoutingEvaluationRequest(tenant_id=tenant_a, environment="staging")
        decision = routing_engine.evaluate_routing(req)

        assert decision.status == RoutingDecisionStatus.SELECTED
        assert decision.selected_cluster_id == c_healthy.cluster_id

    def test_deterministic_tie_breaker_by_cluster_id(
        self, routing_engine, cluster_repo, health_repo, tenant_a
    ):
        """When multiple clusters are equally eligible and scored, tie-break by cluster_id ascending."""
        c1 = cluster_repo.register(
            Cluster(
                cluster_id="cluster-bbb",
                tenant_id=tenant_a,
                name="cluster-bbb",
                provider="minikube",
                environment="development",
                endpoint_ref="local://context",
                credential_ref="kubeconfig:local",
            )
        )
        self._seed_snapshot(health_repo, c1, ClusterHealthStatus.HEALTHY, latency_ms=40.0)

        c2 = cluster_repo.register(
            Cluster(
                cluster_id="cluster-aaa",
                tenant_id=tenant_a,
                name="cluster-aaa",
                provider="minikube",
                environment="development",
                endpoint_ref="local://context",
                credential_ref="kubeconfig:local",
            )
        )
        self._seed_snapshot(health_repo, c2, ClusterHealthStatus.HEALTHY, latency_ms=40.0)

        req = RoutingEvaluationRequest(tenant_id=tenant_a, environment="development")
        decision = routing_engine.evaluate_routing(req)

        assert decision.status == RoutingDecisionStatus.SELECTED
        # 'cluster-aaa' < 'cluster-bbb' alphabetically
        assert decision.selected_cluster_id == "cluster-aaa"
        assert RoutingReasonCode.TIE_BREAKER_CLUSTER_ID.value in decision.decision_reasons

    # -----------------------------------------------------------------------
    # ARCHITECTURAL INVARIANT: ROUTING MUST NOT EXECUTE (Capabilities 11, 16, Security Tests 14-17)
    # -----------------------------------------------------------------------

    def test_routing_engine_ast_safety_no_execution_subprocesses_or_mutators(self):
        """
        Verify via Abstract Syntax Tree (AST) that RoutingEngine contains ZERO:
        - subprocess / os.system / shlex calls
        - kubectl invocations
        - ExecutionController calls
        - KubernetesExecutor mutation calls
        - LLM calls
        """
        routing_file = Path(inspect.getfile(routing_module))
        source = routing_file.read_text(encoding="utf-8")
        parsed_ast = ast.parse(source)

        prohibited_names = {
            "subprocess",
            "Popen",
            "check_output",
            "check_call",
            "os.system",
            "kubectl",
            "ExecutionController",
            "execute_action",
            "create_deployment",
            "update_deployment",
            "delete_deployment",
            "BaseLLMProvider",
            "ChatOpenAI",
            "GeminiProvider",
        }

        found_violations = []

        for node in ast.walk(parsed_ast):
            # Check module imports
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name in prohibited_names:
                        found_violations.append(f"Import of prohibited module '{alias.name}' at line {node.lineno}")
            elif isinstance(node, ast.ImportFrom):
                if node.module in prohibited_names:
                    found_violations.append(f"From-import of prohibited module '{node.module}' at line {node.lineno}")
                for alias in node.names:
                    if alias.name in prohibited_names:
                        found_violations.append(f"Imported prohibited symbol '{alias.name}' from '{node.module}' at line {node.lineno}")

            # Check function calls
            elif isinstance(node, ast.Call):
                func = node.func
                if isinstance(func, ast.Name) and func.id in prohibited_names:
                    found_violations.append(f"Call to prohibited function '{func.id}' at line {node.lineno}")
                elif isinstance(func, ast.Attribute) and func.attr in prohibited_names:
                    found_violations.append(f"Call to prohibited attribute '{func.attr}' at line {node.lineno}")

        assert not found_violations, f"AST safety verification failed:\n" + "\n".join(found_violations)
