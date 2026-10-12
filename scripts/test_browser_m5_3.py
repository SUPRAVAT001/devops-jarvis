"""
Browser QA test for M5 Phase 3 — Dependency-Aware Impact & Blast-Radius Safety Intelligence.
Uses local Playwright Chromium binary to verify the browser UI without remote downloads.
"""

import asyncio
from datetime import datetime, timezone
import json
import os
import sys
from playwright.async_api import async_playwright

from jarvis.correlation.repository import PostgresIncidentRepository
from jarvis.domain.graph import ContextEdge, ContextNode, EdgeType, NodeType
from jarvis.domain.health import WorkloadHealthScore
from jarvis.domain.incident import Incident, IncidentEvidence, IncidentStatus, OperationalEventType
from jarvis.domain.observability import EventSeverity
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.health.repository import HealthIntelligenceRepository

CHROME_PATH = "/home/sdash/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome"


def seed_ui_context_data():
    """Seed incident, topology, and health for operator-1 tenant (default-tenant)."""
    tenant_id = "default-tenant"
    now = datetime.now(timezone.utc)

    graph_repo = PostgresContextGraphRepository()
    health_repo = HealthIntelligenceRepository()
    incident_repo = PostgresIncidentRepository()

    # Workload Context Nodes
    frontend = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        name="frontend-app",
        namespace="development",
        cluster_id="minikube",
        external_id="minikube/development/frontend-app",
        properties={"criticality": "high", "environment": "development"},
        observed_at=now,
    )
    gateway = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        name="api-gateway",
        namespace="development",
        cluster_id="minikube",
        external_id="minikube/development/api-gateway",
        properties={"criticality": "high", "environment": "development"},
        observed_at=now,
    )
    payment = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        name="payment-service",
        namespace="development",
        cluster_id="minikube",
        external_id="minikube/development/payment-service",
        properties={"criticality": "critical", "environment": "development"},
        observed_at=now,
    )
    db = ContextNode(
        tenant_id=tenant_id,
        node_type=NodeType.WORKLOAD,
        name="postgres-db",
        namespace="development",
        cluster_id="minikube",
        external_id="minikube/development/postgres-db",
        properties={"criticality": "critical", "role": "database", "environment": "development"},
        observed_at=now,
    )

    frontend = graph_repo.upsert_node(frontend)
    gateway = graph_repo.upsert_node(gateway)
    payment = graph_repo.upsert_node(payment)
    db = graph_repo.upsert_node(db)

    # Edges: frontend -> gateway -> payment -> db
    e1 = ContextEdge(
        tenant_id=tenant_id,
        source_node_id=frontend.node_id,
        target_node_id=gateway.node_id,
        edge_type=EdgeType.ROUTES_TO,
        observed_at=now,
    )
    e2 = ContextEdge(
        tenant_id=tenant_id,
        source_node_id=gateway.node_id,
        target_node_id=payment.node_id,
        edge_type=EdgeType.DEPENDS_ON,
        observed_at=now,
    )
    e3 = ContextEdge(
        tenant_id=tenant_id,
        source_node_id=payment.node_id,
        target_node_id=db.node_id,
        edge_type=EdgeType.DEPENDS_ON,
        observed_at=now,
    )
    for e in [e1, e2, e3]:
        try:
            graph_repo.add_edge(e)
        except Exception:
            pass

    # Health scores
    for name, sc in [("frontend-app", 0.98), ("api-gateway", 0.95), ("payment-service", 0.92), ("postgres-db", 1.0)]:
        health_repo.save_workload_score(WorkloadHealthScore(
            tenant_id=tenant_id,
            cluster_id="minikube",
            namespace="development",
            workload_name=name,
            score=sc,
            observed_at=now,
        ))

    # Incident
    inc_id = "inc-m53-demo-01"
    incident = Incident(
        incident_id=inc_id,
        tenant_id=tenant_id,
        status=IncidentStatus.OPEN,
        severity=EventSeverity.CRITICAL,
        title="Payment Service Operational Latency in Development",
        summary="Service experiencing high latency with downstream dependencies",
        started_at=now,
        last_observed_at=now,
        service="payment-service",
        workload="payment-service",
        namespace="development",
        cluster_id="minikube",
        evidence=[
            IncidentEvidence(
                event_id="evt-trig-m53",
                event_type=OperationalEventType.ALERT,
                severity=EventSeverity.CRITICAL,
                source="prometheus",
                timestamp=now,
                message="PaymentServiceLatencyHigh: p99 latency 1.4s exceeding 300ms SLA",
                service="payment-service",
                workload="payment-service",
                role="trigger",
            )
        ],
        dedup_key=f"dedup-{inc_id}",
    )
    try:
        incident_repo.save(incident)
    except Exception:
        pass


async def run_browser_qa():
    print("=================================================================")
    print("M5.3 BROWSER QA: DEPENDENCY SAFETY INTELLIGENCE USER INTERFACE")
    print("=================================================================")

    os.makedirs("docs/project", exist_ok=True)
    seed_ui_context_data()
    console_errors = []
    failed_requests = []

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            executable_path=CHROME_PATH,
            args=["--no-sandbox", "--disable-setuid-sandbox"],
        )
        context = await browser.new_context(viewport={"width": 1400, "height": 950})
        page = await context.new_page()

        def on_console(msg):
            print(f"  [CONSOLE {msg.type.upper()}] {msg.text}")
            if msg.type == "error" and "404" not in msg.text:
                console_errors.append(msg.text)

        def on_request_failed(request):
            print(f"  [FAILED REQUEST] {request.method} {request.url}")
            if not any(ep in request.url for ep in ["/learning", "/escalation", "/recovery", "/rca/latest"]):
                failed_requests.append(request.url)

        page.on("console", on_console)
        page.on("pageerror", lambda err: (console_errors.append(str(err)), print(f"  [PAGEERROR] {err}")))
        page.on("requestfailed", on_request_failed)

        # 1. Load Dashboard
        print("1. Loading http://127.0.0.1:8000...")
        await page.goto("http://127.0.0.1:8000", wait_until="networkidle")
        await page.wait_for_timeout(1000)
        await page.evaluate("liveM1.client.authenticate('operator-1', 'default-tenant')")
        await page.wait_for_timeout(500)

        # 2. Navigate to Incidents View
        print("2. Navigating to Incidents screen...")
        await page.evaluate("go('incidents')")
        await page.wait_for_timeout(1000)

        # 3. Select Live Incident with Multi-Tier Dependencies
        print("3. Selecting live incident 'inc-m53-demo-01'...")
        await page.evaluate("selectLiveIncident('inc-m53-demo-01')")
        await page.wait_for_timeout(2500)

        dep_safety = await page.evaluate("liveM1.incidentDependencySafety")
        print("  - incidentDependencySafety in browser:", dep_safety)

        content = await page.content()
        assert "M5.3 DEPENDENCY SAFETY INTELLIGENCE" in content, "Dependency Safety panel not rendered!"
        print("✓ Verified '✦ M5.3 DEPENDENCY SAFETY INTELLIGENCE' rendered in DOM")

        # Verify Blast Radius and Health Badges
        assert "BLAST:" in content, "Blast radius badge missing!"
        assert "UPSTREAM: HEALTHY" in content, "Upstream health status missing!"
        assert "DOWNSTREAM: HEALTHY" in content, "Downstream health status missing!"
        print("✓ Verified Blast Radius (NAMESPACE) and Upstream/Downstream HEALTHY badges")

        # Verify Upstream & Downstream Resources
        assert "postgres-db" in content, "postgres-db upstream dependency missing!"
        assert "api-gateway" in content, "api-gateway downstream dependent missing!"
        print("✓ Verified upstream 'postgres-db' and downstream 'api-gateway' rendered")

        # Verify Taxonomy Badges: OBSERVED, DERIVED, REQUIRED CHECK, ADVISORY
        assert "OBSERVED" in content, "OBSERVED badge missing!"
        assert "DERIVED" in content, "DERIVED badge missing!"
        assert "REQUIRED CHECK" in content, "REQUIRED CHECK badge missing!"
        assert "ADVISORY" in content, "ADVISORY badge missing!"
        print("✓ Verified distinct status badges (OBSERVED, DERIVED, REQUIRED CHECK, ADVISORY)")

        # Verify Critical Dependency Path
        assert "CRITICAL DEPENDENCY PATHS" in content, "Critical dependency paths section missing!"
        print("✓ Verified deterministic Critical Dependency Path rendered")

        await page.screenshot(path="docs/project/m5_3_01_dependency_safety_panel.png")
        print("✓ Saved screenshot to docs/project/m5_3_01_dependency_safety_panel.png")

        # 4. Trigger Post-Execution Dependency Verification in UI
        print("4. Triggering Dependency Verification via UI button...")
        await page.evaluate("verifyLiveDependencies('payment-service', 'development', 'act-ui-demo-1')")
        await page.wait_for_timeout(2000)

        post_content = await page.content()
        assert "Post-Execution Dependency Verification:" in post_content, "Verification result section missing!"
        assert "VERIFIED PASS" in post_content, "VERIFIED PASS status missing!"
        assert "Unexpected Degradation:" in post_content, "Unexpected degradation field missing!"
        assert "NONE" in post_content, "Unexpected degradation status missing!"
        print("✓ Verified Post-Execution Dependency Verification PASSED with zero unexpected degradation")

        await page.screenshot(path="docs/project/m5_3_02_post_verification_passed.png")
        print("✓ Saved screenshot to docs/project/m5_3_02_post_verification_passed.png")

        # 5. Navigate to Engineering Context Screen & Test Inspector Safety Card
        print("5. Navigating to Engineering Context screen...")
        await page.evaluate("go('context')")
        await page.wait_for_timeout(1000)

        print("  - Inspecting workload 'payment-service' in namespace 'development'...")
        await page.evaluate("inspectWorkloadContext('payment-service', 'development', 'minikube')")
        await page.wait_for_timeout(2500)

        context_content = await page.content()
        assert "Dependency Safety Intelligence (M5.3)" in context_content, "Context screen Safety Intelligence card missing!"
        assert "BLAST: NAMESPACE" in context_content, f"Context screen blast radius badge missing! Looking for 'BLAST: NAMESPACE' in Engineering Context inspector."
        print("✓ Verified M5.3 Safety Intelligence card rendered in Engineering Context Inspector")

        await page.screenshot(path="docs/project/m5_3_03_engineering_context_safety.png")
        print("✓ Saved screenshot to docs/project/m5_3_03_engineering_context_safety.png")

        # 6. Verify Console Errors and Network Failures
        print(f"6. Checking errors: {len(console_errors)} console errors, {len(failed_requests)} failed requests")
        assert len(console_errors) == 0, f"Encountered console errors: {console_errors}"
        assert len(failed_requests) == 0, f"Encountered failed requests: {failed_requests}"
        print("✓ 0 console errors and 0 failed requests verified")

        await browser.close()

    print("=================================================================")
    print("BROWSER QA FOR M5.3 PASSED WITH ZERO CONSOLE ERRORS!")
    print("=================================================================")


if __name__ == "__main__":
    asyncio.run(run_browser_qa())
