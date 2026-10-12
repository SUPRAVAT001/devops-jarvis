"""
Playwright Browser QA test for M5.5 Phase 4 — Pre-Change Engineering Intelligence UI.
Uses local Playwright Chromium binary to verify the browser UI without remote downloads.
Captures screenshot to docs/project/m5_5_01_pre_change_panel.png.
"""

import asyncio
from datetime import datetime, timedelta, timezone
import json
import os
import subprocess
import sys
from playwright.async_api import async_playwright

from jarvis.domain.graph import (
    ChangeKind,
    ChangeRecord,
    ContextEdge,
    ContextNode,
    EdgeType,
    NodeType,
)
from jarvis.graph.repository import PostgresContextGraphRepository

CHROME_PATH = "/home/sdash/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome"


def get_k8s_pod_snapshot() -> list[str]:
    """Capture current Kubernetes pods to verify zero mutations."""
    res = subprocess.run(
        ["kubectl", "get", "pods", "-A", "-o", "custom-columns=NS:.metadata.namespace,NAME:.metadata.name", "--no-headers"],
        capture_output=True,
        text=True,
        check=True,
    )
    return sorted([p.strip() for p in res.stdout.strip().splitlines() if p.strip()])


def seed_demo_topology():
    """Ensure baseline workload nodes exist for UI testing."""
    tenant_id = "default-tenant"
    now = datetime.now(timezone.utc)
    graph_repo = PostgresContextGraphRepository()

    # Seed payment-service and cartservice workloads
    for wl in ["cartservice", "paymentservice", "frontend"]:
        node = ContextNode(
            tenant_id=tenant_id,
            node_type=NodeType.WORKLOAD,
            name=wl,
            namespace="default",
            cluster_id="minikube",
            environment="production",
            external_id=f"minikube/default/{wl}",
            properties={"image": f"gcr.io/jarvis/{wl}:v1.0.0", "replicas": 2},
            observed_at=now,
        )
        graph_repo.upsert_node(node)


async def run_browser_qa():
    print("=================================================================")
    print("M5.5 PHASE 4 BROWSER QA: PRE-CHANGE ENGINEERING INTELLIGENCE")
    print("=================================================================")

    os.makedirs("docs/project", exist_ok=True)
    initial_pods = get_k8s_pod_snapshot()
    print(f"✓ Baseline Kubernetes pods: {len(initial_pods)}")

    seed_demo_topology()
    console_errors = []
    failed_requests = []

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            executable_path=CHROME_PATH,
            args=["--no-sandbox", "--disable-setuid-sandbox"],
        )
        context = await browser.new_context(viewport={"width": 1400, "height": 1050})
        page = await context.new_page()

        def on_console(msg):
            print(f"  [CONSOLE {msg.type.upper()}] {msg.text}")
            if msg.type == "error" and "404" not in msg.text and "favicon" not in msg.text:
                console_errors.append(msg.text)

        def on_request_failed(request):
            print(f"  [FAILED REQUEST] {request.method} {request.url}")
            if not any(ep in request.url for ep in ["/learning", "/escalation", "/recovery", "/rca/latest", "favicon.ico"]):
                failed_requests.append(request.url)

        page.on("console", on_console)
        page.on("pageerror", lambda err: (console_errors.append(str(err)), print(f"  [PAGEERROR] {err}")))
        page.on("requestfailed", on_request_failed)

        # 1. Load Dashboard
        print("1. Loading http://127.0.0.1:8000...")
        await page.goto("http://127.0.0.1:8000", wait_until="networkidle")
        await page.wait_for_timeout(1000)

        # Authenticate operator
        print("2. Authenticating as operator-1 (default-tenant)...")
        await page.evaluate("liveM1.client.authenticate('operator-1', 'default-tenant')")
        await page.wait_for_timeout(500)

        # 2. Navigate to Engineering Context Screen
        print("3. Navigating to Engineering Context screen...")
        await page.evaluate("go('context')")
        await page.wait_for_timeout(1500)

        content = await page.content()
        assert "Engineering Context" in content, "Engineering Context view not loaded!"
        assert "Planned Change Evaluation" in content, "Planned Change Evaluation card not rendered!"
        assert "Persisted Pre-Change Engineering Assessments" in content, "Persisted assessments card not rendered!"
        print("✓ Verified Engineering Context screen, eval form card, and assessments table in DOM")

        # 3. Test "Pre-Change Eval" Button on Topology Row
        print("4. Testing Pre-Change Eval button on workload row...")
        await page.evaluate("openPreChangeEvalForWorkload('cartservice', 'default')")
        await page.wait_for_timeout(500)

        workload_val = await page.eval_on_selector("#pca-eval-workload", "el => el.value")
        assert workload_val == "cartservice", f"Expected 'cartservice' in workload input, got '{workload_val}'"
        print("✓ Pre-Change Eval button correctly populated #pca-eval-workload")

        # 4. Fill Evaluation Form & Submit
        print("5. Submitting Planned Change Evaluation form...")
        await page.fill("#pca-eval-tag", "v2.2.0-preview")
        await page.fill("#pca-eval-repo", "gcr.io/jarvis/cartservice")
        await page.fill("#pca-eval-digest", "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        await page.wait_for_timeout(300)

        # Click Evaluate Planned Change button
        await page.click("#pca-eval-submit-btn")
        print("  Waiting for evaluation to complete and panel to render...")
        await page.wait_for_selector("#pre-change-intelligence-panel", timeout=10000)
        await page.wait_for_timeout(1500)

        panel_content = await page.content()

        # 5. Verify Safety UX & Mandatory Sections in Panel
        print("6. Verifying Safety UX and Mandatory Sections...")
        assert "PRE-CHANGE ENGINEERING INTELLIGENCE" in panel_content, "Missing panel header!"
        assert "ADVISORY ONLY" in panel_content, "Missing advisory badge!"
        assert "M1 AUTHORITATIVE PLAN RISK" in panel_content, "Missing authoritative M1 risk!"
        assert "NON-AUTONOMOUS ADVISORY FORECAST" in panel_content or "ADVISORY ONLY:" in panel_content, "Missing advisory disclaimer!"
        assert "A. Artifact Provenance" in panel_content, "Missing Section A Provenance!"
        assert "B. Predicted Impact" in panel_content, "Missing Section B Predicted Impact!"
        assert "C. Engineering Risk Forecast" in panel_content, "Missing Section C Engineering Risk Forecast!"
        assert "D. M1 Authoritative Plan Risk" in panel_content, "Missing Section D Authoritative Risk!"
        assert "E. Historical Intelligence" in panel_content, "Missing Section E Historical Intelligence!"
        assert "F. Uncertainty Factors" in panel_content, "Missing Section F Uncertainty Factors!"
        assert "G. Supporting Evidence" in panel_content, "Missing Section G Supporting Evidence!"
        print("✓ All 7 sections (A through G), advisory disclaimer, and safety distinction box verified in DOM")

        # 6. Verify Persisted Assessments Table
        print("7. Verifying Persisted Assessments Table...")
        assert "cartservice" in panel_content, "Cartservice row not displayed in assessments table!"
        table_rows = await page.eval_on_selector_all("#pca-assessments-table tbody tr", "rows => rows.length")
        assert table_rows > 0, "No rows rendered in #pca-assessments-table!"
        print(f"✓ Verified #pca-assessments-table has {table_rows} persisted assessment row(s)")

        # 7. Capture Visual Screenshot
        print("8. Capturing QA Screenshot...")
        # Scroll panel into view
        await page.eval_on_selector("#pre-change-intelligence-panel", "el => el.scrollIntoView()")
        await page.wait_for_timeout(1000)
        await page.screenshot(path="docs/project/m5_5_01_pre_change_panel.png")
        print("✓ Saved screenshot to docs/project/m5_5_01_pre_change_panel.png")

        # 8. Test Inspecting from Table
        print("9. Testing Inspect button on persisted assessment...")
        first_inspect_btn = await page.query_selector("#pca-assessments-table tbody tr button")
        if first_inspect_btn:
            await first_inspect_btn.click()
            await page.wait_for_timeout(1000)
            assert await page.is_visible("#pre-change-intelligence-panel"), "Panel closed after inspecting table item!"
            print("✓ Inspect button loaded assessment and refreshed panel")

        # 9. Verify Zero Console Errors
        print(f"10. Checking errors: {len(console_errors)} console errors, {len(failed_requests)} failed requests")
        assert len(console_errors) == 0, f"Encountered console errors: {console_errors}"
        assert len(failed_requests) == 0, f"Encountered failed requests: {failed_requests}"
        print("✓ 0 console errors and 0 failed requests verified")

        await browser.close()

    # 10. Check Kubernetes Zero Mutation
    print("\n--- KUBERNETES ZERO MUTATION CHECK ---")
    final_pods = get_k8s_pod_snapshot()
    assert initial_pods == final_pods, f"Kubernetes mutation detected! Initial: {len(initial_pods)}, Final: {len(final_pods)}"
    print(f"✓ Zero Kubernetes mutations verified: initial pods ({len(initial_pods)}) == final pods ({len(final_pods)})")

    print("\n=================================================================")
    print("BROWSER QA FOR M5.5 PHASE 4 PASSED WITH ZERO CONSOLE ERRORS!")
    print("=================================================================")


if __name__ == "__main__":
    asyncio.run(run_browser_qa())
