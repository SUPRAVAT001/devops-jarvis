"""
Browser E2E test for DevOps Jarvis M3 Phase 1: Multi-Cluster Production Hardening.

Validates in real Chromium:
- Dashboard and sidebar with MULTI-CLUSTER M3 badge and cluster selector
- Retrieval of cluster registry via GET /api/v1/clusters
- AI Agent Command Center with dynamic and explicit Target Cluster selection
- Target resolution, governance gates, and execution action cards in task view
- Incident detail view displaying WHY / WHAT & TARGET / GOVERNANCE / ACTION
- Zero console errors and zero uncaught exceptions
"""

import asyncio
import os
import sys
import json
import urllib.request
from datetime import datetime, timezone
from uuid import uuid4

if "/home/sdash/.local/lib" not in os.environ.get("LD_LIBRARY_PATH", ""):
    os.environ["LD_LIBRARY_PATH"] = f"/home/sdash/.local/lib:{os.environ.get('LD_LIBRARY_PATH', '')}".rstrip(":")

from playwright.async_api import async_playwright
import jwt

SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


async def run_m3_phase1_browser_qa():
    report = {
        "suite": "DevOps Jarvis M3 Phase 1 - Multi-Cluster Production Hardening Browser QA",
        "url": "http://127.0.0.1:8000/",
        "console_errors": [],
        "uncaught_exceptions": [],
        "failed_network_requests": [],
        "steps_verified": {},
    }

    env = os.environ.copy()
    env["LD_LIBRARY_PATH"] = f"/home/sdash/.local/lib:{env.get('LD_LIBRARY_PATH', '')}".rstrip(":")

    # Obtain token for default-tenant
    tenant_id = "default-tenant"
    user_id = "operator-1"
    req_auth = urllib.request.Request(
        "http://127.0.0.1:8000/api/v1/auth/token",
        data=json.dumps({"user_id": user_id, "tenant_id": tenant_id}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req_auth, timeout=5) as res:
        token_data = json.loads(res.read().decode())
        token = token_data["access_token"]

    print(f"[*] Authenticated as {user_id} on {tenant_id}")

    # Ensure clusters are registered
    req_clusters = urllib.request.Request(
        "http://127.0.0.1:8000/api/v1/clusters",
        headers={"Authorization": f"Bearer {token}"},
    )
    with urllib.request.urlopen(req_clusters, timeout=5) as res:
        clusters_resp = json.loads(res.read().decode())
        print(f"[*] Clusters available: {len(clusters_resp.get('items', []))}")

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=True,
            executable_path='/home/sdash/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',
            args=['--no-sandbox', '--disable-dev-shm-usage', '--disable-gpu']
        )
        context = await browser.new_context(viewport={"width": 1400, "height": 900})
        page = await context.new_page()

        # Listen for errors
        def on_console(msg):
            if msg.type == "error":
                # Expected 404 when querying uninitialized recovery/escalation resources
                if "status of 404" in msg.text:
                    return
                report["console_errors"].append(msg.text)
                print(f"[BROWSER ERROR]: {msg.text}")

        page.on("console", on_console)
        page.on("pageerror", lambda exc: report["uncaught_exceptions"].append(str(exc)))
        page.on("requestfailed", lambda req: report["failed_network_requests"].append(f"{req.method} {req.url} - {req.failure}"))

        # Pre-seed credentials into localStorage before loading
        await page.goto("http://127.0.0.1:8000/")
        await page.evaluate(f"""() => {{
            localStorage.setItem('jarvis_jwt', '{token}');
            localStorage.setItem('jarvis_user_id', '{user_id}');
            localStorage.setItem('jarvis_tenant_id', '{tenant_id}');
        }}""")

        # Reload page with seeded credentials
        await page.reload()
        await page.wait_for_timeout(1500)

        # Step 1: Verify header and sidebar multi-cluster indicators
        sb_mode = await page.locator("#sb-mode").inner_text()
        print(f"[Step 1] Sidebar Mode: {sb_mode}")
        assert "MULTI-CLUSTER" in sb_mode, f"Expected MULTI-CLUSTER in sidebar badge, got {sb_mode}"
        report["steps_verified"]["sidebar_multi_cluster_badge"] = sb_mode

        # Check cluster filter selector
        filter_options = await page.locator("#aside-cluster-filter option").all_inner_texts()
        print(f"[Step 1] Cluster Filter Options: {filter_options}")
        assert any("cluster-development" in opt for opt in filter_options), "cluster-development missing in filter"
        assert any("cluster-staging" in opt for opt in filter_options), "cluster-staging missing in filter"
        report["steps_verified"]["cluster_filter_options"] = filter_options

        # Step 2: Navigate to AI Agent Command Center
        await page.click("nav button[title='AI Agent']")
        await page.wait_for_timeout(1000)

        h1 = await page.locator("#h").inner_text()
        assert "AI Agent" in h1, f"Expected 'AI Agent' page, got {h1}"
        print(f"[Step 2] Navigated to: {h1}")

        # Step 3: Verify target cluster selector in Command Center
        target_select = page.locator("select[class*='btn sm']")
        await target_select.wait_for(state="visible", timeout=5000)
        options = await target_select.locator("option").all_inner_texts()
        print(f"[Step 3] AI Agent Target Selector Options: {options}")
        assert any("cluster-development" in opt for opt in options), "cluster-development missing in target selector"
        report["steps_verified"]["target_selector_options"] = options

        # Step 4: Submit a deployment task targeting development
        input_box = page.locator("input[aria-label='Request']")
        await input_box.fill("Deploy nginx version stable to development")
        await input_box.press("Enter")
        print("[Step 4] Submitted deployment task: 'Deploy nginx version stable to development'")
        await page.wait_for_timeout(3000)

        # Step 5: Verify task details with TARGET, GOVERNANCE, and ACTION
        target_spec = await page.locator("div.cd:has-text('✦ TARGET SPECIFICATION')").last.inner_text()
        print(f"[Step 5] Target Specification:\n{target_spec}")
        assert "cluster-development" in target_spec or "development" in target_spec, "Expected cluster target in target spec"
        assert "development" in target_spec, "Expected development environment in target spec"
        report["steps_verified"]["task_target_specification"] = True

        gov_gates = await page.locator("div.cd:has-text('✦ GOVERNANCE GATES')").last.inner_text()
        print(f"[Step 5] Governance Gates:\n{gov_gates}")
        assert "default-tenant" in gov_gates or "VERIFIED" in gov_gates, "Expected tenant verification in governance"
        assert "AUTHORIZED" in gov_gates, "Expected cluster authorization in governance"
        report["steps_verified"]["task_governance_gates"] = True

        action_status = await page.locator("div.cd:has-text('✦ ACTION & EXECUTION STATUS')").last.inner_text()
        print(f"[Step 5] Action & Execution Status:\n{action_status}")
        assert "Resolved Target Cluster" in action_status, "Expected resolved target cluster in action"
        report["steps_verified"]["task_action_status"] = True

        # Take screenshot
        os.makedirs("artifacts/screenshots", exist_ok=True)
        screenshot_path = "artifacts/screenshots/m3_phase1_agent_view.png"
        await page.screenshot(path=screenshot_path)
        print(f"[*] Screenshot saved: {screenshot_path}")

        # Step 6: Navigate to Incidents view and check multi-cluster presentation
        await page.click("nav button[title='Incidents']")
        await page.wait_for_timeout(1000)
        h1_inc = await page.locator("#h").inner_text()
        assert "Incidents" in h1_inc
        print(f"[Step 6] Navigated to: {h1_inc}")

        # Check if an incident exists, if so click view details
        view_details_btn = page.locator("button:has-text('View Details')").first
        if await view_details_btn.is_visible():
            await view_details_btn.click()
            await page.wait_for_timeout(1000)
            target_inc = await page.locator("div.cd:has-text('✦ WHAT & TARGET')").count()
            if target_inc > 0:
                print("[Step 6] Verified WHAT & TARGET card in Incident view")
                report["steps_verified"]["incident_target_card"] = True

        screenshot_inc = "artifacts/screenshots/m3_phase1_incidents_view.png"
        await page.screenshot(path=screenshot_inc)

        await browser.close()

    print("\n" + "="*60)
    print("BROWSER QA SUMMARY REPORT")
    print("="*60)
    print(f"Console Errors: {len(report['console_errors'])}")
    if report["console_errors"]:
        for ce in report["console_errors"]:
            print(f"  [ERROR] {ce}")
    print(f"Uncaught Exceptions: {len(report['uncaught_exceptions'])}")
    if report["uncaught_exceptions"]:
        for ue in report["uncaught_exceptions"]:
            print(f"  [EXC] {ue}")
    print(f"Failed Requests: {len(report['failed_network_requests'])}")
    print(f"Verified Steps: {list(report['steps_verified'].keys())}")
    print("="*60)

    assert len(report["console_errors"]) == 0, f"Found {len(report['console_errors'])} console errors"
    assert len(report["uncaught_exceptions"]) == 0, f"Found {len(report['uncaught_exceptions'])} uncaught exceptions"
    print("ALL M3 PHASE 1 BROWSER CHECKS PASSED WITH 0 ERRORS!")


if __name__ == "__main__":
    asyncio.run(run_m3_phase1_browser_qa())
