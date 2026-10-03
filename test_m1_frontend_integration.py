import asyncio
import os
import sys
import json
import urllib.request

# Ensure LD_LIBRARY_PATH is set
if "/home/sdash/.local/lib" not in os.environ.get("LD_LIBRARY_PATH", ""):
    os.environ["LD_LIBRARY_PATH"] = f"/home/sdash/.local/lib:{os.environ.get('LD_LIBRARY_PATH', '')}".rstrip(":")

from playwright.async_api import async_playwright

async def run_m1_frontend_integration_qa():
    report = {
        "suite": "DevOps Jarvis V2.1 -> M1 Control Plane Live Integration",
        "url": "http://127.0.0.1:8000/",
        "console_errors": [],
        "uncaught_exceptions": [],
        "failed_network_requests": [],
        "network_traffic": [],
        "security_violations": [],
        "steps_verified": {}
    }

    env = os.environ.copy()
    env["LD_LIBRARY_PATH"] = f"/home/sdash/.local/lib:{env.get('LD_LIBRARY_PATH', '')}".rstrip(":")

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            executable_path='/home/sdash/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',
            args=['--no-sandbox', '--disable-setuid-sandbox', '--disable-gpu'],
            env=env
        )
        print(f"============================================================")
        print(f"DEVOPS JARVIS V2.1 -> M1 LIVE INTEGRATION QA")
        print(f"Browser: Chromium ({browser.version})")
        print(f"Target: {report['url']}")
        print(f"============================================================\n")

        context = await browser.new_context(viewport={'width': 1440, 'height': 900})
        page = await context.new_page()

        page.on("console", lambda msg: report["console_errors"].append(msg.text) if msg.type == "error" else None)
        page.on("pageerror", lambda exc: report["uncaught_exceptions"].append(str(exc)))
        
        def handle_request(req):
            report["network_traffic"].append({"method": req.method, "url": req.url})
            # Safety check: No prohibited calls
            prohibited = ["/shell", "/exec", "/kubectl", "/raw-apply", "kubernetes.default"]
            for p_term in prohibited:
                if p_term in req.url.lower():
                    report["security_violations"].append({"url": req.url, "violation": p_term})

        page.on("request", handle_request)
        page.on("requestfailed", lambda req: report["failed_network_requests"].append({"url": req.url, "error": str(req.failure)}))

        # ----------------------------------------------------
        # 1. INITIAL LOAD & AUTHENTICATION
        # ----------------------------------------------------
        print(">>> 1. Loading http://127.0.0.1:8000/ and authenticating...")
        res = await page.goto("http://127.0.0.1:8000/", wait_until="networkidle")
        assert res.status == 200, f"Expected 200, got {res.status}"
        await page.wait_for_timeout(1000)

        # Check status indicator in header
        status_text = await page.locator("#hl").text_content()
        print(f"Header control plane status: '{status_text.strip()}'")
        assert "Control Plane Live" in status_text or "Live" in status_text, f"Unexpected status: {status_text}"
        report["steps_verified"]["1_initial_load_and_auth"] = "PASS"

        # ----------------------------------------------------
        # 2. SYSTEM STATUS TELEMETRY ON DASHBOARD
        # ----------------------------------------------------
        print(">>> 2. Verifying live control plane telemetry table...")
        dashboard_content = await page.locator("#c").text_content()
        assert "Live Control Plane Status" in dashboard_content, "Missing control plane status card"
        assert "minikube" in dashboard_content.lower(), "Missing minikube telemetry"
        assert "postgresql" in dashboard_content.lower() or "postgres" in dashboard_content.lower(), "Missing postgres telemetry"
        assert "opa" in dashboard_content.lower(), "Missing OPA telemetry"
        report["steps_verified"]["2_system_status_telemetry"] = "PASS"

        # ----------------------------------------------------
        # 3. WORKLOAD INSPECTION ON DEPLOYMENTS SCREEN
        # ----------------------------------------------------
        print(">>> 3. Navigating to Deployments screen and inspecting live Minikube workloads...")
        await page.click("nav button:has-text('Deployments')")
        await page.wait_for_timeout(1000)

        deploy_content = await page.locator("#c").text_content()
        assert "Live Kubernetes Workloads (Minikube)" in deploy_content, "Missing live workloads card"
        assert "nginx" in deploy_content, "Expected live deployment 'nginx' in table"
        report["steps_verified"]["3_workload_inspection"] = "PASS"

        # Click refresh workloads button
        await page.click("button:has-text('↻ Refresh')")
        await page.wait_for_timeout(800)
        report["steps_verified"]["3b_workload_refresh"] = "PASS"

        # ----------------------------------------------------
        # 4. NATURAL LANGUAGE TASK SUBMISSION & AUTONOMOUS SUCCESS
        # ----------------------------------------------------
        print(">>> 4. Submitting natural-language task via AI Agent Command Center...")
        await page.click("nav button:has-text('AI Agent')")
        await page.wait_for_timeout(500)

        # Fill request
        prompt = "deploy nginx to development version stable with 1 replicas"
        input_elem = page.locator("input[aria-label='Request']")
        await input_elem.fill(prompt)
        await input_elem.press("Enter")
        await page.wait_for_timeout(1500)

        # Verify task started and is tracking in UI
        agent_content = await page.locator("#c").text_content()
        assert prompt in agent_content, "Submitted prompt not displayed in Agent screen"

        # Wait for task completion (polling runs every 1200ms)
        print("Polling live task until completion...")
        for _ in range(20):
            await page.wait_for_timeout(1000)
            agent_content = await page.locator("#c").text_content()
            if "SUCCESS" in agent_content or "✓ Task completed successfully" in agent_content:
                print("Task reached terminal state: SUCCESS!")
                break
        else:
            raise AssertionError(f"Task did not reach SUCCESS within 20s. Status: {agent_content[:200]}")

        # Verify audit trail details are present
        assert "Audit" in agent_content, "Audit trail summary missing"
        report["steps_verified"]["4_task_submission_and_autonomous_execution"] = "PASS"

        # ----------------------------------------------------
        # 5. APPROVAL-GATED WORKFLOW INTEGRATION
        # ----------------------------------------------------
        print(">>> 5. Testing Approval-Gated Deployment workflow...")
        # Set strict change management flag to require approval
        with open("/tmp/jarvis_strict_change_management", "w") as f:
            f.write("1")

        try:
            # Submit task requiring approval
            await page.click("nav button:has-text('Dashboard')")
            await page.wait_for_timeout(500)

            dash_input = page.locator("#ci")
            await dash_input.fill("deploy nginx to development version stable with 1 replicas")
            await page.click("button:has-text('Execute via M1')")
            await page.wait_for_timeout(2000)

            # Wait for task to pause at awaiting_approval
            for _ in range(15):
                await page.wait_for_timeout(1000)
                agent_content = await page.locator("#c").text_content()
                if "AWAITING_APPROVAL" in agent_content or "Approval Required" in agent_content:
                    print("Task successfully stopped at AWAITING_APPROVAL!")
                    break
            else:
                raise AssertionError(f"Task did not pause at AWAITING_APPROVAL: {agent_content[:200]}")

            report["steps_verified"]["5a_awaiting_approval_pause"] = "PASS"

            # Approve the task using the UI button
            print("Clicking 'Approve & Execute' button...")
            approve_btn = page.locator("button:has-text('Approve & Execute')").first
            await approve_btn.click()
            await page.wait_for_timeout(2000)

            # Wait for resumed task to complete
            print("Waiting for resumed task to complete execution on Minikube...")
            for _ in range(25):
                await page.wait_for_timeout(1000)
                agent_content = await page.locator("#c").text_content()
                if "SUCCESS" in agent_content or "✓ Task completed successfully" in agent_content:
                    print("Resumed task successfully reached SUCCESS!")
                    break
            else:
                raise AssertionError(f"Resumed task did not reach SUCCESS: {agent_content[:200]}")

            report["steps_verified"]["5b_approval_resume_and_success"] = "PASS"

        finally:
            if os.path.exists("/tmp/jarvis_strict_change_management"):
                os.remove("/tmp/jarvis_strict_change_management")

        # ----------------------------------------------------
        # 6. SETTINGS & AUTHENTICATION SESSION INSPECTION
        # ----------------------------------------------------
        print(">>> 6. Inspecting Settings and JWT Session...")
        await page.click("nav button:has-text('Settings')")
        await page.wait_for_timeout(500)
        await page.click("button:has-text('API Keys')")
        await page.wait_for_timeout(500)

        settings_content = await page.locator("#c").text_content()
        assert "Live M1 Authentication Session" in settings_content, "Missing auth session card"
        assert "operator-1" in settings_content, "Missing operator-1 identity"
        assert "default-tenant" in settings_content, "Missing default-tenant identity"

        # Test auth-check button
        await page.click("button:has-text('Test /api/v1/auth-check')")
        await page.wait_for_timeout(500)
        modal_content = await page.locator(".md").text_content()
        assert "Auth Check Successful" in modal_content, "Auth check modal failed"
        await page.click(".md button:has-text('Close')")
        await page.wait_for_timeout(300)
        report["steps_verified"]["6_settings_and_auth_check"] = "PASS"

        # ----------------------------------------------------
        # 7. NAVIGATION & RESPONSIVE VALIDATION
        # ----------------------------------------------------
        print(">>> 7. Testing Command Palette (Ctrl+K) & Escape...")
        await page.keyboard.press("Control+k")
        await page.wait_for_timeout(400)
        assert await page.locator(".md input#pq").is_visible(), "Command palette did not open"
        await page.keyboard.press("Escape")
        await page.wait_for_timeout(400)
        assert not await page.locator(".md").is_visible(), "Modal did not dismiss on Escape"
        report["steps_verified"]["7_keyboard_palette"] = "PASS"

        # ----------------------------------------------------
        # 8. SECURITY & INVARIANT AUDIT
        # ----------------------------------------------------
        print(">>> 8. Verifying Security & Safety Invariants...")
        assert len(report["security_violations"]) == 0, f"Security violations detected: {report['security_violations']}"
        assert len(report["console_errors"]) == 0, f"Console errors detected: {report['console_errors']}"
        assert len(report["uncaught_exceptions"]) == 0, f"Uncaught exceptions detected: {report['uncaught_exceptions']}"
        report["steps_verified"]["8_security_and_console_clean"] = "PASS"

        print("\n============================================================")
        print("ALL BROWSER INTEGRATION CHECKS PASSED: 100% GREEN")
        print("============================================================\n")

        with open("m1_frontend_qa_results.json", "w") as f:
            json.dump(report, f, indent=2)

if __name__ == "__main__":
    asyncio.run(run_m1_frontend_integration_qa())
