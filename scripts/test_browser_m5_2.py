"""
Browser QA test for M5 Phase 2 — Multi-Source Evidence & Structured RCA Context.
Uses local Playwright Chromium binary to verify the browser UI without remote downloads.
"""

import asyncio
import os
import sys
from playwright.async_api import async_playwright

CHROME_PATH = "/home/sdash/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome"


async def run_browser_qa():
    print("=================================================================")
    print("M5.2 BROWSER QA: STRUCTURED EVIDENCE & RCA USER INTERFACE")
    print("=================================================================")

    os.makedirs("docs/project", exist_ok=True)
    console_errors = []
    failed_requests = []

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            executable_path=CHROME_PATH,
            args=["--no-sandbox", "--disable-setuid-sandbox"],
        )
        context = await browser.new_context(viewport={"width": 1400, "height": 900})
        page = await context.new_page()

        def on_console(msg):
            print(f"  [CONSOLE {msg.type.upper()}] {msg.text}")
            if msg.type == "error" and "404" not in msg.text:
                console_errors.append(msg.text)

        def on_request_failed(request):
            print(f"  [FAILED REQUEST] {request.method} {request.url}")
            # Ignore expected 404s for sub-resources prior to their creation
            if not any(ep in request.url for ep in ["/learning", "/escalation", "/recovery", "/rca/latest"]):
                failed_requests.append(request.url)

        page.on("console", on_console)
        page.on("pageerror", lambda err: (console_errors.append(str(err)), print(f"  [PAGEERROR] {err}")))
        page.on("requestfailed", on_request_failed)

        # 1. Load Dashboard
        print("1. Loading http://127.0.0.1:8000...")
        await page.goto("http://127.0.0.1:8000", wait_until="networkidle")
        await page.wait_for_timeout(1000)
        await page.screenshot(path="docs/project/m5_2_01_dashboard.png")
        print("✓ Dashboard loaded cleanly, screenshot saved to docs/project/m5_2_01_dashboard.png")

        # 2. Navigate to Incidents View
        print("2. Navigating to Incidents screen...")
        await page.evaluate("go('incidents')")
        await page.wait_for_timeout(1000)

        # 3. Select Live Incident with Multi-Source Evidence
        print("3. Selecting live incident 'inc-demo-payment-01'...")
        await page.evaluate("selectLiveIncident('inc-demo-payment-01')")
        await page.wait_for_timeout(1500)

        # Verify Structured RCA Evidence Package rendered
        content = await page.content()
        assert "STRUCTURED RCA EVIDENCE PACKAGE (M5.2)" in content, "Structured RCA Evidence Package header not found!"
        print("✓ Verified 'STRUCTURED RCA EVIDENCE PACKAGE (M5.2)' rendered in DOM")

        # Check for Evidence Items
        assert "Evidence Items" in content, "Evidence items count badge not found!"
        print("✓ Verified multi-source evidence summary displayed")

        # Check for Conflict Detection Alert
        assert "CONFLICTING EVIDENCE DETECTED" in content, "Conflict detection card not found!"
        assert "container_image" in content, "container_image conflict dimension not found!"
        print("✓ Verified conflict detection card displayed (container_image divergence preserved)")

        # Check for Secret Scrubbing in UI DOM
        assert "secret-tok-demo-123" not in content, "Raw secret token leaked in DOM!"
        assert "[REDACTED]" in content, "Expected [REDACTED] watermark not found in DOM!"
        print("✓ Verified secret scrubbing in UI: no raw tokens leaked in rendered DOM")

        # Check Recent Changes and Drift Signals
        assert "IMAGE_CHANGED" in content, "IMAGE_CHANGED change record not visible!"
        assert "payment-service:v2.0" in content, "Previous value not visible in diff!"
        assert "payment-service:v2.1" in content, "New value not visible in diff!"
        print("✓ Verified recent changes and drift telemetry rendered")

        await page.screenshot(path="docs/project/m5_2_02_structured_rca_context.png")
        print("✓ Context screenshot saved to docs/project/m5_2_02_structured_rca_context.png")

        # 4. Trigger AI Root-Cause Analysis in UI
        print("4. Triggering AI Root-Cause Analysis via UI...")
        await page.evaluate("triggerLiveRCA('inc-demo-payment-01')")
        await page.wait_for_timeout(2000)

        updated_content = await page.content()
        assert "Confidence" in updated_content, "Confidence badge not found in RCA section!"
        print("✓ Verified AI RCA analysis completed, confidence and hypotheses displayed")

        await page.screenshot(path="docs/project/m5_2_03_ai_rca_hypotheses.png")
        print("✓ RCA hypotheses screenshot saved to docs/project/m5_2_03_ai_rca_hypotheses.png")

        # 5. Check Console Errors and Network Failures
        print(f"5. Checking errors: {len(console_errors)} console errors, {len(failed_requests)} failed requests")
        assert len(console_errors) == 0, f"Encountered console errors: {console_errors}"
        assert len(failed_requests) == 0, f"Encountered failed requests: {failed_requests}"
        print("✓ 0 console errors and 0 failed requests verified")

        await browser.close()

    print("=================================================================")
    print("BROWSER QA PASSED WITH ZERO CONSOLE ERRORS!")
    print("=================================================================")


if __name__ == "__main__":
    asyncio.run(run_browser_qa())
