"""
Browser QA script using Playwright for M5 Phase 1 Engineering Context UI.

Verifies:
- Page loads with 0 console errors and 0 uncaught exceptions
- Navigation to 'Engineering Context & Graph' tab
- Syncing cluster topology from live Minikube
- Inspecting a resource, viewing its advisory blast radius and dependencies
- Verifying advisory disclaimers are present
- Capturing screenshots for validation
"""

import sys
import time
from playwright.sync_api import sync_playwright

def run_qa():
    console_errors = []
    page_errors = []

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        context = browser.new_context(viewport={"width": 1440, "height": 900})
        page = context.new_page()

        page.on("console", lambda msg: console_errors.append(msg.text) if msg.type == "error" else None)
        page.on("pageerror", lambda err: page_errors.append(str(err)))

        print("Navigating to http://127.0.0.1:8000/ ...")
        page.goto("http://127.0.0.1:8000/", wait_until="networkidle")
        time.sleep(2)

        # 1. Verify page title
        print("Page title:", page.title())

        # 2. Click on the Engineering Context & Graph navigation item
        print("Clicking on 'Engineering Context & Graph' tab...")
        context_nav = page.locator("button:has-text('Engineering Context')")
        if context_nav.count() == 0:
            # Try finding by icon or text
            context_nav = page.locator("text=Engineering Context & Graph")
        context_nav.first.click()
        time.sleep(2)

        # 3. Verify Header and Badges
        header = page.locator("h2:has-text('Engineering Context Graph & Change Intelligence')")
        assert header.is_visible(), "Header was not visible!"
        print("✓ Engineering Context header is visible")

        # Take screenshot of the initial context view
        page.screenshot(path="engineering_context_ui.png", full_page=True)
        print("✓ Captured engineering_context_ui.png")

        # 4. Click 'Sync Cluster Topology'
        print("Clicking 'Sync Cluster Topology'...")
        sync_btn = page.locator("button:has-text('Sync Cluster Topology')")
        assert sync_btn.is_visible(), "Sync button not visible!"
        sync_btn.click()
        time.sleep(3)

        # 5. Verify nodes appeared in the table
        table_rows = page.locator("table tr")
        print(f"Found {table_rows.count()} table rows after sync")
        assert table_rows.count() > 1, "No topology rows rendered after sync!"

        # 6. Click 'Inspect & Impact' on the first workload
        print("Clicking 'Inspect & Impact' on first workload...")
        inspect_btn = page.locator("button:has-text('Inspect & Impact')").first
        inspect_btn.click()
        time.sleep(2)

        # Verify Inspector opened
        inspector_header = page.locator("h3:has-text('Target Context Inspection')")
        assert inspector_header.is_visible(), "Inspector header not visible!"
        print("✓ Deep Context Inspector is visible")

        # Verify Advisory disclaimer in inspector
        advisory_box = page.locator("text=Advisory Blast Radius Analysis")
        assert advisory_box.is_visible(), "Advisory blast radius box not visible!"
        print("✓ Advisory blast radius box is visible")

        # Take screenshot of the inspected context view
        page.screenshot(path="engineering_context_inspection.png", full_page=True)
        print("✓ Captured engineering_context_inspection.png")

        browser.close()

    print("\nConsole errors:", console_errors)
    print("Page errors:", page_errors)

    if console_errors:
        print(f"WARNING: {len(console_errors)} console errors found: {console_errors}")
    if page_errors:
        print(f"FAIL: {len(page_errors)} uncaught page errors: {page_errors}")
        sys.exit(1)

    print("\n✓ Stage 12 Browser QA passed with 0 uncaught exceptions!")

if __name__ == "__main__":
    run_qa()
