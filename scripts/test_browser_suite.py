import asyncio, os, sys
from playwright.async_api import async_playwright

async def main():
    async with async_playwright() as p:
        browser = await p.chromium.launch(
            executable_path='/home/sdash/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',
            args=['--no-sandbox', '--disable-setuid-sandbox']
        )
        context = await browser.new_context(viewport={'width': 1280, 'height': 800})
        page = await context.new_page()

        console_errors = []
        def on_console(msg):
            print(f"  [CONSOLE {msg.type.upper()}] {msg.text}", flush=True)
            if msg.type == 'error':
                console_errors.append(msg.text)
        page.on('console', on_console)
        page.on('pageerror', lambda err: (console_errors.append(str(err)), print(f"  [PAGEERROR] {err}", flush=True)))

        print("=== TEST 1: DASHBOARD ===", flush=True)
        await page.goto('http://127.0.0.1:8000')
        await page.wait_for_selector('#header-page-title')
        assert await page.text_content('#header-page-title') == 'Dashboard'
        await page.screenshot(path='docs/project/ss_01_dashboard.png')
        print("✓ Dashboard screenshot saved", flush=True)

        print("=== TEST 2: LOW-RISK DEPLOYMENT (JOURNEY 1) ===", flush=True)
        await page.click('.nav-item[data-page="agent"]')
        await page.wait_for_selector('#prompt-input')
        await page.click('.preset-chip[data-prompt*="nginx"]')
        await page.click('#task-submit-btn')
        await page.wait_for_selector('#active-task-container', state='visible')

        for _ in range(30):
            st = (await page.text_content('#active-task-status')).strip()
            if st == 'SUCCESS':
                print(f"✓ Task completed with status: {st}", flush=True)
                break
            await asyncio.sleep(0.5)
        assert (await page.text_content('#active-task-status')).strip() == 'SUCCESS'
        await page.screenshot(path='docs/project/ss_02_task_success.png')

        print("=== TEST 3: HIGH-RISK DEPLOYMENT & APPROVE (JOURNEY 2) ===", flush=True)
        await page.fill('#prompt-input', 'Deploy payment-service 2.4.1 to production')
        await page.select_option('#env-select-visible', 'production')
        await page.click('#task-submit-btn')
        for _ in range(30):
            st = (await page.text_content('#active-task-status')).strip()
            if st == 'AWAITING_APPROVAL':
                print("✓ Task reached AWAITING_APPROVAL", flush=True)
                break
            await asyncio.sleep(0.5)
        assert (await page.text_content('#active-task-status')).strip() == 'AWAITING_APPROVAL'

        await page.wait_for_selector('.approval-item')
        await page.click('.approval-item .btn-success')
        await page.wait_for_selector('#approval-decision-modal.active', state='visible')
        await page.screenshot(path='docs/project/ss_03_approval_modal.png')
        await page.click('#modal-confirm-approve')
        await page.wait_for_selector('#approval-decision-modal', state='hidden')
        print("✓ Approval modal closed after approval", flush=True)

        for _ in range(40):
            st = (await page.text_content('#active-task-status')).strip()
            if st == 'SUCCESS':
                print("✓ High-risk task resumed to SUCCESS", flush=True)
                break
            await asyncio.sleep(0.5)
        assert (await page.text_content('#active-task-status')).strip() == 'SUCCESS'

        print("=== TEST 4: HIGH-RISK REJECTION (JOURNEY 3) ===", flush=True)
        await page.fill('#prompt-input', 'Deploy critical-database 1.0 to production')
        await page.select_option('#env-select-visible', 'production')
        await page.click('#task-submit-btn')
        for _ in range(30):
            st = (await page.text_content('#active-task-status')).strip()
            if st == 'AWAITING_APPROVAL':
                break
            await asyncio.sleep(0.5)
        await page.click('.approval-item .btn-success')
        await page.wait_for_selector('#approval-decision-modal.active', state='visible')
        await page.click('#modal-confirm-reject')
        await page.wait_for_selector('#confirm-modal.active', state='visible')
        await page.click('#confirm-ok-btn')
        await page.wait_for_selector('#confirm-modal', state='hidden')
        await page.wait_for_selector('#approval-decision-modal', state='hidden')
        for _ in range(20):
            st = (await page.text_content('#active-task-status')).strip()
            if st == 'REJECTED':
                print("✓ Task rejected cleanly: REJECTED", flush=True)
                break
            await asyncio.sleep(0.3)
        assert (await page.text_content('#active-task-status')).strip() == 'REJECTED'

        print("=== TEST 5: SIMULATION FAILURE (JOURNEY 4) ===", flush=True)
        await page.fill('#prompt-input', 'Deploy bad-service force-sim-fail to dev')
        await page.select_option('#env-select-visible', 'development')
        await page.click('#task-submit-btn')
        for _ in range(20):
            st = (await page.text_content('#active-task-status')).strip()
            if st == 'SIMULATION_FAILED':
                print("✓ Simulation failure caught: SIMULATION_FAILED", flush=True)
                break
            await asyncio.sleep(0.3)
        assert (await page.text_content('#active-task-status')).strip() == 'SIMULATION_FAILED'

        print("=== TEST 6: EXECUTION FAILURE & ROLLBACK (JOURNEY 5) ===", flush=True)
        await page.fill('#prompt-input', 'Deploy unstable-service force-exec-fail to dev')
        await page.select_option('#env-select-visible', 'development')
        await page.click('#task-submit-btn')
        for _ in range(40):
            st = (await page.text_content('#active-task-status')).strip()
            if st == 'ROLLED_BACK':
                print("✓ Rollback executed: ROLLED_BACK", flush=True)
                break
            await asyncio.sleep(0.4)
        assert (await page.text_content('#active-task-status')).strip() == 'ROLLED_BACK'

        print("=== TEST 7: DEPLOYMENTS & DETAIL DRAWER (JOURNEY 6) ===", flush=True)
        await page.click('.nav-item[data-page="deployments"]')
        await page.wait_for_selector('.depl-row')
        rows = await page.query_selector_all('.depl-row')
        print(f"Found {len(rows)} deployment rows", flush=True)
        assert len(rows) >= 3
        await page.screenshot(path='docs/project/ss_04_deployments.png')

        # Open drawer
        await rows[0].click()
        await page.wait_for_selector('#depl-detail-overlay.active', state='visible')
        print("✓ Deployment drawer opened", flush=True)
        await page.screenshot(path='docs/project/ss_05_deploy_drawer.png')
        await page.click('#depl-detail-panel button:has-text("✕")')
        await page.wait_for_selector('#depl-detail-overlay', state='hidden')
        print("✓ Deployment drawer closed", flush=True)

        # Test Search
        search_box = await page.wait_for_selector('#depl-search-input')
        await search_box.fill('payments')
        await page.wait_for_function("document.querySelectorAll('.depl-row').length === 1")
        filtered = await page.query_selector_all('.depl-row')
        print(f"Filtered deployments: {len(filtered)}", flush=True)
        assert len(filtered) == 1
        await search_box.fill('')
        await page.wait_for_function("document.querySelectorAll('.depl-row').length >= 3")

        print("=== TEST 8: INFRASTRUCTURE (JOURNEY 7) ===", flush=True)
        await page.click('.nav-item[data-page="infrastructure"]')
        await page.wait_for_selector('.workload-item')
        workloads = await page.query_selector_all('.workload-item')
        print(f"Found {len(workloads)} workloads", flush=True)
        assert len(workloads) >= 3
        await page.screenshot(path='docs/project/ss_06_infrastructure.png')

        print("=== TEST 9: ACTIVITY & PAYLOAD EXPANSION (JOURNEY 8) ===", flush=True)
        await page.click('.nav-item[data-page="activity"]')
        await page.wait_for_selector('.audit-entry')
        events = await page.query_selector_all('.audit-entry')
        print(f"Found {len(events)} events", flush=True)
        assert len(events) >= 5
        details_toggle = await page.wait_for_selector('.audit-payload-toggle')
        await details_toggle.click()
        await page.wait_for_selector('.audit-payload', state='visible')
        await page.screenshot(path='docs/project/ss_07_activity.png')
        print("✓ Activity payload expanded and screenshot saved", flush=True)

        print("=== TEST 10: GLOBAL SEARCH (⌘K) (JOURNEY 9) ===", flush=True)
        await page.keyboard.press('Control+k')
        await page.wait_for_selector('#search-modal.active', state='visible')
        await page.fill('#search-input', 'nginx')
        await asyncio.sleep(0.3)
        results = await page.query_selector_all('.search-result-item')
        print(f"Global search returned {len(results)} items", flush=True)
        assert len(results) >= 1
        await page.screenshot(path='docs/project/ss_08_search_modal.png')
        await page.keyboard.press('Escape')
        await page.wait_for_selector('#search-modal', state='hidden')
        print("✓ Global search modal closed", flush=True)

        print("=== TEST 11: SETTINGS & THEME (JOURNEY 10) ===", flush=True)
        await page.click('.nav-item[data-page="settings"]')
        await page.wait_for_selector('#settings-user-id')
        await page.fill('#settings-user-id', 'lead-devops')
        await page.fill('#settings-tenant-id', 'enterprise-acme')
        await page.click('button:has-text("Save identity")')
        await asyncio.sleep(0.3)
        sidebar_user = await page.text_content('#sidebar-user-name')
        print(f"Sidebar user updated to: {sidebar_user}", flush=True)
        assert sidebar_user == 'lead-devops'
        await page.screenshot(path='docs/project/ss_09_settings.png')

        # Test Dark mode and return to Light
        await page.click('button[aria-label="Dark theme"]')
        assert await page.evaluate("document.documentElement.classList.contains('dk')") is True
        await page.click('button[aria-label="Light theme"]')
        assert await page.evaluate("!document.documentElement.classList.contains('dk')") is True
        print("✓ Light theme restored", flush=True)

        print("=== TEST 12: RESPONSIVE VIEWPORT TESTS ===", flush=True)
        for w, h in [(1440, 900), (1024, 768), (800, 600), (375, 667)]:
            await page.set_viewport_size({"width": w, "height": h})
            await asyncio.sleep(0.2)
            has_h_overflow = await page.evaluate("document.documentElement.scrollWidth > window.innerWidth")
            print(f"Viewport {w}x{h} - Horizontal overflow: {has_h_overflow}", flush=True)
            assert not has_h_overflow, f"Horizontal overflow at {w}x{h}"

        print("=== CONSOLE ERRORS AUDIT ===", flush=True)
        print(f"Total console errors: {len(console_errors)}", flush=True)
        if console_errors:
            for ce in console_errors:
                print("  ERROR:", ce, flush=True)
        assert len(console_errors) == 0, "Console errors must be 0"

        print("\n🎉 ALL 12 REAL BROWSER TESTS PASSED PERFECTLY WITH ZERO ERRORS! 🎉", flush=True)
        await browser.close()

if __name__ == '__main__':
    asyncio.run(main())
