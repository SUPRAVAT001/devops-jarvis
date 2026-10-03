import asyncio
import traceback
from playwright.async_api import async_playwright

async def run():
    async with async_playwright() as p:
        try:
            browser = await p.chromium.launch(
                executable_path='/home/sdash/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',
                args=['--no-sandbox', '--disable-setuid-sandbox']
            )
            context = await browser.new_context(viewport={'width': 1440, 'height': 900})
            page = await context.new_page()

            errors = []
            requests_failed = []
            
            page.on("console", lambda msg: print(f"CONSOLE [{msg.type}]: {msg.text}"))
            page.on("pageerror", lambda exc: errors.append(str(exc)))
            page.on("requestfailed", lambda req: requests_failed.append(req.url))

            print("Loading page...")
            await page.goto("http://localhost:8080/devops-ai-agent-v2.1.html", wait_until="networkidle")

            print("Checking basic elements...")
            await page.wait_for_selector("#sb")
            print("Sidebar found.")

            print("Navigating through pages...")
            pages_to_test = ["dashboard", "agent", "pipelines", "deployments", "infrastructure", "containers", "logs", "monitoring", "incidents", "automation", "security", "integrations", "settings"]

            for p_name in pages_to_test:
                print(f"Testing {p_name}...")
                await page.evaluate(f"go('{p_name}')")
                await asyncio.sleep(0.5)

            print("Testing Command Palette...")
            await page.keyboard.press("Control+k")
            await asyncio.sleep(0.5)
            await page.keyboard.press("Escape")
            await asyncio.sleep(0.5)

            print("Testing Incident fix...")
            await page.evaluate("go('incidents')")
            await asyncio.sleep(0.5)
            
            # Click fix button
            try:
                await page.click("text=Review & approve…")
                await asyncio.sleep(0.5)
                await page.click("text=Approve & Execute")
                await asyncio.sleep(0.5)
            except Exception as e:
                print("Could not fix incident:", e)

            print("Closing browser...")
            await browser.close()
            
            print("--- RESULTS ---")
            print(f"Page Errors: {len(errors)}")
            for e in errors:
                print(f"  - {e}")
            print(f"Failed Requests: {len(requests_failed)}")
            for r in requests_failed:
                print(f"  - {r}")

        except Exception as e:
            traceback.print_exc()

asyncio.run(run())
