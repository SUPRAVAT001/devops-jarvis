import asyncio
import os
import sys

# Ensure LD_LIBRARY_PATH is set for child processes if not already set
if "/home/sdash/.local/lib" not in os.environ.get("LD_LIBRARY_PATH", ""):
    os.environ["LD_LIBRARY_PATH"] = f"/home/sdash/.local/lib:{os.environ.get('LD_LIBRARY_PATH', '')}".rstrip(":")

from playwright.async_api import async_playwright

async def run_smoke_test():
    print("STEP 1: Initializing Playwright and launching Chromium...")
    async with async_playwright() as p:
        browser = await p.chromium.launch(
            executable_path='/home/sdash/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',
            args=['--no-sandbox', '--disable-setuid-sandbox', '--disable-gpu']
        )
        print("  ✓ Chromium launched successfully.")
        
        print("STEP 2: Opening a local HTML page...")
        context = await browser.new_context()
        page = await context.new_page()
        # Set simple HTML content directly
        html_content = """<!DOCTYPE html>
<html>
<head><title>Smoke Test</title></head>
<body>
  <div id="target">Initial Text</div>
</body>
</html>"""
        await page.set_content(html_content)
        print("  ✓ Local HTML loaded successfully.")
        
        print("STEP 3: Executing JavaScript...")
        result = await page.evaluate("""() => {
            const el = document.getElementById('target');
            el.textContent = 'JavaScript Executed Successfully: ' + (2 + 2);
            return {
                title: document.title,
                calculated: 2 + 2,
                userAgent: navigator.userAgent
            };
        }""")
        print(f"  ✓ JavaScript executed. Evaluated payload: {result}")
        
        print("STEP 4: Reading DOM content...")
        target_text = await page.text_content("#target")
        print(f"  ✓ Read DOM content: '#target' = '{target_text}'")
        assert target_text == "JavaScript Executed Successfully: 4", f"Unexpected content: {target_text}"
        
        print("STEP 5: Closing browser...")
        await context.close()
        await browser.close()
        print("  ✓ Browser closed cleanly.")
        print("\n*** BROWSER SMOKE TEST PASSED ***")

if __name__ == "__main__":
    asyncio.run(run_smoke_test())
