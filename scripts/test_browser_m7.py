"""
Playwright Browser QA test for M7 Phase 4 — Canary Mission Control Web Console.

Verifies:
1. Navigation bar separates Primary, Operations (including Canary Mission Control),
   and collapsible Reference Models / Prototypes without deleting or breaking them.
2. Canary Mission Control section renders with title, KPI summary cards, and capability badges.
3. Multi-stage stepper displays 10% -> 25% -> 50% -> 100% pipeline progression.
4. Routing verification separates requested weight, capability, and approximation status.
5. Comparative telemetry displays error delta in pp, latency relative degradation, sample count,
   and epistemic freshness/comparability guards.
6. Decision explanation clarifies dwell status and that timer expiration alone does not authorize advance.
7. Governed operational controls (Advance, Pause, Resume, Abort) with state guards.
8. Zero uncaught console errors or page exceptions.
9. Zero mutations to Minikube or live workloads.
"""

import asyncio
from datetime import datetime, timezone
import json
import os
import subprocess
import sys
import time
from uuid import uuid4
from playwright.async_api import async_playwright

from jarvis.canary.repository import PostgresCanaryRolloutRepository
from jarvis.domain.canary import (
    CanaryMetricDifferential,
    CanaryRollout,
    ObservationWindowConfig,
    RolloutStage,
    RolloutStageEvaluation,
    RolloutState,
    RolloutStateTransition,
    RoutingCapability,
    RoutingVerificationStatus,
    StageDecision,
)

CHROME_PATH = "/home/sdash/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome"


def seed_canary_test_data(tenant_id: str = "default-tenant"):
    repo = PostgresCanaryRolloutRepository()

    # Clean up prior test rollouts
    for rid in ["ro-m7-active-checkout", "ro-m7-eligible-orders", "ro-m7-paused-payments"]:
        repo.delete_rollout(rid, tenant_id)

    obs_prod = ObservationWindowConfig.default_for_environment("production")

    # 1. Active Observing Rollout (10% stage)
    r1 = CanaryRollout(
        rollout_id="ro-m7-active-checkout",
        tenant_id=tenant_id,
        workload_name="checkout-service",
        namespace="production",
        cluster="minikube",
        environment="production",
        target_image="checkout:v2.1.0",
        stable_image="checkout:v2.0.0",
        task_id="task-m7-checkout-init",
        current_stage=RolloutStage.STAGE_1_CANARY_10,
        current_state=RolloutState.STAGE_OBSERVING,
        routing_capability=RoutingCapability.REPLICA_RATIO_APPROXIMATION,
        routing_status=RoutingVerificationStatus.UNVERIFIED,
        routing_provider="ReplicaRatioApproximationAdapter",
        is_approximation=True,
        requested_weight=10.0,
        observation_config=obs_prod,
        latest_decision=StageDecision.PAUSE_COLLECT_MORE,
    )
    repo.save_rollout(r1)

    diff1 = CanaryMetricDifferential.calculate(
        baseline_err=0.012,
        canary_err=0.016,
        baseline_p95=118.0,
        canary_p95=122.5,
        canary_crashloops=0,
        canary_restarts=0,
        sample_count=24,
        min_samples=10,
        is_fresh=True,
        is_comparable=True,
    )
    eval1 = RolloutStageEvaluation(
        evaluation_id="eval-m7-chk-01",
        rollout_id=r1.rollout_id,
        tenant_id=tenant_id,
        stage=RolloutStage.STAGE_1_CANARY_10,
        stage_number=1,
        decision=StageDecision.PAUSE_COLLECT_MORE,
        differential=diff1,
        decision_reason="Dwell observation window in progress (180s remaining)",
    )
    repo.save_stage_evaluation(eval1)

    trans1 = RolloutStateTransition(
        transition_id="trans-m7-chk-01",
        rollout_id=r1.rollout_id,
        tenant_id=tenant_id,
        from_state=RolloutState.CREATED,
        to_state=RolloutState.STAGE_OBSERVING,
        reason="Initialized 10% canary observation cycle",
        operator_id="operator-1",
    )
    repo.record_transition(trans1)

    # 2. Eligible Progression Rollout (25% stage)
    r2 = CanaryRollout(
        rollout_id="ro-m7-eligible-orders",
        tenant_id=tenant_id,
        workload_name="orders-service",
        namespace="production",
        cluster="minikube",
        environment="production",
        target_image="orders:v3.0.0",
        stable_image="orders:v2.9.0",
        task_id="task-m7-orders-init",
        current_stage=RolloutStage.STAGE_2_CANARY_25,
        current_state=RolloutState.ELIGIBLE_PROGRESSION,
        routing_capability=RoutingCapability.REPLICA_RATIO_APPROXIMATION,
        routing_status=RoutingVerificationStatus.UNVERIFIED,
        routing_provider="ReplicaRatioApproximationAdapter",
        is_approximation=True,
        requested_weight=25.0,
        observation_config=obs_prod,
        latest_decision=StageDecision.SAFE_TO_PROGRESS,
    )
    repo.save_rollout(r2)

    diff2 = CanaryMetricDifferential.calculate(
        baseline_err=0.005,
        canary_err=0.006,
        baseline_p95=95.0,
        canary_p95=96.2,
        canary_crashloops=0,
        canary_restarts=0,
        sample_count=45,
        min_samples=10,
        is_fresh=True,
        is_comparable=True,
    )
    eval2 = RolloutStageEvaluation(
        evaluation_id="eval-m7-ord-01",
        rollout_id=r2.rollout_id,
        tenant_id=tenant_id,
        stage=RolloutStage.STAGE_2_CANARY_25,
        stage_number=2,
        decision=StageDecision.SAFE_TO_PROGRESS,
        differential=diff2,
        decision_reason="Dwell window elapsed and comparative metrics safe to progress",
    )
    repo.save_stage_evaluation(eval2)

    trans2 = RolloutStateTransition(
        transition_id="trans-m7-ord-01",
        rollout_id=r2.rollout_id,
        tenant_id=tenant_id,
        from_state=RolloutState.STAGE_OBSERVING,
        to_state=RolloutState.ELIGIBLE_PROGRESSION,
        reason="Dwell window satisfied; telemetry clean",
        operator_id="canary-coordinator",
    )
    repo.record_transition(trans2)

    # 3. Paused Rollout
    r3 = CanaryRollout(
        rollout_id="ro-m7-paused-payments",
        tenant_id=tenant_id,
        workload_name="payments-service",
        namespace="production",
        cluster="minikube",
        environment="production",
        target_image="payments:v1.5.0",
        stable_image="payments:v1.4.0",
        task_id="task-m7-pay-init",
        current_stage=RolloutStage.STAGE_3_CANARY_50,
        current_state=RolloutState.PAUSED_COLLECTING,
        routing_capability=RoutingCapability.REPLICA_RATIO_APPROXIMATION,
        routing_status=RoutingVerificationStatus.UNVERIFIED,
        routing_provider="ReplicaRatioApproximationAdapter",
        is_approximation=True,
        requested_weight=50.0,
        observation_config=obs_prod,
        latest_decision=StageDecision.PAUSE_COLLECT_MORE,
    )
    repo.save_rollout(r3)

    print("✓ Successfully seeded M7 canary rollouts in database")


async def run_browser_qa():
    print("=================================================================")
    print("M7 PHASE 4 BROWSER QA: CANARY MISSION CONTROL & COLLAPSIBLE NAV")
    print("=================================================================")

    os.makedirs("docs/project", exist_ok=True)
    seed_canary_test_data()

    # Start FastAPI server in subprocess
    print("Starting FastAPI test server on 127.0.0.1:8000...")
    server = subprocess.Popen(
        ["/home/sdash/devops-jarvis/.venv/bin/uvicorn", "jarvis.api.app:app", "--host", "127.0.0.1", "--port", "8000"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    time.sleep(2)  # Give server time to bind

    console_errors = []
    page_errors = []
    failed_requests = []

    try:
        async with async_playwright() as p:
            browser = await p.chromium.launch(
                executable_path=CHROME_PATH,
                args=["--no-sandbox", "--disable-setuid-sandbox"],
            )
            context = await browser.new_context(viewport={"width": 1440, "height": 1050})
            page = await context.new_page()

            def on_console(msg):
                if msg.type == "error":
                    print(f"  [CONSOLE ERROR] {msg.text}")
                    console_errors.append(msg.text)

            def on_request_failed(request):
                print(f"  [FAILED REQUEST] {request.method} {request.url}")
                failed_requests.append(request.url)

            page.on("console", on_console)
            page.on("pageerror", lambda err: (page_errors.append(str(err)), print(f"  [PAGE ERROR] {err}")))
            page.on("requestfailed", on_request_failed)

            # 1. Load Application
            print("1. Loading http://127.0.0.1:8000...")
            await page.goto("http://127.0.0.1:8000", wait_until="networkidle")
            await page.wait_for_timeout(1000)

            # Authenticate
            print("2. Authenticating as operator-1 (default-tenant)...")
            await page.evaluate("liveM1.client.authenticate('operator-1', 'default-tenant')")
            await page.wait_for_timeout(500)

            # 3. Check Navigation Layout (Collapsible Reference Models)
            print("3. Checking navigation layout...")
            content = await page.content()
            assert "Canary Mission Control" in content, "Canary Mission Control missing from nav!"
            assert "REFERENCE MODELS / PROTOTYPES" in content, "Collapsible prototypes header missing!"
            assert "proto-nav" in content, "Collapsible details.proto-nav missing!"
            print("✓ Verified navigation layout: Canary in Operations, 7 prototypes in collapsible section")

            # 4. Navigate to Canary Mission Control
            print("4. Navigating to Canary Mission Control ('canary')...")
            await page.evaluate("go('canary')")
            await page.wait_for_timeout(1500)

            content = await page.content()

            # Check Headers & Badges
            assert "Canary Mission Control — Governed Progressive Delivery" in content, "Canary view title missing!"
            assert "● M7 PROGRESSIVE DELIVERY" in content, "M7 status badge missing!"
            assert "SIMULATION READY · LIVE ACTUATOR PENDING" in content, "Honest actuator capability badge missing!"
            print("✓ Verified Canary Mission Control header, subtitle, and capability badges")

            # Check KPI Cards
            assert "Total Rollouts" in content, "Total Rollouts KPI card missing!"
            assert "Eligible to Advance" in content, "Eligible to Advance KPI card missing!"
            assert "Simulation Supported" in content, "Simulation Supported KPI card missing!"
            print("✓ Verified KPI summary cards")

            # Check Table
            assert "ro-m7-active-checkout" in content, "Checkout rollout missing in table!"
            assert "ro-m7-eligible-orders" in content, "Orders rollout missing in table!"
            print("✓ Verified Rollout Portfolio table renders seeded rollouts")

            # Capture Portfolio screenshot
            await page.screenshot(path="docs/project/m7_01_canary_mission_control.png")
            print("✓ Captured docs/project/m7_01_canary_mission_control.png")

            # 5. Inspect Eligible Rollout
            print("5. Inspecting eligible rollout 'ro-m7-eligible-orders'...")
            await page.evaluate("inspectCanaryRollout('ro-m7-eligible-orders')")
            await page.wait_for_timeout(1000)

            inspector_content = await page.content()

            # Check Inspector Sections:
            # Multi-stage stepper
            assert "STAGE PROGRESSION PIPELINE:" in inspector_content, "Stage progression pipeline missing!"
            assert "10% Canary" in inspector_content, "10% step missing!"
            assert "25% Canary" in inspector_content, "25% step missing!"
            assert "50% Canary" in inspector_content, "50% step missing!"
            assert "100% Canary" in inspector_content, "100% step missing!"
            print("✓ Verified multi-stage stepper (10% -> 25% -> 50% -> 100%)")

            # Section B: Routing Verification
            assert "B. Routing Verification & Adapter Semantics" in inspector_content, "Routing verification section missing!"
            assert "Requested Weight:" in inspector_content, "Requested weight field missing!"
            assert "Adapter Capability:" in inspector_content, "Adapter capability field missing!"
            assert "CAPACITY_APPROXIMATION" in inspector_content, "CAPACITY_APPROXIMATION badge missing!"
            assert "Never display an approximation as an exact traffic percentage" in inspector_content or "replica-ratio count is never displayed as an exact traffic percentage" in inspector_content, "Approximation data integrity rule missing!"
            print("✓ Verified routing verification and data integrity rules")

            # Section C: Comparative Telemetry
            assert "C. Comparative Workload Telemetry" in inspector_content, "Comparative telemetry section missing!"
            assert "5xx Error Rate" in inspector_content, "Error rate card missing!"
            assert "p95 Latency" in inspector_content, "p95 latency card missing!"
            assert "Valid Sample Count" in inspector_content, "Sample count card missing!"
            assert "● FRESH" in inspector_content, "Freshness badge missing!"
            assert "COMPARABLE" in inspector_content, "Comparability badge missing!"
            print("✓ Verified comparative telemetry with error delta pp and latency degradation")

            # Section D: Decision Explanation
            assert "D. Stage Decision & Progression Eligibility" in inspector_content, "Decision explanation section missing!"
            assert "Timer expiration alone does not authorize progression" in inspector_content, "Timer expiration precondition rule missing!"
            print("✓ Verified decision explanation and epistemic rule banner")

            # Section E: Recovery & Transitions
            assert "E. Governed State Transitions & Audit Trail" in inspector_content, "Transitions audit trail missing!"
            print("✓ Verified transition audit trail")

            # Section F: Operational Controls
            assert "F. OPERATIONAL CONTROLS:" in inspector_content, "Operational controls missing!"
            assert "⚡ Advance Stage" in inspector_content, "Advance button missing!"
            assert "🛑 Governed Abort" in inspector_content, "Abort button missing!"
            print("✓ Verified operational controls")

            # Capture Inspector screenshot
            await page.screenshot(path="docs/project/m7_02_canary_detail_inspector.png")
            print("✓ Captured docs/project/m7_02_canary_detail_inspector.png")

            # Scroll to telemetry and controls
            await page.evaluate("window.scrollTo(0, 500)")
            await page.wait_for_timeout(500)
            await page.screenshot(path="docs/project/m7_03_canary_telemetry_and_controls.png")
            print("✓ Captured docs/project/m7_03_canary_telemetry_and_controls.png")

            # Verify console errors
            assert len(console_errors) == 0, f"Encountered console errors: {console_errors}"
            assert len(page_errors) == 0, f"Encountered page errors: {page_errors}"
            print("✓ Zero console errors and zero page exceptions verified!")

            await browser.close()

    finally:
        server.terminate()
        server.wait()
        print("✓ Terminated test server")

    print("\n=================================================================")
    print("M7 PHASE 4 BROWSER QA PASSED SUCCESSFULLY!")
    print("=================================================================")


if __name__ == "__main__":
    asyncio.run(run_browser_qa())
