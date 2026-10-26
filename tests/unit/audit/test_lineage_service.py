"""
Unit test suite for M9 Phase 4 Slice A: AuditLineageService and Cryptographic Integrity.
"""

from datetime import datetime, timezone, timedelta
import pytest
from sqlalchemy import select, text

from jarvis.audit.lineage import (
    AuditLineageExportPackage,
    AuditLineageGraph,
    AuditLineageIntegrity,
    AuditLineageService,
    AuditLineageStep,
    EvidenceAvailability,
    ExportManifest,
    LineageExportPayload,
    LineageLifecycleStage,
    LineageNotFoundError,
    LineageRetrievalStatus,
    canonical_json_bytes,
    compute_step_hash,
    verify_export_package,
    verify_lineage_integrity,
)
from jarvis.audit.signing import (
    DEFAULT_PUBLIC_KEY_ID,
    DEFAULT_SIGNATURE_ALGORITHM,
    AuditSigningError,
    AuditSigningKeyConfigurationError,
    ExportVerificationStatus,
    compute_signing_input,
    load_signing_key_from_env,
    validate_public_key_id,
)
from cryptography.hazmat.primitives.asymmetric import ed25519, rsa
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
)
from jarvis.db.models import (
    ApprovalModel,
    CanaryRolloutModel,
    CanaryStageEvaluationModel,
    CanaryStateTransitionModel,
    IdempotencyRecordModel,
    PostChangeVerificationModel,
    PreChangeAssessmentModel,
    TaskModel,
    TaskStateTransitionModel,
)
from jarvis.db.session import SessionLocal
from jarvis.domain.canary import (
    MultiClusterCanaryAggregate,
    MultiClusterCanaryPlan,
    MultiClusterProgressionStrategy,
    MultiClusterRolloutState,
    ClusterCanaryStatus,
    RolloutState,
    RolloutStage,
)


@pytest.fixture(autouse=True)
def clean_db():
    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE "
                "task_state_transitions, "
                "tasks, "
                "approvals, "
                "idempotency_records, "
                "pre_change_assessments, "
                "post_change_verifications, "
                "canary_stage_evaluations, "
                "canary_state_transitions, "
                "canary_rollouts "
                "CASCADE;"
            )
        )
        session.commit()
    yield
    with SessionLocal() as session:
        session.execute(
            text(
                "TRUNCATE TABLE "
                "task_state_transitions, "
                "tasks, "
                "approvals, "
                "idempotency_records, "
                "pre_change_assessments, "
                "post_change_verifications, "
                "canary_stage_evaluations, "
                "canary_state_transitions, "
                "canary_rollouts "
                "CASCADE;"
            )
        )
        session.commit()


# ===========================================================================
# 1. CRYPTOGRAPHIC INTEGRITY TESTS
# ===========================================================================


class TestLineageCryptographicIntegrity:
    def test_compute_step_hash_deterministic(self):
        step_data = {
            "step_id": "step-0",
            "stage": "intent",
            "event_type": "task.intent_submitted",
            "source_repository": "tasks",
            "original_event_id": "task-001",
            "timestamp": "2026-10-16T12:00:00+00:00",
            "status": "recorded",
            "actor": "operator-1",
            "evidence_availability": "recorded",
            "details": {"service": "checkout", "action": "deploy"},
        }
        h1 = compute_step_hash(step_data, None)
        h2 = compute_step_hash(step_data, None)
        assert h1 == h2
        assert len(h1) == 64

    def test_verify_chain_success_on_valid_sequence(self):
        service = AuditLineageService()
        raw_items = [
            {
                "stage": LineageLifecycleStage.INTENT,
                "event_type": "task.intent_submitted",
                "source_repository": "tasks",
                "timestamp": "2026-10-16T12:00:00+00:00",
                "status": "recorded",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {"action": "scale"},
            },
            {
                "stage": LineageLifecycleStage.PLAN,
                "event_type": "task.plan_generated",
                "source_repository": "tasks",
                "timestamp": "2026-10-16T12:00:01+00:00",
                "status": "planned",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {"replicas": 3},
            },
        ]
        steps, integrity = service._assemble_steps(raw_items)
        assert integrity.is_valid is True
        assert integrity.chain_length == 2
        assert integrity.tamper_detected is False
        assert steps[0].previous_step_hash is None
        assert steps[1].previous_step_hash == steps[0].step_hash

    def test_verify_fails_on_tampered_status(self):
        service = AuditLineageService()
        raw_items = [
            {
                "stage": LineageLifecycleStage.ACTUATION,
                "event_type": "actuation.executed",
                "source_repository": "idempotency_records",
                "timestamp": "2026-10-16T12:00:00+00:00",
                "status": "FAILED",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {"error": "crash"},
            }
        ]
        steps, integrity = service._assemble_steps(raw_items)
        assert integrity.is_valid is True

        # Tamper status field
        tampered_step = steps[0].model_copy(update={"status": "SUCCESS"})
        is_valid, msg, _ = verify_lineage_integrity([tampered_step])
        assert is_valid is False
        assert "Tampered or corrupted step at index 0" in msg

    def test_verify_fails_on_tampered_details(self):
        service = AuditLineageService()
        raw_items = [
            {
                "stage": LineageLifecycleStage.RISK_ASSESSMENT,
                "event_type": "risk.assessed",
                "source_repository": "pre_change_assessments",
                "timestamp": "2026-10-16T12:00:00+00:00",
                "status": "evaluated",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {"risk_level": "CRITICAL"},
            }
        ]
        steps, _ = service._assemble_steps(raw_items)
        tampered_step = steps[0].model_copy(update={"details": {"risk_level": "LOW"}})
        is_valid, msg, _ = verify_lineage_integrity([tampered_step])
        assert is_valid is False
        assert "Tampered or corrupted step at index 0" in msg

    def test_verify_fails_on_broken_chain_link(self):
        service = AuditLineageService()
        raw_items = [
            {
                "stage": LineageLifecycleStage.INTENT,
                "event_type": "step-a",
                "source_repository": "tasks",
                "timestamp": "2026-10-16T12:00:00+00:00",
                "status": "ok",
                "evidence_availability": EvidenceAvailability.RECORDED,
            },
            {
                "stage": LineageLifecycleStage.PLAN,
                "event_type": "step-b",
                "source_repository": "tasks",
                "timestamp": "2026-10-16T12:00:01+00:00",
                "status": "ok",
                "evidence_availability": EvidenceAvailability.RECORDED,
            },
        ]
        steps, _ = service._assemble_steps(raw_items)
        # Break previous_step_hash link
        broken_step = steps[1].model_copy(update={"previous_step_hash": "deadbeef" * 8})
        is_valid, msg, _ = verify_lineage_integrity([steps[0], broken_step])
        assert is_valid is False
        assert "Broken hash chain link" in msg

    def test_empty_chain_integrity(self):
        is_valid, msg, root_hash = verify_lineage_integrity([])
        assert is_valid is True
        assert root_hash is None
        assert "empty" in msg.lower()

    def test_single_step_chain_integrity(self):
        service = AuditLineageService()
        raw_items = [
            {
                "stage": LineageLifecycleStage.INTENT,
                "event_type": "task.intent_submitted",
                "source_repository": "tasks",
                "timestamp": "2026-10-16T12:00:00+00:00",
                "status": "recorded",
                "evidence_availability": EvidenceAvailability.RECORDED,
                "details": {"action": "scale"},
            }
        ]
        steps, integrity = service._assemble_steps(raw_items)
        assert integrity.is_valid is True
        assert integrity.chain_length == 1
        assert steps[0].previous_step_hash is None
        assert integrity.root_hash == steps[0].step_hash
        assert integrity.tamper_detected is False

    def test_reordered_steps_detected_as_tampered(self):
        service = AuditLineageService()
        raw_items = [
            {
                "stage": LineageLifecycleStage.INTENT,
                "event_type": "step-a",
                "source_repository": "tasks",
                "timestamp": "2026-10-16T12:00:00+00:00",
                "status": "ok",
                "evidence_availability": EvidenceAvailability.RECORDED,
            },
            {
                "stage": LineageLifecycleStage.PLAN,
                "event_type": "step-b",
                "source_repository": "tasks",
                "timestamp": "2026-10-16T12:00:01+00:00",
                "status": "ok",
                "evidence_availability": EvidenceAvailability.RECORDED,
            },
        ]
        steps, _ = service._assemble_steps(raw_items)
        # Reorder steps (swap step 0 and step 1)
        reordered = [steps[1], steps[0]]
        is_valid, msg, _ = verify_lineage_integrity(reordered)
        assert is_valid is False
        assert "genesis step" in msg.lower() or "broken hash chain link" in msg.lower() or "tampered" in msg.lower()

    def test_timezone_normalized_chronological_ordering(self):
        """Step with +04:00 offset (12:00 UTC) must sort before step at 13:00 UTC even if input reversed."""
        service = AuditLineageService()
        step_early = {
            "stage": LineageLifecycleStage.PLAN,
            "event_type": "step.early",
            "source_repository": "tasks",
            "timestamp": "2026-10-16T16:00:00+04:00",  # 12:00:00 UTC
            "status": "ok",
            "evidence_availability": EvidenceAvailability.RECORDED,
        }
        step_late = {
            "stage": LineageLifecycleStage.PLAN,
            "event_type": "step.late",
            "source_repository": "tasks",
            "timestamp": "2026-10-16T13:00:00+00:00",  # 13:00:00 UTC
            "status": "ok",
            "evidence_availability": EvidenceAvailability.RECORDED,
        }
        # Provide late step first in input
        steps, integrity = service._assemble_steps([step_late, step_early])
        assert integrity.is_valid is True
        assert steps[0].event_type == "step.early"
        assert steps[0].timestamp == "2026-10-16T12:00:00+00:00"
        assert steps[1].event_type == "step.late"
        assert steps[1].timestamp == "2026-10-16T13:00:00+00:00"

    def test_deterministic_tie_breaking_on_identical_timestamps(self):
        """Permuting input order with identical timestamps must yield identical output order."""
        service = AuditLineageService()
        item_a = {
            "stage": LineageLifecycleStage.ACTUATION,
            "event_type": "actuation.step",
            "source_repository": "idempotency_records",
            "original_event_id": "event-alpha",
            "timestamp": "2026-10-16T12:00:00+00:00",
            "status": "completed",
            "evidence_availability": EvidenceAvailability.RECORDED,
        }
        item_b = {
            "stage": LineageLifecycleStage.ACTUATION,
            "event_type": "actuation.step",
            "source_repository": "idempotency_records",
            "original_event_id": "event-beta",
            "timestamp": "2026-10-16T12:00:00+00:00",
            "status": "completed",
            "evidence_availability": EvidenceAvailability.RECORDED,
        }

        steps_order1, int1 = service._assemble_steps([item_a, item_b])
        steps_order2, int2 = service._assemble_steps([item_b, item_a])

        assert int1.is_valid is True
        assert int2.is_valid is True
        assert [s.original_event_id for s in steps_order1] == ["event-alpha", "event-beta"]
        assert [s.original_event_id for s in steps_order2] == ["event-alpha", "event-beta"]
        assert steps_order1[0].step_hash == steps_order2[0].step_hash
        assert steps_order1[1].step_hash == steps_order2[1].step_hash


# ===========================================================================
# 2. TASK LINEAGE TESTS
# ===========================================================================


class TestTaskLineageReconstruction:
    def test_full_lifecycle_task(self):
        now = datetime.now(timezone.utc)
        task_id = "task-full-101"
        tenant_id = "tenant-prod"

        with SessionLocal() as session:
            # 1. Task record
            task = TaskModel(
                task_id=task_id,
                tenant_id=tenant_id,
                user_id="alice",
                state="success",
                current_step="verifying",
                attempt=1,
                error=None,
                execution_context={
                    "intent": {"service": "payments", "action": "deploy", "environment": "production"},
                    "actions": [{"action_id": "act-1", "action_type": "DeploymentAction"}],
                    "policy_decision": {"status": "passed", "rule_violations": [], "requires_approval": True},
                    "risk_assessment": {"overall_risk": "MEDIUM"},
                },
                created_at=now,
                updated_at=now + timedelta(seconds=120),
            )
            session.add(task)

            # 2. State transitions
            tr1 = TaskStateTransitionModel(
                transition_id="tr-1",
                task_id=task_id,
                tenant_id=tenant_id,
                from_state="received",
                to_state="simulating",
                reason="running dry run",
                created_at=now + timedelta(seconds=5),
            )
            tr2 = TaskStateTransitionModel(
                transition_id="tr-2",
                task_id=task_id,
                tenant_id=tenant_id,
                from_state="simulating",
                to_state="executing",
                reason="actuating change",
                created_at=now + timedelta(seconds=30),
            )
            tr3 = TaskStateTransitionModel(
                transition_id="tr-3",
                task_id=task_id,
                tenant_id=tenant_id,
                from_state="executing",
                to_state="success",
                reason="completed",
                created_at=now + timedelta(seconds=60),
            )
            session.add_all([tr1, tr2, tr3])

            # 3. Approval
            approval = ApprovalModel(
                approval_id="appr-1",
                task_id=task_id,
                action_id="act-1",
                tenant_id=tenant_id,
                requester_id="alice",
                reason="production rollout",
                status="APPROVED",
                approver_id="bob-sec",
                decision_comment="LGTM verified canary config",
                expires_at=now + timedelta(hours=1),
                created_at=now + timedelta(seconds=10),
                decided_at=now + timedelta(seconds=20),
            )
            session.add(approval)

            # 4. Lease & Actuation
            idemp = IdempotencyRecordModel(
                tenant_id=tenant_id,
                idempotency_key="idemp-key-1",
                task_id=task_id,
                action_id="act-1",
                action_type="DeploymentAction",
                status="COMPLETED",
                owner_id="worker-pod-1",
                fencing_token=42,
                lease_expires_at=now + timedelta(minutes=5),
                payload_hash="abc123hash",
                result={"status": "applied", "replicas": 3},
                created_at=now + timedelta(seconds=31),
                updated_at=now + timedelta(seconds=45),
            )
            session.add(idemp)

            # 5. Pre-change assessment
            pca = PreChangeAssessmentModel(
                assessment_id="pca-1",
                tenant_id=tenant_id,
                task_id=task_id,
                action_id="act-1",
                workload_name="payments",
                target_environment="production",
                status="COMPLETED",
                overall_concern="LOW",
                blast_radius="TIER_1",
                confidence=0.95,
                payload={},
                created_at=now + timedelta(seconds=2),
            )
            session.add(pca)
            session.flush()

            # 6. Post-change verification
            pcv = PostChangeVerificationModel(
                verification_id="pcv-1",
                tenant_id=tenant_id,
                task_id=task_id,
                action_id="act-1",
                assessment_id="pca-1",
                workload_name="payments",
                target_environment="production",
                horizon="5m",
                deployment_succeeded=True,
                rollback_occurred=False,
                observed_blast_radius="TIER_1",
                is_telemetry_complete=True,
                verification_json={"status": "healthy"},
                evaluated_at=now + timedelta(seconds=90),
            )
            session.add(pcv)
            session.commit()

        service = AuditLineageService()
        lineage = service.get_task_lineage(task_id, tenant_id)

        assert lineage.root_entity_type == "task"
        assert lineage.root_entity_id == task_id
        assert lineage.tenant_id == tenant_id
        assert lineage.integrity.is_valid is True
        assert lineage.integrity.tamper_detected is False
        assert len(lineage.steps) >= 8

        stages = [s.stage for s in lineage.steps]
        assert LineageLifecycleStage.INTENT in stages
        assert LineageLifecycleStage.PLAN in stages
        assert LineageLifecycleStage.RISK_ASSESSMENT in stages
        assert LineageLifecycleStage.POLICY_DECISION in stages
        assert LineageLifecycleStage.SIMULATION in stages
        assert LineageLifecycleStage.APPROVAL in stages
        assert LineageLifecycleStage.LEASE in stages
        assert LineageLifecycleStage.ACTUATION in stages
        assert LineageLifecycleStage.VERIFICATION in stages

    def test_failed_and_rolled_back_task(self):
        now = datetime.now(timezone.utc)
        task_id = "task-fail-202"
        tenant_id = "tenant-prod"

        with SessionLocal() as session:
            task = TaskModel(
                task_id=task_id,
                tenant_id=tenant_id,
                user_id="charlie",
                state="rolled_back",
                current_step="rollback_completed",
                attempt=2,
                error="Deployment pod crashlooping",
                execution_context={
                    "intent": {"service": "cart", "action": "update_image"},
                },
                created_at=now,
                updated_at=now + timedelta(seconds=60),
            )
            tr = TaskStateTransitionModel(
                transition_id="tr-rb-1",
                task_id=task_id,
                tenant_id=tenant_id,
                from_state="rolling_back",
                to_state="rolled_back",
                reason="Crash detected; deterministic rollback executed.",
                created_at=now + timedelta(seconds=55),
            )
            session.add_all([task, tr])
            session.commit()

        service = AuditLineageService()
        lineage = service.get_task_lineage(task_id, tenant_id)

        assert lineage.integrity.is_valid is True
        stages = [s.stage for s in lineage.steps]
        assert LineageLifecycleStage.RECOVERY_ROLLBACK in stages
        rb_step = next(s for s in lineage.steps if s.stage == LineageLifecycleStage.RECOVERY_ROLLBACK)
        assert rb_step.status == "rolled_back"
        assert rb_step.evidence_availability == EvidenceAvailability.RECORDED

    def test_partial_task_with_honest_missing_evidence(self):
        now = datetime.now(timezone.utc)
        task_id = "task-bare-303"
        tenant_id = "tenant-prod"

        with SessionLocal() as session:
            # Minimal received task with no execution context
            task = TaskModel(
                task_id=task_id,
                tenant_id=tenant_id,
                user_id="david",
                state="received",
                current_step="parsing_intent",
                attempt=0,
                error=None,
                execution_context=None,
                created_at=now,
                updated_at=now,
            )
            session.add(task)
            session.commit()

        service = AuditLineageService()
        lineage = service.get_task_lineage(task_id, tenant_id)

        assert lineage.integrity.is_valid is True
        assert LineageLifecycleStage.PLAN in lineage.missing_stages
        assert lineage.retrieval_status == LineageRetrievalStatus.PARTIAL

        # Assert missing steps are explicitly tagged
        missing_steps = [s for s in lineage.steps if s.evidence_availability == EvidenceAvailability.MISSING]
        assert len(missing_steps) > 0


# ===========================================================================
# 3. CANARY ROLLOUT LINEAGE TESTS
# ===========================================================================


class TestCanaryLineageReconstruction:
    def test_canary_rollout_with_evaluations_and_transitions(self):
        now = datetime.now(timezone.utc)
        rollout_id = "canary-rollout-404"
        tenant_id = "tenant-canary"

        with SessionLocal() as session:
            rollout = CanaryRolloutModel(
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                workload_name="order-service",
                namespace="production",
                cluster="minikube",
                environment="production",
                current_stage="stage_2_canary_25",
                current_state="PROGRESSING",
                target_image="orders:v2.0.0",
                stable_image="orders:v1.0.0",
                canary_workload_name="order-service-canary",
                routing_capability="NGINX_WEIGHTED_INGRESS",
                requested_weight=25.0,
                verified_weight=25.0,
                routing_status="verified",
                routing_provider="nginx",
                task_id="task-parent-canary",
                dwell_seconds=180,
                rollout_json={"observation_config": {"dwell_seconds": 180}},
                created_at=now,
                updated_at=now + timedelta(seconds=200),
            )
            session.add(rollout)

            ev1 = CanaryStageEvaluationModel(
                evaluation_id="eval-1",
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                stage="stage_1_canary_10",
                stage_number=1,
                decision="PROMOTE",
                error_rate_delta_pp=0.01,
                latency_p95_relative_increase=0.03,
                baseline_error_rate=0.002,
                canary_error_rate=0.003,
                baseline_p95_latency=0.045,
                canary_p95_latency=0.047,
                sample_count=20,
                min_samples_required=10,
                evaluation_json={"stage": "stage_1_canary_10", "decision": "PROMOTE"},
            )
            session.add(ev1)

            tr1 = CanaryStateTransitionModel(
                transition_id="trans-canary-1",
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                from_state="CREATED",
                to_state="STAGE_OBSERVING",
                reason="Preflight passed; advanced to 10%",
                transitioned_at=now + timedelta(seconds=10),
            )
            session.add(tr1)
            session.commit()

        service = AuditLineageService()
        lineage = service.get_canary_lineage(rollout_id, tenant_id)

        assert lineage.root_entity_type == "canary_rollout"
        assert lineage.root_entity_id == rollout_id
        assert lineage.integrity.is_valid is True

        stages = [s.stage for s in lineage.steps]
        assert LineageLifecycleStage.PLAN in stages
        assert LineageLifecycleStage.CANARY_EVALUATION in stages
        assert LineageLifecycleStage.STAGE_TRANSITION in stages

        eval_step = next(s for s in lineage.steps if s.stage == LineageLifecycleStage.CANARY_EVALUATION)
        assert eval_step.status == "PROMOTE"
        assert eval_step.details["stage_number"] == 1

    def test_aborted_canary_rollout(self):
        now = datetime.now(timezone.utc)
        rollout_id = "canary-abort-505"
        tenant_id = "tenant-canary"

        with SessionLocal() as session:
            rollout = CanaryRolloutModel(
                rollout_id=rollout_id,
                tenant_id=tenant_id,
                workload_name="payment-gateway",
                namespace="production",
                cluster="minikube",
                environment="production",
                current_stage="stage_1_canary_10",
                current_state="ABORTED",
                target_image="pay:v2.1",
                canary_workload_name="pay-canary",
                routing_capability="NGINX_WEIGHTED_INGRESS",
                task_id="task-abort-canary",
                recovery_status="AUTOMATIC_ROLLBACK_SUCCEEDED",
                intervention_required=False,
                intervention_reason="SLI Breach: Error rate exceeded threshold by 2.4%",
                rollout_json={},
                created_at=now,
                updated_at=now + timedelta(seconds=45),
            )
            session.add(rollout)
            session.commit()

        service = AuditLineageService()
        lineage = service.get_canary_lineage(rollout_id, tenant_id)

        assert lineage.integrity.is_valid is True
        stages = [s.stage for s in lineage.steps]
        assert LineageLifecycleStage.RECOVERY_ROLLBACK in stages

        rb_step = next(s for s in lineage.steps if s.stage == LineageLifecycleStage.RECOVERY_ROLLBACK)
        assert rb_step.status == "ABORTED"
        assert "Error rate exceeded threshold" in rb_step.details["intervention_reason"]


# ===========================================================================
# 4. MULTI-CLUSTER LINEAGE TESTS
# ===========================================================================


class MockMultiClusterCoordinator:
    def __init__(self, aggregates=None):
        self._aggregates = aggregates or {}

    def get_multi_cluster_rollout(self, plan_id: str, tenant_id: str):
        agg = self._aggregates.get(plan_id)
        if agg and agg.tenant_id == tenant_id:
            return agg
        return None


class TestMultiClusterLineageReconstruction:
    def test_aggregate_plan_with_per_cluster_differences(self):
        plan_id = "mcplan-test-606"
        tenant_id = "tenant-mc"
        now = datetime.now(timezone.utc)

        statuses = {
            "us-east": ClusterCanaryStatus(
                cluster="us-east",
                rollout_id="rollout-east-1",
                state=RolloutState.COMPLETED,
                current_stage=RolloutStage.STAGE_4_FULL_PROMOTION,
                verified_weight=100.0,
                updated_at=now + timedelta(seconds=120),
            ),
            "eu-west": ClusterCanaryStatus(
                cluster="eu-west",
                rollout_id="rollout-west-1",
                state=RolloutState.ABORTED,
                current_stage=RolloutStage.STAGE_1_CANARY_10,
                verified_weight=0.0,
                updated_at=now + timedelta(seconds=130),
            ),
        }

        agg = MultiClusterCanaryAggregate(
            plan_id=plan_id,
            tenant_id=tenant_id,
            workload_name="auth-service",
            strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
            state=MultiClusterRolloutState.PARTIAL_FAILURE_ABORTED,
            target_clusters=["us-east", "eu-west"],
            active_cluster_index=1,
            cluster_statuses=statuses,
            plan_fingerprint="fp-sha256-mock",
            requires_approval=True,
            risk_level="HIGH",
            governance_reasons=["High blast radius across multi-region deployment"],
            simulation_passed=True,
            failure_reason="Cluster eu-west SLI breach triggered sequential halt",
            created_at=now,
            updated_at=now + timedelta(seconds=140),
        )

        with SessionLocal() as session:
            # Child rollout for us-east in db
            r_east = CanaryRolloutModel(
                rollout_id="rollout-east-1",
                tenant_id=tenant_id,
                workload_name="auth-service",
                namespace="default",
                cluster="us-east",
                environment="production",
                current_stage="stage_5_full_100",
                current_state="COMPLETED",
                target_image="auth:v3",
                canary_workload_name="auth-canary",
                routing_capability="NGINX_WEIGHTED_INGRESS",
                verified_weight=100.0,
                task_id=plan_id,
                rollout_json={},
                created_at=now,
                updated_at=now + timedelta(seconds=120),
            )
            # Child rollout for eu-west in db
            r_west = CanaryRolloutModel(
                rollout_id="rollout-west-1",
                tenant_id=tenant_id,
                workload_name="auth-service",
                namespace="default",
                cluster="eu-west",
                environment="production",
                current_stage="stage_1_canary_10",
                current_state="ABORTED",
                target_image="auth:v3",
                canary_workload_name="auth-canary",
                routing_capability="NGINX_WEIGHTED_INGRESS",
                verified_weight=0.0,
                task_id=plan_id,
                rollout_json={},
                created_at=now,
                updated_at=now + timedelta(seconds=130),
            )
            session.add_all([r_east, r_west])
            session.commit()

        coordinator = MockMultiClusterCoordinator({plan_id: agg})
        service = AuditLineageService(multi_cluster_coordinator=coordinator)
        lineage = service.get_multi_cluster_lineage(plan_id, tenant_id)

        assert lineage.root_entity_type == "multi_cluster_plan"
        assert lineage.integrity.is_valid is True

        stages = [s.stage for s in lineage.steps]
        assert LineageLifecycleStage.PLAN in stages
        assert LineageLifecycleStage.RISK_ASSESSMENT in stages
        assert LineageLifecycleStage.POLICY_DECISION in stages
        assert LineageLifecycleStage.SIMULATION in stages
        assert LineageLifecycleStage.RECOVERY_ROLLBACK in stages

        # Check that individual cluster success does NOT infer aggregate success
        outcome_step = next(s for s in lineage.steps if s.stage == LineageLifecycleStage.RECOVERY_ROLLBACK)
        assert outcome_step.status == "PARTIAL_FAILURE_ABORTED"

        # Check related entities links
        related = [r["entity_id"] for r in lineage.related_entities]
        assert "rollout-east-1" in related
        assert "rollout-west-1" in related

    def test_missing_child_rollout_honestly_represented(self):
        plan_id = "mcplan-unlinked-707"
        tenant_id = "tenant-mc"
        now = datetime.now(timezone.utc)

        statuses = {
            "unlinked-cluster": ClusterCanaryStatus(
                cluster="unlinked-cluster",
                rollout_id="rollout-ghost-999",
                state=RolloutState.STAGE_OBSERVING,
                current_stage=RolloutStage.STAGE_1_CANARY_10,
                updated_at=now,
            ),
        }

        agg = MultiClusterCanaryAggregate(
            plan_id=plan_id,
            tenant_id=tenant_id,
            workload_name="order-service",
            strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
            state=MultiClusterRolloutState.PROGRESSING,
            target_clusters=["unlinked-cluster"],
            cluster_statuses=statuses,
            created_at=now,
            updated_at=now,
        )

        coordinator = MockMultiClusterCoordinator({plan_id: agg})
        service = AuditLineageService(multi_cluster_coordinator=coordinator)
        lineage = service.get_multi_cluster_lineage(plan_id, tenant_id)

        assert lineage.integrity.is_valid is True
        # Child step should be marked as MISSING because child rollout record wasn't found in DB
        unlinked_step = next(s for s in lineage.steps if s.event_type == "multi_cluster.child_rollout_unlinked")
        assert unlinked_step.evidence_availability == EvidenceAvailability.MISSING
        assert unlinked_step.status == "unlinked_child_record"

    def test_multi_cluster_restart_reconstruction_without_in_memory_coordinator(self):
        """When coordinator restarts with empty memory, lineage must reconstruct from persisted child rollouts and approvals."""
        plan_id = "mcplan-restart-777"
        tenant_id = "tenant-durable"
        now = datetime.now(timezone.utc)

        with SessionLocal() as session:
            # 1. Persist child rollouts tagged with multi_cluster_plan_id in metadata
            child_1 = CanaryRolloutModel(
                rollout_id="child-rollout-east",
                tenant_id=tenant_id,
                task_id="task-child-east",
                workload_name="catalog",
                namespace="prod",
                cluster="cluster-east",
                environment="production",
                current_stage="stage_4_full_promotion",
                current_state="COMPLETED",
                target_image="catalog:v2",
                canary_workload_name="catalog-canary",
                routing_capability="NGINX_WEIGHTED_INGRESS",
                verified_weight=100.0,
                rollout_json={"metadata": {"multi_cluster_plan_id": plan_id}},
                created_at=now,
                updated_at=now + timedelta(seconds=60),
            )
            child_2 = CanaryRolloutModel(
                rollout_id="child-rollout-west",
                tenant_id=tenant_id,
                task_id="task-child-west",
                workload_name="catalog",
                namespace="prod",
                cluster="cluster-west",
                environment="production",
                current_stage="stage_2_canary_25",
                current_state="ABORTED",
                target_image="catalog:v2",
                canary_workload_name="catalog-canary",
                routing_capability="NGINX_WEIGHTED_INGRESS",
                verified_weight=0.0,
                rollout_json={"metadata": {"multi_cluster_plan_id": plan_id}},
                created_at=now + timedelta(seconds=70),
                updated_at=now + timedelta(seconds=120),
            )
            # 2. Persist approval for the plan
            appr = ApprovalModel(
                approval_id="appr-mcplan-777",
                task_id=plan_id,
                action_id="act-mcplan",
                tenant_id=tenant_id,
                requester_id="operator-dan",
                reason="Multi-cluster rollout approved for production waves",
                status="APPROVED",
                approver_id="security-lead",
                decision_comment="Approved with monitoring barriers",
                expires_at=now + timedelta(days=1),
                created_at=now - timedelta(minutes=5),
                decided_at=now - timedelta(minutes=4),
            )
            session.add_all([child_1, child_2, appr])
            session.commit()

        # Service initialized with coordinator=None (post-restart state)
        service = AuditLineageService(multi_cluster_coordinator=None)
        lineage = service.get_multi_cluster_lineage(plan_id, tenant_id)

        assert lineage.root_entity_id == plan_id
        assert lineage.root_entity_type == "multi_cluster_plan"
        assert lineage.tenant_id == tenant_id
        assert lineage.retrieval_status == LineageRetrievalStatus.COMPLETE
        assert lineage.integrity.is_valid is True
        assert lineage.integrity.tamper_detected is False

        # Verify steps contain reconstructed plan, historical children, and approval
        event_types = [s.event_type for s in lineage.steps]
        assert "multi_cluster.plan_reconstructed" in event_types
        assert "multi_cluster.child_rollout_historical" in event_types
        assert "approval.historical_approved" in event_types

        # Verify honest limitations documented
        assert any("Multi-cluster aggregate is no longer active in memory" in lim for lim in lineage.limitations)

        # Verify related entities
        related_ids = [r["entity_id"] for r in lineage.related_entities]
        assert "child-rollout-east" in related_ids
        assert "child-rollout-west" in related_ids
        assert "appr-mcplan-777" in related_ids


# ===========================================================================
# 5. TENANT ISOLATION TESTS
# ===========================================================================


class TestTenantIsolationEnforcement:
    def test_cross_tenant_task_access_denied(self):
        task_id = "task-tenant-a-1"
        with SessionLocal() as session:
            task = TaskModel(
                task_id=task_id,
                tenant_id="tenant-A",
                user_id="user-a",
                state="success",
                current_step="done",
                created_at=datetime.now(timezone.utc),
                updated_at=datetime.now(timezone.utc),
            )
            session.add(task)
            session.commit()

        service = AuditLineageService()

        # Tenant A succeeds
        lineage = service.get_task_lineage(task_id, "tenant-A")
        assert lineage.root_entity_id == task_id

        # Tenant B raises LineageNotFoundError (404)
        with pytest.raises(LineageNotFoundError):
            service.get_task_lineage(task_id, "tenant-B")

    def test_cross_tenant_canary_access_denied(self):
        rollout_id = "canary-tenant-a-1"
        with SessionLocal() as session:
            rollout = CanaryRolloutModel(
                rollout_id=rollout_id,
                tenant_id="tenant-A",
                workload_name="api",
                namespace="default",
                cluster="minikube",
                environment="production",
                current_stage="stage_1_canary_10",
                current_state="COMPLETED",
                target_image="api:v2",
                canary_workload_name="api-canary",
                routing_capability="NGINX_WEIGHTED_INGRESS",
                task_id="task-x",
                rollout_json={},
                created_at=datetime.now(timezone.utc),
                updated_at=datetime.now(timezone.utc),
            )
            session.add(rollout)
            session.commit()

        service = AuditLineageService()
        lineage = service.get_canary_lineage(rollout_id, "tenant-A")
        assert lineage.root_entity_id == rollout_id

        with pytest.raises(LineageNotFoundError):
            service.get_canary_lineage(rollout_id, "tenant-B")

    def test_cross_tenant_multi_cluster_access_denied(self):
        plan_id = "mcplan-isolated-1"
        agg = MultiClusterCanaryAggregate(
            plan_id=plan_id,
            tenant_id="tenant-A",
            workload_name="web",
            strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
            state=MultiClusterRolloutState.COMPLETED,
            target_clusters=["c1"],
            created_at=datetime.now(timezone.utc),
            updated_at=datetime.now(timezone.utc),
        )
        coordinator = MockMultiClusterCoordinator({plan_id: agg})
        service = AuditLineageService(multi_cluster_coordinator=coordinator)

        # Tenant A succeeds
        lineage = service.get_multi_cluster_lineage(plan_id, "tenant-A")
        assert lineage.root_entity_id == plan_id

        # Tenant B denied
        with pytest.raises(LineageNotFoundError):
            service.get_multi_cluster_lineage(plan_id, "tenant-B")

    def test_linked_cross_tenant_records_excluded(self):
        """If a task references an approval belonging to Tenant B, Tenant A must not see it."""
        task_id = "task-tenant-a-linked"
        now = datetime.now(timezone.utc)

        with SessionLocal() as session:
            task = TaskModel(
                task_id=task_id,
                tenant_id="tenant-A",
                user_id="user-a",
                state="success",
                created_at=now,
                updated_at=now,
            )
            # Approval with same task_id but for tenant-B
            forged_approval = ApprovalModel(
                approval_id="appr-tenant-b-leak",
                task_id=task_id,
                action_id="act-b",
                tenant_id="tenant-B",
                requester_id="user-b",
                reason="Top secret tenant B reason",
                status="APPROVED",
                expires_at=now + timedelta(days=1),
                created_at=now,
            )
            session.add_all([task, forged_approval])
            session.commit()

        service = AuditLineageService()
        lineage = service.get_task_lineage(task_id, "tenant-A")

        # Verify no approval step from tenant-B is leaked
        stages = [s.stage for s in lineage.steps]
        assert LineageLifecycleStage.APPROVAL not in stages
        related_ids = [r["entity_id"] for r in lineage.related_entities]
        assert "appr-tenant-b-leak" not in related_ids


# ===========================================================================
# 6. READ-ONLY INVARIANT TESTS
# ===========================================================================


class TestReadOnlyBehavior:
    def test_lineage_retrieval_does_not_mutate_state(self):
        task_id = "task-readonly-1"
        now = datetime.now(timezone.utc)

        with SessionLocal() as session:
            task = TaskModel(
                task_id=task_id,
                tenant_id="tenant-prod",
                user_id="user-1",
                state="executing",
                current_step="step-5",
                attempt=1,
                created_at=now,
                updated_at=now,
            )
            session.add(task)
            session.commit()

        service = AuditLineageService()
        lineage = service.get_task_lineage(task_id, "tenant-prod")
        assert lineage is not None

        # Re-query task from db and verify unmodified
        with SessionLocal() as session:
            persisted = session.scalar(select(TaskModel).where(TaskModel.task_id == task_id))
            assert persisted.state == "executing"
            assert persisted.current_step == "step-5"
            assert persisted.attempt == 1
            assert persisted.updated_at == now

    def test_canary_lineage_does_not_mutate_state(self):
        rollout_id = "canary-ro-readonly-2"
        now = datetime.now(timezone.utc)

        with SessionLocal() as session:
            rollout = CanaryRolloutModel(
                rollout_id=rollout_id,
                tenant_id="tenant-prod",
                task_id="task-readonly-canary",
                workload_name="order-api",
                namespace="prod",
                cluster="minikube",
                environment="production",
                current_stage="stage_2_canary_25",
                current_state="PROGRESSING",
                target_image="api:v3",
                canary_workload_name="api-canary",
                routing_capability="NGINX_WEIGHTED_INGRESS",
                requested_weight=25.0,
                verified_weight=25.0,
                routing_status="verified",
                rollout_json={"metadata": {"safe": True}},
                created_at=now,
                updated_at=now,
            )
            session.add(rollout)
            session.commit()

        service = AuditLineageService()
        lineage = service.get_canary_lineage(rollout_id, "tenant-prod")
        assert lineage is not None

        # Re-query rollout from db and verify unmodified
        with SessionLocal() as session:
            persisted = session.scalar(select(CanaryRolloutModel).where(CanaryRolloutModel.rollout_id == rollout_id))
            assert persisted.current_state == "PROGRESSING"
            assert persisted.current_stage == "stage_2_canary_25"
            assert persisted.verified_weight == 25.0
            assert persisted.updated_at == now

    def test_multi_cluster_lineage_does_not_mutate_coordinator_or_state(self):
        plan_id = "mcplan-ro-readonly-3"
        now = datetime.now(timezone.utc)
        agg = MultiClusterCanaryAggregate(
            plan_id=plan_id,
            tenant_id="tenant-prod",
            workload_name="order-api",
            strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
            state=MultiClusterRolloutState.PROGRESSING,
            target_clusters=["c-1", "c-2"],
            active_cluster_index=0,
            created_at=now,
            updated_at=now,
        )
        coordinator = MockMultiClusterCoordinator({plan_id: agg})
        service = AuditLineageService(multi_cluster_coordinator=coordinator)
        lineage = service.get_multi_cluster_lineage(plan_id, "tenant-prod")
        assert lineage is not None

        # Verify coordinator aggregate state is completely untouched
        assert agg.state == MultiClusterRolloutState.PROGRESSING
        assert agg.active_cluster_index == 0
        assert agg.updated_at == now


# ===========================================================================
# 6. AUDIT LINEAGE EXPORT TESTS (M9 Phase 6 Slice B)
# ===========================================================================


class TestLineageExportService:
    """Validate export packaging, canonical byte hashing, determinism, and boundaries."""

    def test_export_task_lineage_package_structure(self):
        task_id = "task-export-01"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            task = TaskModel(
                task_id=task_id,
                tenant_id="tenant-exp",
                user_id="operator-alice",
                state="COMPLETED",
                execution_context={"environment": "production", "intent": {"service": "checkout", "action": "deploy"}},
                created_at=now,
                updated_at=now + timedelta(seconds=60),
            )
            session.add(task)
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-exp")

        assert pkg.export_schema_version == "1.0.0"
        assert pkg.payload.entity_type == "task"
        assert pkg.payload.entity_id == task_id
        assert pkg.payload.tenant_id == "tenant-exp"
        assert pkg.payload.lineage_graph.root_entity_id == task_id
        assert pkg.manifest.algorithm == "SHA-256"
        assert pkg.manifest.canonicalization == "canonical_json_v1"
        assert len(pkg.manifest.payload_sha256) == 64

        # Offline verification succeeds
        status, msg = verify_export_package(pkg)
        assert status == ExportVerificationStatus.CHECKSUM_VALID
        assert "Manifest integrity verified successfully" in msg
        assert pkg.manifest.signature is None
        assert pkg.manifest.signature_algorithm is None
        assert pkg.manifest.public_key_id is None

    def test_export_canary_lineage_package_structure(self):
        rollout_id = "canary-export-02"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            ro = CanaryRolloutModel(
                rollout_id=rollout_id,
                tenant_id="tenant-exp",
                workload_name="cart-api",
                cluster="cluster-west",
                environment="production",
                namespace="default",
                task_id="task-parent-canary",
                current_state="COMPLETED",
                current_stage="stage_3_canary_50",
                target_image="cart:v2.0",
                stable_image="cart:v1.0",
                canary_workload_name="cart-canary",
                routing_capability="NGINX_WEIGHTED_INGRESS",
                requested_weight=50.0,
                verified_weight=50.0,
                routing_status="verified",
                rollout_json={"metadata": {}},
                created_at=now,
                updated_at=now + timedelta(seconds=300),
            )
            session.add(ro)
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("canary", rollout_id, "tenant-exp")

        assert pkg.payload.entity_type == "canary"
        assert pkg.payload.entity_id == rollout_id
        status, _ = verify_export_package(pkg)
        assert status == ExportVerificationStatus.CHECKSUM_VALID

    def test_export_multi_cluster_plan_package_structure(self):
        plan_id = "mcplan-export-03"
        now = datetime.now(timezone.utc)
        agg = MultiClusterCanaryAggregate(
            plan_id=plan_id,
            tenant_id="tenant-exp",
            workload_name="payment-svc",
            strategy=MultiClusterProgressionStrategy.SEQUENTIAL,
            state=MultiClusterRolloutState.COMPLETED,
            target_clusters=["c-west", "c-east"],
            cluster_statuses={
                "c-west": ClusterCanaryStatus(cluster="c-west", state=RolloutState.COMPLETED, rollout_id="ro-w"),
                "c-east": ClusterCanaryStatus(cluster="c-east", state=RolloutState.COMPLETED, rollout_id="ro-e"),
            },
            created_at=now,
            updated_at=now + timedelta(seconds=600),
        )
        coord = MockMultiClusterCoordinator({plan_id: agg})
        service = AuditLineageService(multi_cluster_coordinator=coord)

        pkg = service.export_lineage("multi-cluster", plan_id, "tenant-exp")
        assert pkg.payload.entity_type == "multi-cluster"
        assert pkg.payload.entity_id == plan_id
        status, _ = verify_export_package(pkg)
        assert status == ExportVerificationStatus.CHECKSUM_VALID

    def test_export_manifest_tamper_detection(self):
        task_id = "task-export-tamper"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-exp", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-exp")

        # Verify valid initially
        status, _ = verify_export_package(pkg)
        assert status == ExportVerificationStatus.CHECKSUM_VALID

        # Tamper with entity_id in payload
        tampered_pkg = pkg.model_dump()
        tampered_pkg["payload"]["entity_id"] = "task-tampered"
        status, msg = verify_export_package(tampered_pkg)
        assert status == ExportVerificationStatus.CHECKSUM_INVALID
        assert "Manifest integrity verification failed" in msg

        # Tamper with tenant_id in payload
        tampered_pkg2 = pkg.model_dump()
        tampered_pkg2["payload"]["tenant_id"] = "tenant-hacked"
        status2, msg2 = verify_export_package(tampered_pkg2)
        assert status2 == ExportVerificationStatus.CHECKSUM_INVALID
        assert "Manifest integrity verification failed" in msg2

    def test_export_determinism_for_unchanged_source_data(self):
        task_id = "task-export-deterministic"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-det", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg1 = service.export_lineage("task", task_id, "tenant-det")
        pkg2 = service.export_lineage("task", task_id, "tenant-det")

        # Volatile outer exported_at may differ or be equal, but canonical payload bytes and hash MUST be identical
        assert pkg1.manifest.payload_sha256 == pkg2.manifest.payload_sha256
        assert canonical_json_bytes(pkg1.payload.model_dump()) == canonical_json_bytes(pkg2.payload.model_dump())

    def test_export_unsupported_entity_type_rejected(self):
        service = AuditLineageService()
        with pytest.raises(ValueError, match="Unsupported entity type 'database'"):
            service.export_lineage("database", "db-1", "tenant-test")

        with pytest.raises(ValueError, match="Unsupported entity type 'secret'"):
            service.export_lineage("secret", "sec-1", "tenant-test")

    def test_export_malformed_identifier_rejected(self):
        service = AuditLineageService()
        with pytest.raises(ValueError, match="Malformed or unsafe entity identifier"):
            service.export_lineage("task", "../../etc/passwd", "tenant-test")

        with pytest.raises(ValueError, match="Malformed or unsafe entity identifier"):
            service.export_lineage("task", "task id with spaces", "tenant-test")

    def test_export_cross_tenant_denied_without_disclosure(self):
        task_id = "task-export-isolation"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-owner", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        with pytest.raises(LineageNotFoundError):
            service.export_lineage("task", task_id, "tenant-attacker")

    def test_export_does_not_mutate_state(self):
        task_id = "task-export-readonly"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-ro", user_id="u1", state="IN_PROGRESS", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-ro")
        assert pkg is not None

        # Confirm persisted record was not mutated
        with SessionLocal() as session:
            task = session.scalar(select(TaskModel).where(TaskModel.task_id == task_id))
            assert task.state == "IN_PROGRESS"
            assert task.updated_at == now


class TestLineageExportSigning:
    """Test suite for M9 Phase 6 Slice C: Optional Ed25519 signing and offline verification."""

    @pytest.fixture
    def ed25519_keypair(self):
        """Generate a temporary, isolated Ed25519 keypair for tests."""
        priv = ed25519.Ed25519PrivateKey.generate()
        pub = priv.public_key()
        priv_pem = priv.private_bytes(
            encoding=Encoding.PEM,
            format=PrivateFormat.PKCS8,
            encryption_algorithm=NoEncryption(),
        )
        pub_pem = pub.public_bytes(
            encoding=Encoding.PEM,
            format=PublicFormat.SubjectPublicKeyInfo,
        )
        raw_seed_hex = priv.private_bytes(
            encoding=Encoding.Raw,
            format=PrivateFormat.Raw,
            encryption_algorithm=NoEncryption(),
        ).hex()
        return priv, pub, priv_pem, pub_pem, raw_seed_hex

    def test_export_unsigned_when_no_signing_key_configured(self, monkeypatch):
        monkeypatch.delenv("JARVIS_AUDIT_SIGNING_KEY_PATH", raising=False)
        monkeypatch.delenv("JARVIS_AUDIT_SIGNING_KEY", raising=False)

        task_id = "task-sign-none"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        assert pkg.manifest.signature is None
        assert pkg.manifest.signature_algorithm is None
        assert pkg.manifest.public_key_id is None

        status, msg = verify_export_package(pkg)
        assert status == ExportVerificationStatus.CHECKSUM_VALID
        assert "unsigned package" in msg

    def test_export_signed_package_via_key_path(self, monkeypatch, tmp_path, ed25519_keypair):
        _, pub, priv_pem, pub_pem, _ = ed25519_keypair
        key_file = tmp_path / "audit_signer.pem"
        key_file.write_bytes(priv_pem)

        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))
        monkeypatch.setenv("JARVIS_AUDIT_PUBLIC_KEY_ID", "key-corp-2026")

        task_id = "task-sign-path"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        assert pkg.manifest.signature is not None
        assert len(pkg.manifest.signature) == 128
        assert pkg.manifest.signature_algorithm == "ed25519"
        assert pkg.manifest.public_key_id == "key-corp-2026"

        # Verify signature with matching PEM public key
        status, msg = verify_export_package(pkg, trusted_public_key=pub_pem)
        assert status == ExportVerificationStatus.SIGNATURE_VALID
        assert "Ed25519 signature verified successfully" in msg

        # Verify signature with public key object
        status2, _ = verify_export_package(pkg, trusted_public_key=pub)
        assert status2 == ExportVerificationStatus.SIGNATURE_VALID

    def test_export_signed_package_via_hex_seed(self, monkeypatch, ed25519_keypair):
        _, pub, _, pub_pem, raw_seed_hex = ed25519_keypair
        monkeypatch.delenv("JARVIS_AUDIT_SIGNING_KEY_PATH", raising=False)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY", raw_seed_hex)
        monkeypatch.setenv("JARVIS_AUDIT_PUBLIC_KEY_ID", "key-seed-v1")

        task_id = "task-sign-seed"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        assert pkg.manifest.signature is not None
        assert len(pkg.manifest.signature) == 128
        assert pkg.manifest.public_key_id == "key-seed-v1"

        status, msg = verify_export_package(pkg, trusted_public_key=pub_pem)
        assert status == ExportVerificationStatus.SIGNATURE_VALID

    def test_export_signed_package_via_pem_env_string(self, monkeypatch, ed25519_keypair):
        _, _, priv_pem, pub_pem, _ = ed25519_keypair
        monkeypatch.delenv("JARVIS_AUDIT_SIGNING_KEY_PATH", raising=False)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY", priv_pem.decode("utf-8"))

        task_id = "task-sign-pemstr"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        assert pkg.manifest.signature is not None
        assert pkg.manifest.public_key_id == DEFAULT_PUBLIC_KEY_ID

        status, msg = verify_export_package(pkg, trusted_public_key=pub_pem)
        assert status == ExportVerificationStatus.SIGNATURE_VALID

    def test_export_determinism_for_signed_packages(self, monkeypatch, tmp_path, ed25519_keypair):
        _, _, priv_pem, _, _ = ed25519_keypair
        key_file = tmp_path / "k.pem"
        key_file.write_bytes(priv_pem)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))

        task_id = "task-sign-det"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg1 = service.export_lineage("task", task_id, "tenant-s")
        pkg2 = service.export_lineage("task", task_id, "tenant-s")

        assert pkg1.manifest.payload_sha256 == pkg2.manifest.payload_sha256
        assert pkg1.manifest.signature == pkg2.manifest.signature
        assert pkg1.manifest.signature_algorithm == pkg2.manifest.signature_algorithm
        assert pkg1.manifest.public_key_id == pkg2.manifest.public_key_id

    def test_export_fail_closed_on_missing_key_file(self, monkeypatch):
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", "/nonexistent/path/to/key.pem")

        task_id = "task-sign-missing"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        with pytest.raises(AuditSigningKeyConfigurationError, match="does not exist or is unreadable"):
            service.export_lineage("task", task_id, "tenant-s")

    def test_export_fail_closed_on_malformed_key(self, monkeypatch, tmp_path):
        bad_file = tmp_path / "bad.pem"
        bad_file.write_text("CORRUPTED KEY CONTENT")
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(bad_file))

        task_id = "task-sign-corrupt"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        with pytest.raises(AuditSigningKeyConfigurationError, match="does not contain a valid PEM private key"):
            service.export_lineage("task", task_id, "tenant-s")

    def test_export_fail_closed_on_wrong_key_type_rsa(self, monkeypatch, tmp_path):
        rsa_priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        rsa_pem = rsa_priv.private_bytes(
            encoding=Encoding.PEM,
            format=PrivateFormat.PKCS8,
            encryption_algorithm=NoEncryption(),
        )
        rsa_file = tmp_path / "rsa.pem"
        rsa_file.write_bytes(rsa_pem)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(rsa_file))

        task_id = "task-sign-rsa"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        with pytest.raises(AuditSigningKeyConfigurationError, match="unsupported key type"):
            service.export_lineage("task", task_id, "tenant-s")

    def test_verify_fails_with_wrong_public_key(self, monkeypatch, tmp_path, ed25519_keypair):
        _, _, priv_pem, _, _ = ed25519_keypair
        key_file = tmp_path / "audit.pem"
        key_file.write_bytes(priv_pem)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))

        task_id = "task-sign-wrongkey"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        # Generate a distinct wrong public key
        wrong_priv = ed25519.Ed25519PrivateKey.generate()
        wrong_pub_pem = wrong_priv.public_key().public_bytes(
            encoding=Encoding.PEM,
            format=PublicFormat.SubjectPublicKeyInfo,
        )

        status, msg = verify_export_package(pkg, trusted_public_key=wrong_pub_pem)
        assert status == ExportVerificationStatus.SIGNATURE_INVALID
        assert "Ed25519 signature verification failed" in msg

    def test_verify_fails_on_corrupted_signature(self, monkeypatch, tmp_path, ed25519_keypair):
        _, _, priv_pem, pub_pem, _ = ed25519_keypair
        key_file = tmp_path / "audit.pem"
        key_file.write_bytes(priv_pem)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))

        task_id = "task-sign-corruptsig"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        # Corrupt one character in the 128-hex signature
        pkg_dict = pkg.model_dump()
        original_sig = pkg_dict["manifest"]["signature"]
        flipped_sig = ("0" if original_sig[0] != "0" else "1") + original_sig[1:]
        pkg_dict["manifest"]["signature"] = flipped_sig

        status, msg = verify_export_package(pkg_dict, trusted_public_key=pub_pem)
        assert status == ExportVerificationStatus.SIGNATURE_INVALID
        assert "Ed25519 signature verification failed" in msg

    def test_verify_checksum_invalid_preempts_signature_check(self, monkeypatch, tmp_path, ed25519_keypair):
        _, _, priv_pem, pub_pem, _ = ed25519_keypair
        key_file = tmp_path / "audit.pem"
        key_file.write_bytes(priv_pem)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))

        task_id = "task-sign-payloadtamper"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        # Tamper payload
        pkg_dict = pkg.model_dump()
        pkg_dict["payload"]["entity_id"] = "task-altered"

        status, msg = verify_export_package(pkg_dict, trusted_public_key=pub_pem)
        assert status == ExportVerificationStatus.CHECKSUM_INVALID
        assert "Manifest integrity verification failed" in msg

    def test_verify_fails_when_public_key_id_tampered(self, monkeypatch, tmp_path, ed25519_keypair):
        _, _, priv_pem, pub_pem, _ = ed25519_keypair
        key_file = tmp_path / "audit.pem"
        key_file.write_bytes(priv_pem)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))

        task_id = "task-sign-tamperkeyid"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        # Tamper key ID in manifest
        pkg_dict = pkg.model_dump()
        pkg_dict["manifest"]["public_key_id"] = "altered-key-id"

        status, msg = verify_export_package(pkg_dict, trusted_public_key=pub_pem)
        assert status == ExportVerificationStatus.SIGNATURE_INVALID

    def test_verify_signed_package_without_public_key_returns_signature_not_verified(self, monkeypatch, tmp_path, ed25519_keypair):
        _, _, priv_pem, _, _ = ed25519_keypair
        key_file = tmp_path / "audit.pem"
        key_file.write_bytes(priv_pem)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))

        task_id = "task-sign-nokey"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        status, msg = verify_export_package(pkg, trusted_public_key=None)
        assert status == ExportVerificationStatus.SIGNATURE_NOT_VERIFIED
        assert "no trusted public key was supplied" in msg

    def test_verify_unsupported_signature_algorithm(self, monkeypatch, tmp_path, ed25519_keypair):
        _, _, priv_pem, pub_pem, _ = ed25519_keypair
        key_file = tmp_path / "audit.pem"
        key_file.write_bytes(priv_pem)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))

        task_id = "task-sign-badalg"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        pkg_dict = pkg.model_dump()
        pkg_dict["manifest"]["signature_algorithm"] = "rsa-pss-sha256"

        status, msg = verify_export_package(pkg_dict, trusted_public_key=pub_pem)
        assert status == ExportVerificationStatus.UNSUPPORTED_ALGORITHM
        assert "Unsupported signature algorithm" in msg

    def test_verify_fails_closed_on_malformed_public_key_material(self, monkeypatch, tmp_path, ed25519_keypair):
        _, _, priv_pem, _, _ = ed25519_keypair
        key_file = tmp_path / "audit.pem"
        key_file.write_bytes(priv_pem)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))

        task_id = "task-sign-malformed-pubkey"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        # Test cases of malformed public keys
        malformed_keys = [
            "not a valid pem or hex key",
            "-----BEGIN PUBLIC KEY-----\nmalformed-content\n-----END PUBLIC KEY-----",
            b"\x00\x01\x02\x03",  # Invalid byte length (not 32 bytes and not PEM)
            b"short",
            "0123456789abcdef",  # 16 hex chars (8 bytes, not 32 bytes)
            12345,  # Invalid type
            {"key": "value"},  # Invalid dict type
            [],  # Invalid list
        ]

        for bad_key in malformed_keys:
            status, msg = verify_export_package(pkg, trusted_public_key=bad_key)
            # Must strictly fail closed and never return SIGNATURE_VALID
            assert status == ExportVerificationStatus.SIGNATURE_INVALID
            assert "Ed25519 signature verification failed" in msg

    def test_validate_public_key_id_rejections(self):
        # Empty or whitespace
        with pytest.raises(AuditSigningKeyConfigurationError, match="Malformed or unsafe"):
            validate_public_key_id("")
        with pytest.raises(AuditSigningKeyConfigurationError, match="Malformed or unsafe"):
            validate_public_key_id("   ")

        # Path traversal sequences
        with pytest.raises(AuditSigningKeyConfigurationError, match="Malformed or unsafe"):
            validate_public_key_id("..")
        with pytest.raises(AuditSigningKeyConfigurationError, match="Malformed or unsafe"):
            validate_public_key_id("key..traversal")

        # Disallowed characters (spaces, special chars)
        with pytest.raises(AuditSigningKeyConfigurationError, match="Malformed or unsafe"):
            validate_public_key_id("key with spaces")
        with pytest.raises(AuditSigningKeyConfigurationError, match="Malformed or unsafe"):
            validate_public_key_id("key!@#$%")

        # Excessive length (> 128 chars)
        with pytest.raises(AuditSigningKeyConfigurationError, match="Malformed or unsafe"):
            validate_public_key_id("a" * 129)

        # Non-string input
        with pytest.raises(AuditSigningKeyConfigurationError, match="must be a non-empty string"):
            validate_public_key_id(None)
        with pytest.raises(AuditSigningKeyConfigurationError, match="must be a non-empty string"):
            validate_public_key_id(12345)

        # Valid identifiers must succeed and be stripped
        assert validate_public_key_id("jarvis-signer-v1") == "jarvis-signer-v1"
        assert validate_public_key_id("  key_2026.prod-us-west  ") == "key_2026.prod-us-west"

    def test_export_fail_closed_on_invalid_public_key_id_env(self, monkeypatch, tmp_path, ed25519_keypair):
        _, _, priv_pem, _, _ = ed25519_keypair
        key_file = tmp_path / "audit.pem"
        key_file.write_bytes(priv_pem)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))
        monkeypatch.setenv("JARVIS_AUDIT_PUBLIC_KEY_ID", "traversal..id")

        task_id = "task-sign-bad-kid"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        with pytest.raises(AuditSigningKeyConfigurationError, match="Malformed or unsafe public key identifier"):
            service.export_lineage("task", task_id, "tenant-s")

    def test_signing_key_loading_redacts_secrets_from_logs(self, monkeypatch, caplog):
        import logging
        caplog.set_level(logging.DEBUG)

        # 1. Test missing file path — secret path should not be logged in error message
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", "/secret/vault/keys/private_production_ed25519.pem")
        monkeypatch.delenv("JARVIS_AUDIT_SIGNING_KEY", raising=False)
        with pytest.raises(AuditSigningKeyConfigurationError):
            load_signing_key_from_env()

        assert "/secret/vault/keys" not in caplog.text
        assert "private_production_ed25519.pem" not in caplog.text

        caplog.clear()

        # 2. Test invalid PEM env string — raw secret contents must never be logged
        fake_secret = "MIIBVAIBADANBgkqhkiG9w0BAQEFAASCAT4wggE6AgEAAkEAxSUPER_SECRET_TOKEN"
        monkeypatch.delenv("JARVIS_AUDIT_SIGNING_KEY_PATH", raising=False)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY", f"-----BEGIN PRIVATE KEY-----\n{fake_secret}\n-----END PRIVATE KEY-----")
        with pytest.raises(AuditSigningKeyConfigurationError):
            load_signing_key_from_env()

        assert "SUPER_SECRET_TOKEN" not in caplog.text
        assert fake_secret not in caplog.text

        caplog.clear()

        # 3. Test malformed hex seed — raw secret hex string must not be logged
        fake_corrupted_seed = "xxxxbeef12345678deadbeef12345678deadbeef12345678deadbeef12345678"
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY", fake_corrupted_seed)
        with pytest.raises(AuditSigningKeyConfigurationError):
            load_signing_key_from_env()

        assert fake_corrupted_seed not in caplog.text

    def test_verify_handles_missing_or_empty_key_id_in_manifest(self, monkeypatch, tmp_path, ed25519_keypair):
        _, _, priv_pem, pub_pem, _ = ed25519_keypair
        key_file = tmp_path / "audit.pem"
        key_file.write_bytes(priv_pem)
        monkeypatch.setenv("JARVIS_AUDIT_SIGNING_KEY_PATH", str(key_file))

        task_id = "task-sign-empty-kid"
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            session.add(TaskModel(task_id=task_id, tenant_id="tenant-s", user_id="u1", state="COMPLETED", created_at=now, updated_at=now))
            session.commit()

        service = AuditLineageService()
        pkg = service.export_lineage("task", task_id, "tenant-s")

        # Test with empty public_key_id in manifest
        pkg_dict = pkg.model_dump()
        pkg_dict["manifest"]["public_key_id"] = ""
        status, msg = verify_export_package(pkg_dict, trusted_public_key=pub_pem)
        assert status == ExportVerificationStatus.SIGNATURE_INVALID

        # Test with None public_key_id in manifest
        pkg_dict["manifest"]["public_key_id"] = None
        status2, msg2 = verify_export_package(pkg_dict, trusted_public_key=pub_pem)
        assert status2 == ExportVerificationStatus.SIGNATURE_INVALID
