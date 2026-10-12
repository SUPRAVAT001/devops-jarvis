"""
M6 Phase 2 — Prediction Accuracy Evaluator.

Deterministically evaluates post-change verification observations against baseline
PreChangeAssessment expectations across four orthogonal dimensions:
1. Artifact Provenance Accuracy
2. Blast Radius Classification Accuracy
3. Dependency Health & Degradation Accuracy
4. Workload Stability & Impact Forecast Accuracy

SECURITY & ARCHITECTURAL INVARIANTS:
1. ADVISORY ONLY: Generates educational and calibration records; never overrides RiskEngine.
2. DETERMINISTIC MATHEMATICS: Pure closed-form arithmetic in [0.0, 1.0], zero stochastic or LLM components.
3. TENANT ISOLATION: Explicitly scoped by tenant_id across all operations.
4. UNKNOWN != SAFE & STALE != FRESH: Incomplete or stale telemetry yields INCONCLUSIVE calibration.
5. NO MUTATIONS: Pure analytical evaluation service.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Sequence
from uuid import uuid4

from jarvis.domain.graph import BlastRadiusClassification, validate_image_digest
from jarvis.domain.learning import (
    M6_ADVISORY_DISCLAIMER,
    CalibrationRecord,
    ObservationWindowHorizon,
    PostChangeVerification,
    PredictionAccuracyScore,
    PredictionAccuracyTier,
)
from jarvis.domain.pre_change import ForecastConcernLevel, PreChangeAssessment
from jarvis.learning.repository import PostgresPostChangeRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository

logger = logging.getLogger("jarvis.learning.evaluator")

# Weights for multi-dimensional composite scoring (approved M6 architecture Section 11.2)
WEIGHT_BLAST_RADIUS: float = 0.35
WEIGHT_DEPENDENCY_HEALTH: float = 0.25
WEIGHT_PROVENANCE: float = 0.20
WEIGHT_STABILITY: float = 0.20

# Rank mapping for BlastRadiusClassification comparison
BLAST_RADIUS_RANK: dict[BlastRadiusClassification, int] = {
    BlastRadiusClassification.ISOLATED: 1,
    BlastRadiusClassification.NAMESPACE: 2,
    BlastRadiusClassification.CLUSTER: 3,
    BlastRadiusClassification.MULTI_CLUSTER: 4,
}

# Quantitative mapping of ForecastConcernLevel to predicted risk ratio [0.0, 1.0]
CONCERN_LEVEL_RISK_RATIO: dict[ForecastConcernLevel, float] = {
    ForecastConcernLevel.INFORMATIONAL: 0.05,
    ForecastConcernLevel.LOW_CONCERN: 0.15,
    ForecastConcernLevel.MODERATE_CONCERN: 0.40,
    ForecastConcernLevel.ELEVATED_CONCERN: 0.70,
    ForecastConcernLevel.CRITICAL_CONCERN: 0.90,
}

# Horizon weighting when aggregating multiple horizons
HORIZON_WEIGHTS: dict[ObservationWindowHorizon, float] = {
    ObservationWindowHorizon.IMMEDIATE_5M: 0.20,
    ObservationWindowHorizon.PROPAGATION_15M: 0.30,
    ObservationWindowHorizon.EQUILIBRIUM_60M: 0.50,
}


class EvaluatorError(Exception):
    """Base error for prediction accuracy evaluation."""


class AssessmentNotFoundError(EvaluatorError):
    """Raised when the specified PreChangeAssessment cannot be found."""


class TenantMismatchError(EvaluatorError):
    """Raised when an assessment or verification belongs to another tenant."""


class NoVerificationsError(EvaluatorError):
    """Raised when no verification records exist for an assessment."""


def _normalize_digest(digest: str | None) -> str | None:
    if not digest:
        return None
    d = digest.strip().lower()
    try:
        return validate_image_digest(d)
    except Exception:
        return d


class PredictionAccuracyEvaluator:
    """
    Deterministic evaluation service for measuring how accurately PreChangeAssessment
    predicted post-change deployment outcomes.
    """

    def __init__(
        self,
        post_change_repo: PostgresPostChangeRepository | None = None,
        pre_change_repo: PostgresPreChangeRepository | None = None,
    ) -> None:
        self._post_change_repo = post_change_repo or PostgresPostChangeRepository()
        self._pre_change_repo = pre_change_repo or PostgresPreChangeRepository()

    # -----------------------------------------------------------------------
    # Component Dimension Scorers
    # -----------------------------------------------------------------------

    def calculate_provenance_accuracy(
        self,
        assessment: PreChangeAssessment,
        verification: PostChangeVerification,
    ) -> float:
        """
        Dimension 1: Artifact Provenance Accuracy.
        Formula (M6 Spec Section 11.1):
        - 1.0: Observed digest matches expected digest.
        - 0.0: Observed digest diverged from expected digest (Digest Divergence).
        - 0.8: Digest unverified pre-change (tag-only baseline), but container tags match.
        - 0.5: Observed digest missing, incomplete, or unobserved baseline.
        """
        if verification.target_telemetry.is_unknown or verification.target_telemetry.is_stale:
            return 0.5

        expected_digest = _normalize_digest(assessment.artifact_provenance.image_digest)
        observed_digest = _normalize_digest(verification.target_telemetry.container_image_digest)
        expected_tag = (assessment.artifact_provenance.image_tag or "").strip().lower()

        if expected_digest and observed_digest:
            if expected_digest == observed_digest and not verification.digest_divergence_detected:
                return 1.0
            return 0.0

        if expected_tag and not verification.target_telemetry.is_unknown:
            return 0.8

        return 0.5

    def calculate_blast_radius_accuracy(
        self,
        assessment: PreChangeAssessment,
        verification: PostChangeVerification,
    ) -> float:
        """
        Dimension 2: Blast Radius Accuracy.
        Rank order: ISOLATED (1) < NAMESPACE (2) < CLUSTER (3) < MULTI_CLUSTER (4).
        Delta = Rank(Observed) - Rank(Predicted).
        - Delta == 0: 1.0 (Exact match)
        - Delta < 0:  0.7 (Conservative overestimate)
        - Delta > 0:  max(0.0, 1.0 - 0.4 * Delta) (Dangerous underestimate)
        - Unknown/stale: 0.5 (Inconclusive unobserved baseline)
        """
        if verification.target_telemetry.is_unknown or verification.target_telemetry.is_stale:
            return 0.5

        pred_cls = assessment.predicted_impact.blast_radius_classification
        obs_cls = verification.observed_blast_radius

        pred_rank = BLAST_RADIUS_RANK.get(pred_cls, 2)
        obs_rank = BLAST_RADIUS_RANK.get(obs_cls, 2)

        delta = obs_rank - pred_rank

        if delta == 0:
            return 1.0
        elif delta < 0:
            return 0.7
        else:
            score = 1.0 - 0.4 * delta
            return max(0.0, min(1.0, round(score, 4)))

    def calculate_dependency_health_accuracy(
        self,
        assessment: PreChangeAssessment,
        verification: PostChangeVerification,
    ) -> float:
        """
        Dimension 3: Dependency Health Accuracy.
        Formula (M6 Spec Section 11.1):
        A_dep = 1.0 - min(1.0, 0.25 * N_unpredicted_or_unobserved_dependencies)
        Penalizes unpredicted degradations and unobserved/stale dependency states.
        """
        unpredicted_count = len(verification.unpredicted_dependency_failures) + len(
            verification.unpredicted_downstream_degradations
        )
        unknown_or_stale_deps = sum(
            1 for d in verification.affected_dependencies_telemetry if d.is_unknown or d.is_stale
        )
        penalty = min(1.0, 0.25 * (unpredicted_count + unknown_or_stale_deps))
        score = 1.0 - penalty
        return max(0.0, min(1.0, round(score, 4)))

    def calculate_stability_forecast_accuracy(
        self,
        assessment: PreChangeAssessment,
        verification: PostChangeVerification,
    ) -> float:
        """
        Dimension 4: Workload Stability Forecast Accuracy.
        Formula (M6 Spec Section 11.1):
        - Stable & concern <= MODERATE: 1.0 (accurate low risk forecast)
        - Stable & concern == ELEVATED: 0.8
        - Stable & concern == CRITICAL: 0.6 (overestimate)
        - Failed/Rollback/CrashLoop & concern >= ELEVATED: 1.0 (accurate high risk forecast)
        - Failed/Rollback/CrashLoop & concern == MODERATE: 0.5
        - Failed/Rollback/CrashLoop & concern <= LOW: 0.0 (critical underestimate)
        - Unknown/stale telemetry: 0.5 (neutral inconclusive baseline)
        """
        if verification.target_telemetry.is_unknown or verification.target_telemetry.is_stale:
            return 0.5

        is_stable = (
            verification.deployment_execution_succeeded
            and not verification.rollback_occurred
            and verification.target_telemetry.crash_loop_count == 0
            and verification.target_telemetry.is_healthy
        )

        concern = assessment.risk_forecast.overall_concern

        if is_stable:
            if concern in (
                ForecastConcernLevel.INFORMATIONAL,
                ForecastConcernLevel.LOW_CONCERN,
                ForecastConcernLevel.MODERATE_CONCERN,
            ):
                return 1.0
            elif concern == ForecastConcernLevel.ELEVATED_CONCERN:
                return 0.8
            else:  # CRITICAL_CONCERN
                return 0.6
        else:
            if concern in (
                ForecastConcernLevel.ELEVATED_CONCERN,
                ForecastConcernLevel.CRITICAL_CONCERN,
            ):
                return 1.0
            elif concern == ForecastConcernLevel.MODERATE_CONCERN:
                return 0.5
            else:  # INFORMATIONAL or LOW_CONCERN
                return 0.0

    def calculate_overall_accuracy(
        self,
        blast_accuracy: float,
        dep_accuracy: float,
        prov_accuracy: float,
        stab_accuracy: float,
    ) -> float:
        """
        Composite Accuracy Score.
        Formula: 0.35 * A_blast + 0.25 * A_dep + 0.20 * A_prov + 0.20 * A_stab
        """
        composite = (
            WEIGHT_BLAST_RADIUS * blast_accuracy
            + WEIGHT_DEPENDENCY_HEALTH * dep_accuracy
            + WEIGHT_PROVENANCE * prov_accuracy
            + WEIGHT_STABILITY * stab_accuracy
        )
        return max(0.0, min(1.0, round(composite, 4)))

    def calculate_observed_risk(
        self,
        verification: PostChangeVerification,
    ) -> float:
        """
        Calculate observed operational risk / impact ratio in [0.05, 1.0].
        
        Synthesizes:
        1. Workload stability impact:
           - Rollback or execution failure: 0.85
           - CrashLoopBackOff pods (>0): min(0.85, 0.70 + 0.05 * crashloops)
           - Unhealthy workload: 0.50
           - Nominal healthy: 0.05
        2. Observed blast radius impact:
           - ISOLATED: 0.05
           - NAMESPACE: 0.35
           - CLUSTER: 0.70
           - MULTI_CLUSTER: 0.95
        3. Dependency degradation impact:
           - min(0.90, 0.05 + 0.20 * unpredicted_degraded_dependencies)
        
        The composite observed risk is the maximum observed operational severity among
        stability, blast radius, and dependency degradation, bounded in [0.05, 1.0].
        """
        if verification.rollback_occurred or not verification.deployment_execution_succeeded:
            stab_risk = 0.85
        elif verification.target_telemetry.crash_loop_count > 0 or verification.unexpected_crashloops > 0:
            cl = max(verification.target_telemetry.crash_loop_count, verification.unexpected_crashloops)
            stab_risk = min(0.85, 0.70 + 0.05 * cl)
        elif not verification.target_telemetry.is_healthy:
            stab_risk = 0.50
        else:
            stab_risk = 0.05

        blast_risk_map = {
            BlastRadiusClassification.ISOLATED: 0.05,
            BlastRadiusClassification.NAMESPACE: 0.35,
            BlastRadiusClassification.CLUSTER: 0.70,
            BlastRadiusClassification.MULTI_CLUSTER: 0.95,
        }
        blast_risk = blast_risk_map.get(verification.observed_blast_radius, 0.35)

        dep_count = len(verification.unpredicted_dependency_failures) + len(
            verification.unpredicted_downstream_degradations
        )
        dep_risk = min(0.90, 0.05 + 0.20 * dep_count) if dep_count > 0 else 0.05

        obs_risk = max(stab_risk, blast_risk, dep_risk)
        return max(0.05, min(1.0, round(obs_risk, 4)))

    def calculate_calibration_drift(
        self,
        predicted_risk_or_concern: float | ForecastConcernLevel,
        observed_risk_or_accuracy: float | ForecastConcernLevel,
    ) -> float:
        """
        Signed Directional Calibration Drift.
        Formula: Predicted Risk - Observed Risk
        Positive = Overestimated risk.
        Negative = Underestimated risk.
        Zero = Neutral calibration.
        Bounded in [-1.0, 1.0].
        """
        if isinstance(predicted_risk_or_concern, ForecastConcernLevel):
            predicted_risk = CONCERN_LEVEL_RISK_RATIO.get(predicted_risk_or_concern, 0.50)
            observed_risk = float(observed_risk_or_accuracy)
        elif isinstance(observed_risk_or_accuracy, ForecastConcernLevel):
            # Inverted argument pattern / legacy callers: calculate_calibration_drift(overall_accuracy, concern_level)
            predicted_risk = CONCERN_LEVEL_RISK_RATIO.get(observed_risk_or_accuracy, 0.50)
            arg_val = float(predicted_risk_or_concern)
            observed_risk = 1.0 - arg_val
        else:
            predicted_risk = float(predicted_risk_or_concern)
            observed_risk = float(observed_risk_or_accuracy)

        raw_drift = predicted_risk - observed_risk
        return max(-1.0, min(1.0, round(raw_drift, 4)))

    def determine_accuracy_tier(
        self,
        is_complete: bool,
        overall_accuracy: float,
        calibration_drift: float,
    ) -> PredictionAccuracyTier:
        """
        Categorical Classification of Prediction Calibration:
        - INCONCLUSIVE: Incomplete, missing, or stale telemetry.
        - EXACT_CALIBRATION: High accuracy (>= 0.85) and balanced drift (|drift| <= 0.25).
        - OVERESTIMATE: Drift > 0.25.
        - UNDERESTIMATE: Drift < -0.25.
        """
        if not is_complete:
            return PredictionAccuracyTier.INCONCLUSIVE

        if overall_accuracy >= 0.85 and abs(calibration_drift) <= 0.25:
            return PredictionAccuracyTier.EXACT_CALIBRATION

        if calibration_drift > 0.25:
            return PredictionAccuracyTier.OVERESTIMATE

        if calibration_drift < -0.25:
            return PredictionAccuracyTier.UNDERESTIMATE

        if calibration_drift >= 0:
            return PredictionAccuracyTier.OVERESTIMATE
        return PredictionAccuracyTier.UNDERESTIMATE

    # -----------------------------------------------------------------------
    # Verification Evaluation (Single Horizon)
    # -----------------------------------------------------------------------

    def evaluate_verification(
        self,
        verification: PostChangeVerification,
        assessment: PreChangeAssessment,
    ) -> PredictionAccuracyScore:
        """Evaluate a single horizon verification against the baseline PreChangeAssessment."""
        if verification.tenant_id != assessment.tenant_id:
            raise TenantMismatchError("Verification and assessment tenant IDs do not match")

        a_prov = self.calculate_provenance_accuracy(assessment, verification)
        a_blast = self.calculate_blast_radius_accuracy(assessment, verification)
        a_dep = self.calculate_dependency_health_accuracy(assessment, verification)
        a_stab = self.calculate_stability_forecast_accuracy(assessment, verification)

        overall = self.calculate_overall_accuracy(a_blast, a_dep, a_prov, a_stab)
        obs_risk = self.calculate_observed_risk(verification)
        drift = self.calculate_calibration_drift(assessment.risk_forecast.overall_concern, obs_risk)
        tier = self.determine_accuracy_tier(verification.is_telemetry_complete, overall, drift)

        deviations: list[str] = []
        if a_prov < 1.0:
            if verification.digest_divergence_detected:
                deviations.append("Artifact digest divergence detected between forecast and pod status")
            else:
                deviations.append("Container image digest was unverified or incomplete")

        if a_blast < 1.0:
            deviations.append(
                f"Blast radius discrepancy: predicted {assessment.predicted_impact.blast_radius_classification.value}, "
                f"observed {verification.observed_blast_radius.value}"
            )

        if a_dep < 1.0:
            unpredicted = verification.unpredicted_dependency_failures + verification.unpredicted_downstream_degradations
            deviations.append(f"Unpredicted dependency degradations: {', '.join(unpredicted)}")

        if a_stab < 1.0:
            deviations.append(
                f"Stability mismatch: forecast concern {assessment.risk_forecast.overall_concern.value} "
                f"versus execution outcome (succeeded={verification.deployment_execution_succeeded}, "
                f"rollback={verification.rollback_occurred}, crashloops={verification.unexpected_crashloops})"
            )

        dev_summary = (
            f"Horizon {verification.horizon.value}: overall accuracy {overall * 100:.1f}%, "
            f"tier {tier.value}, drift {drift:+.2f}. "
            + (f"Deviations: {'; '.join(deviations)}" if deviations else "No significant deviations observed.")
        )

        return PredictionAccuracyScore(
            accuracy_score_id=str(uuid4()),
            tenant_id=assessment.tenant_id,
            assessment_id=assessment.assessment_id,
            blast_radius_accuracy=a_blast,
            dependency_health_accuracy=a_dep,
            provenance_accuracy=a_prov,
            stability_forecast_accuracy=a_stab,
            overall_accuracy_score=overall,
            accuracy_tier=tier,
            calibration_drift=drift,
            deviation_summary=dev_summary,
            key_deviations=deviations,
            computed_at=datetime.now(timezone.utc),
        )

    # -----------------------------------------------------------------------
    # Assessment Evaluation (Multi-Horizon Aggregation & Calibration Root)
    # -----------------------------------------------------------------------

    def evaluate_assessment(
        self,
        tenant_id: str,
        assessment_id: str,
        *,
        verifications: Sequence[PostChangeVerification] | None = None,
        operator_feedback_notes: str | None = None,
        persist: bool = True,
    ) -> CalibrationRecord:
        """
        Evaluate all available post-change verification horizons for an assessment,
        synthesize multi-horizon calibration, and persist the resulting CalibrationRecord.
        """
        if not tenant_id or not tenant_id.strip():
            raise ValueError("tenant_id must not be empty")
        if not assessment_id or not assessment_id.strip():
            raise ValueError("assessment_id must not be empty")

        assessment = self._pre_change_repo.get_assessment(tenant_id, assessment_id)
        if not assessment:
            raise AssessmentNotFoundError(
                f"PreChangeAssessment {assessment_id} not found for tenant {tenant_id}"
            )

        if assessment.tenant_id != tenant_id:
            raise TenantMismatchError(
                f"Assessment {assessment_id} belongs to tenant {assessment.tenant_id}, not {tenant_id}"
            )

        # Resolve verifications
        verif_list: list[PostChangeVerification] = []
        if verifications is not None:
            verif_list = list(verifications)
        else:
            verif_list = self._post_change_repo.list_verifications_by_assessment(
                tenant_id, assessment_id
            )

        if not verif_list:
            raise NoVerificationsError(
                f"No post-change verification records found for assessment {assessment_id}"
            )

        for v in verif_list:
            if v.tenant_id != tenant_id:
                raise TenantMismatchError(
                    f"Verification {v.verification_id} belongs to tenant {v.tenant_id}, not {tenant_id}"
                )

        # Deduplicate verifications by horizon (keeping latest if multiple)
        by_horizon: dict[ObservationWindowHorizon, PostChangeVerification] = {}
        for v in verif_list:
            by_horizon[v.horizon] = v

        # Calculate individual horizon scores
        scores_by_horizon: dict[ObservationWindowHorizon, PredictionAccuracyScore] = {}
        for h, v in by_horizon.items():
            scores_by_horizon[h] = self.evaluate_verification(v, assessment)

        # Multi-horizon synthesis
        total_weights = sum(HORIZON_WEIGHTS[h] for h in scores_by_horizon)
        if total_weights <= 0:
            total_weights = 1.0

        agg_blast = sum(scores_by_horizon[h].blast_radius_accuracy * HORIZON_WEIGHTS[h] for h in scores_by_horizon) / total_weights
        agg_dep = sum(scores_by_horizon[h].dependency_health_accuracy * HORIZON_WEIGHTS[h] for h in scores_by_horizon) / total_weights
        agg_prov = sum(scores_by_horizon[h].provenance_accuracy * HORIZON_WEIGHTS[h] for h in scores_by_horizon) / total_weights
        agg_stab = sum(scores_by_horizon[h].stability_forecast_accuracy * HORIZON_WEIGHTS[h] for h in scores_by_horizon) / total_weights

        agg_blast = max(0.0, min(1.0, round(agg_blast, 4)))
        agg_dep = max(0.0, min(1.0, round(agg_dep, 4)))
        agg_prov = max(0.0, min(1.0, round(agg_prov, 4)))
        agg_stab = max(0.0, min(1.0, round(agg_stab, 4)))

        overall = self.calculate_overall_accuracy(agg_blast, agg_dep, agg_prov, agg_stab)
        agg_obs_risk = sum(self.calculate_observed_risk(by_horizon[h]) * HORIZON_WEIGHTS[h] for h in scores_by_horizon) / total_weights
        drift = self.calculate_calibration_drift(assessment.risk_forecast.overall_concern, agg_obs_risk)

        all_complete = all(v.is_telemetry_complete for v in by_horizon.values())
        tier = self.determine_accuracy_tier(all_complete, overall, drift)

        is_full_evaluation = len(scores_by_horizon) == len(ObservationWindowHorizon) and all_complete
        eval_status_label = "FULL_MULTI_HORIZON" if is_full_evaluation else "PROVISIONAL"

        # Aggregate deviations
        all_deviations: list[str] = []
        for s in scores_by_horizon.values():
            for d in s.key_deviations:
                if d not in all_deviations:
                    all_deviations.append(d)

        horizon_summary_parts = [
            f"{h.value}: {scores_by_horizon[h].overall_accuracy_score * 100:.1f}% ({scores_by_horizon[h].accuracy_tier.value})"
            for h in sorted(scores_by_horizon.keys(), key=lambda x: x.value)
        ]
        dev_summary = (
            f"Multi-horizon accuracy [{', '.join(horizon_summary_parts)}] ({eval_status_label}). "
            f"Composite score {overall * 100:.1f}%, tier {tier.value}, drift {drift:+.2f}."
        )

        composite_score = PredictionAccuracyScore(
            accuracy_score_id=str(uuid4()),
            tenant_id=tenant_id,
            assessment_id=assessment_id,
            blast_radius_accuracy=agg_blast,
            dependency_health_accuracy=agg_dep,
            provenance_accuracy=agg_prov,
            stability_forecast_accuracy=agg_stab,
            overall_accuracy_score=overall,
            accuracy_tier=tier,
            calibration_drift=drift,
            deviation_summary=dev_summary,
            key_deviations=all_deviations,
            computed_at=datetime.now(timezone.utc),
        )

        # Actionable advisory recommendation
        workload = assessment.workload_name
        provisional_note = "" if is_full_evaluation or not all_complete else " (Provisional: awaiting remaining observation horizons)"
        if tier == PredictionAccuracyTier.EXACT_CALIBRATION:
            recommendation = (
                f"Prediction model is well-calibrated for workload '{workload}'{provisional_note}. "
                f"Retain current topology graph weights and risk thresholds."
            )
        elif tier == PredictionAccuracyTier.OVERESTIMATE:
            recommendation = (
                f"Risk forecast was overly conservative for workload '{workload}' (calibration drift: {drift:+.2f}){provisional_note}. "
                f"Consider adjusting blast-radius risk weight downward for low-frequency changes."
            )
        elif tier == PredictionAccuracyTier.UNDERESTIMATE:
            recommendation = (
                f"Critical underestimation detected for workload '{workload}' (calibration drift: {drift:+.2f}){provisional_note}. "
                f"Recommend expanding context graph dependency tracking and strengthening pre-change checks."
            )
        else:  # INCONCLUSIVE
            recommendation = (
                f"Incomplete or stale telemetry prevented conclusive calibration for '{workload}'. "
                f"Verify observability collectors and cluster metric pipelines."
            )

        calibration_record = CalibrationRecord(
            calibration_id=str(uuid4()),
            tenant_id=tenant_id,
            workload_name=workload,
            environment=assessment.target_environment,
            assessment_id=assessment_id,
            accuracy_score=composite_score,
            operator_feedback_notes=operator_feedback_notes,
            advisory_recommendation=recommendation,
            advisory_disclaimer=M6_ADVISORY_DISCLAIMER,
            created_at=datetime.now(timezone.utc),
        )

        if persist:
            return self._post_change_repo.save_accuracy_record(calibration_record)

        return calibration_record
