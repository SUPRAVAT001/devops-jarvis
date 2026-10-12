"""
M5 Phase 5 — Pre-Change Assessment Service.

Synthesizes multi-source engineering intelligence into a unified,
deterministic PreChangeAssessment domain model prior to change execution.

Synthesizes facts and constraints from:
- M5.4: Cryptographic OCI Image Digest Provenance & Promotion Lineage
- M5.4: Cross-Environment Drift Detection
- M5.3: Context Graph Dependency Safety & Blast Radius Analysis
- M4.3: Health Intelligence (Scores, Crashes, Restarts, Headroom)
- M4.2: Incident Organizational Memory & Post-Mortem Learnings

CRITICAL ARCHITECTURAL INVARIANTS:
1. ADVISORY INTELLIGENCE ONLY:
   This service produces forecasts, concern factors, evidence, and warnings.
   It NEVER authorizes, approves, rejects, executes, promotes, or rolls back changes.
2. NOT A RISK ENGINE:
   ForecastConcernLevel (INFORMATIONAL..CRITICAL_CONCERN) is strictly advisory.
   It MUST NOT replace or map directly to M1 RiskLevel in this layer.
   Authoritative risk evaluation remains governed exclusively by M1 RiskEngine.
3. DETERMINISTIC REPEATABILITY:
   Zero stochastic algorithms, zero LLMs, zero non-deterministic random scoring.
   The same input state produces the identical PreChangeAssessment every time.
4. UNKNOWN != SAFE:
   Missing topology, stale metrics, or absent digests increase uncertainty
   and reduce confidence; they NEVER justify an optimistic safety assumption.
5. STRICT MULTI-TENANCY:
   All queries are strictly filtered by tenant_id. Cross-tenant leakage is impossible.
6. NO CREDENTIALS:
   All secrets, tokens, passwords, and kubeconfigs are scrubbed before model creation.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any
from uuid import uuid4

from jarvis.domain.cross_environment import EvidenceClassification
from jarvis.domain.dependency_safety import (
    DependencyHealthStatus,
    DependencySafetyContext,
)
from jarvis.domain.graph import (
    BlastRadiusClassification,
    validate_image_digest,
)
from jarvis.domain.pre_change import (
    M5_5_ADVISORY_DISCLAIMER,
    ArtifactProvenance,
    AssessmentStatus,
    ChangeEvidence,
    ChangeRiskFactor,
    ChangeRiskForecast,
    ForecastConcernLevel,
    HistoricalChangePattern,
    PreChangeAssessment,
    PreChangeSimulationContext,
    PredictedImpact,
    ProvenanceTier,
)
from jarvis.graph.cross_environment import CrossEnvironmentIntelligenceService
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.safety import DependencySafetyAnalyzer
from jarvis.health.repository import HealthIntelligenceRepository
from jarvis.memory.learning import PostIncidentLearningService
from jarvis.memory.repository import PostgresIncidentMemoryRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository

logger = logging.getLogger("jarvis.graph.pre_change")

DEFAULT_FRESHNESS_WINDOW_SECONDS: float = 900.0  # 15 minutes


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class PreChangeAssessmentService:
    """
    Deterministic synthesis service for PreChangeAssessment.

    Evaluates a planned infrastructure change against platform topology,
    health observations, cryptographic provenance, and organizational memory.
    """

    def __init__(
        self,
        graph_repo: PostgresContextGraphRepository | None = None,
        safety_analyzer: DependencySafetyAnalyzer | None = None,
        cross_env_service: CrossEnvironmentIntelligenceService | None = None,
        health_repo: HealthIntelligenceRepository | None = None,
        memory_repo: PostgresIncidentMemoryRepository | None = None,
        pre_change_repo: PostgresPreChangeRepository | None = None,
        learning_service: PostIncidentLearningService | None = None,
        freshness_window_seconds: float = DEFAULT_FRESHNESS_WINDOW_SECONDS,
    ) -> None:
        self.graph_repo = graph_repo or PostgresContextGraphRepository()
        self.health_repo = health_repo or HealthIntelligenceRepository()
        self.safety_analyzer = safety_analyzer or DependencySafetyAnalyzer(
            graph_repo=self.graph_repo,
            health_repo=self.health_repo,
        )
        self.cross_env_service = cross_env_service or CrossEnvironmentIntelligenceService(
            graph_repo=self.graph_repo,
            health_repo=self.health_repo,
        )
        self.memory_repo = memory_repo or PostgresIncidentMemoryRepository()
        self.learning_service = learning_service or PostIncidentLearningService(self.memory_repo)
        self.pre_change_repo = pre_change_repo or PostgresPreChangeRepository()
        self.freshness_window_seconds = freshness_window_seconds

    def assess_change(
        self,
        tenant_id: str,
        action: Any = None,
        *,
        target_workload: str | None = None,
        target_environment: str | None = None,
        target_namespace: str | None = None,
        target_cluster: str | None = None,
        image_repository: str | None = None,
        image_tag: str | None = None,
        image_digest: str | None = None,
        planned_replicas: int | None = None,
        intent_reference: str | None = None,
        task_id: str | None = None,
        action_id: str | None = None,
        action_type: str | None = None,
        authoritative_m1_plan_risk: str | None = None,
        persist: bool = False,
    ) -> PreChangeAssessment:
        """
        Synthesize comprehensive pre-change engineering intelligence for a planned change.

        Parameters:
        - tenant_id: Authoritative tenant scoping all queries.
        - action: Optional ActionSchema, DeploymentAction, or dict describing the planned action.
        - keyword parameters: Direct values or overrides for action attributes.
        - persist: If True, saves the assessment to the pre_change_assessments repository.
        """
        if not tenant_id or not str(tenant_id).strip():
            raise ValueError("tenant_id must be a non-empty string.")

        # -------------------------------------------------------------------
        # 1. Parameter Extraction & Normalization
        # -------------------------------------------------------------------
        workload = (
            getattr(action, "workload_name", None)
            or (action.get("workload_name") if isinstance(action, dict) else None)
            or target_workload
        )
        if not workload or not str(workload).strip():
            raise ValueError("target_workload must be specified directly or on action.workload_name.")
        workload = str(workload).strip()

        namespace = (
            getattr(action, "namespace", None)
            or (action.get("namespace") if isinstance(action, dict) else None)
            or target_namespace
            or "default"
        )
        cluster = (
            getattr(action, "cluster", None)
            or (action.get("cluster") if isinstance(action, dict) else None)
            or target_cluster
            or "cluster-1"
        )

        environment = target_environment or getattr(action, "environment", None) or (
            action.get("environment") if isinstance(action, dict) else None
        )
        if not environment:
            lower_ns = namespace.lower()
            if "prod" in lower_ns:
                environment = "production"
            elif "stag" in lower_ns:
                environment = "staging"
            elif "dev" in lower_ns:
                environment = "development"
            else:
                environment = "production"

        img_repo = (
            getattr(action, "image_repository", None)
            or (action.get("image_repository") if isinstance(action, dict) else None)
            or image_repository
            or workload
        )
        img_tag = (
            getattr(action, "image_tag", None)
            or (action.get("image_tag") if isinstance(action, dict) else None)
            or image_tag
            or "latest"
        )
        raw_digest = (
            getattr(action, "image_digest", None)
            or (action.get("image_digest") if isinstance(action, dict) else None)
            or image_digest
        )
        norm_digest = validate_image_digest(raw_digest)

        t_id = (
            getattr(action, "task_id", None)
            or (action.get("task_id") if isinstance(action, dict) else None)
            or task_id
        )
        a_id = (
            getattr(action, "action_id", None)
            or (action.get("action_id") if isinstance(action, dict) else None)
            or action_id
        )
        raw_action_type = (
            getattr(action, "action_type", None)
            or (action.get("action_type") if isinstance(action, dict) else None)
            or action_type
            or "kubernetes.deploy_workload"
        )
        act_type_str = raw_action_type.value if hasattr(raw_action_type, "value") else str(raw_action_type)

        intent_ref = (
            intent_reference
            or getattr(action, "intent_reference", None)
            or (action.get("intent_reference") if isinstance(action, dict) else None)
        )

        evidence_items: list[ChangeEvidence] = []
        risk_factors: list[ChangeRiskFactor] = []
        uncertainties: list[str] = []
        now_utc = datetime.now(timezone.utc)

        # -------------------------------------------------------------------
        # 2. Cryptographic Artifact Provenance Evaluation (M5.4 Hardening)
        # -------------------------------------------------------------------
        provenance, prov_evidence, prov_factor = self._evaluate_artifact_provenance(
            tenant_id=tenant_id,
            workload_name=workload,
            image_repository=img_repo,
            image_tag=img_tag,
            image_digest=norm_digest,
            target_environment=environment,
        )
        evidence_items.append(prov_evidence)
        if prov_factor:
            risk_factors.append(prov_factor)

        # -------------------------------------------------------------------
        # 3. Context Graph Dependency Safety & Blast Radius Analysis (M5.3)
        # -------------------------------------------------------------------
        predicted_impact, dep_evidence, dep_factors, topo_uncertainties = self._evaluate_dependency_safety(
            tenant_id=tenant_id,
            workload_name=workload,
            namespace=namespace,
            cluster=cluster,
            environment=environment,
            task_id=t_id,
            action_id=a_id,
            action_type=act_type_str,
        )
        evidence_items.extend(dep_evidence)
        risk_factors.extend(dep_factors)
        uncertainties.extend(topo_uncertainties)

        # -------------------------------------------------------------------
        # 4. Workload Health & Stability Evaluation (M4.3)
        # -------------------------------------------------------------------
        health_evidence, health_factors, health_uncertainties, is_health_stale, is_health_unknown = (
            self._evaluate_health_intelligence(
                tenant_id=tenant_id,
                workload_name=workload,
                namespace=namespace,
                cluster_id=cluster,
            )
        )
        evidence_items.extend(health_evidence)
        risk_factors.extend(health_factors)
        uncertainties.extend(health_uncertainties)

        # -------------------------------------------------------------------
        # 5. Incident Memory & Historical Failure Grounding (M4.2)
        # -------------------------------------------------------------------
        historical_patterns, mem_evidence, mem_factors, mem_uncertainties = (
            self._evaluate_historical_patterns(
                tenant_id=tenant_id,
                workload_name=workload,
                environment=environment,
                namespace=namespace,
            )
        )
        evidence_items.extend(mem_evidence)
        risk_factors.extend(mem_factors)
        uncertainties.extend(mem_uncertainties)

        # -------------------------------------------------------------------
        # 6. Cross-Environment Drift Evaluation (M5.4)
        # -------------------------------------------------------------------
        drift_evidence, drift_factors = self._evaluate_environment_drift(
            tenant_id=tenant_id,
            workload_name=workload,
            target_environment=environment,
        )
        evidence_items.extend(drift_evidence)
        risk_factors.extend(drift_factors)

        # -------------------------------------------------------------------
        # 7. Deterministic Concern Scoring & Forecast Synthesis
        # -------------------------------------------------------------------
        risk_forecast, computed_confidence = self._synthesize_risk_forecast(
            risk_factors=risk_factors,
            is_topology_unknown=(predicted_impact.blast_radius_classification == BlastRadiusClassification.UNKNOWN),
            is_health_stale=is_health_stale,
            is_health_unknown=is_health_unknown,
            has_digest=(norm_digest is not None),
            has_history=(len(historical_patterns) > 0),
        )

        # -------------------------------------------------------------------
        # 8. Simulation Context Synthesis (Preconditions & Verifications)
        # -------------------------------------------------------------------
        simulation_context = self._synthesize_simulation_context(
            predicted_impact=predicted_impact,
            provenance=provenance,
            risk_factors=risk_factors,
        )

        # -------------------------------------------------------------------
        # 9. PreChangeAssessment Aggregate Root Assembly
        # -------------------------------------------------------------------
        is_aggregate_unknown = (
            predicted_impact.blast_radius_classification == BlastRadiusClassification.UNKNOWN
            or is_health_unknown
            or provenance.provenance_tier == ProvenanceTier.UNKNOWN
        )
        is_aggregate_stale = is_health_stale

        assessment = PreChangeAssessment(
            assessment_id=str(uuid4()),
            tenant_id=tenant_id,
            task_id=t_id,
            action_id=a_id,
            intent_reference=intent_ref,
            workload_name=workload,
            target_environment=environment,
            target_namespace=namespace,
            target_cluster=cluster,
            action_type=act_type_str,
            artifact_provenance=provenance,
            risk_forecast=risk_forecast,
            predicted_impact=predicted_impact,
            historical_patterns=historical_patterns,
            evidence_items=evidence_items,
            simulation_context=simulation_context,
            uncertainty=uncertainties,
            is_unknown=is_aggregate_unknown,
            is_stale=is_aggregate_stale,
            authoritative_m1_plan_risk=authoritative_m1_plan_risk,
            status=AssessmentStatus.COMPLETED,
            schema_version="1.0",
            advisory_disclaimer=M5_5_ADVISORY_DISCLAIMER,
            created_at=now_utc,
            completed_at=datetime.now(timezone.utc),
        )

        if persist:
            try:
                assessment = self.pre_change_repo.save_assessment(assessment)
            except Exception as e:
                logger.error(f"Failed to persist pre-change assessment {assessment.assessment_id}: {e}")

        return assessment

    # -----------------------------------------------------------------------
    # Subsystem Evaluators
    # -----------------------------------------------------------------------

    def _evaluate_artifact_provenance(
        self,
        tenant_id: str,
        workload_name: str,
        image_repository: str,
        image_tag: str,
        image_digest: str | None,
        target_environment: str,
    ) -> tuple[ArtifactProvenance, ChangeEvidence, ChangeRiskFactor | None]:
        """
        Evaluate cryptographic image artifact provenance against recorded change history.
        """
        ev_id = str(uuid4())
        upstream_env: str | None = None
        upstream_digest: str | None = None
        promotion_lineage_id: str | None = None
        is_divergent = False

        # Query recent changes for this workload within tenant
        try:
            changes = self.graph_repo.list_changes(
                tenant_id=tenant_id,
                workload_name=workload_name,
                limit=50,
            )
        except Exception as e:
            logger.warning(f"Error reading changes for provenance evaluation: {e}")
            changes = []

        # Find changes in upstream environments (development, staging, or testing)
        target_env_lower = target_environment.lower()
        upstream_changes = [
            c for c in changes
            if (c.environment or "").lower() != target_env_lower
            and (c.environment or "").lower() in ("development", "staging", "testing", "dev", "stage")
        ]
        # Sort chronologically descending
        upstream_changes.sort(
            key=lambda c: _ensure_utc(c.changed_at) or datetime.min.replace(tzinfo=timezone.utc),
            reverse=True,
        )

        # Match by tag first
        matching_tag_change = next(
            (c for c in upstream_changes if c.new_value and (f":{image_tag}" in c.new_value or c.new_value == image_tag)),
            None,
        )

        risk_factor: ChangeRiskFactor | None = None

        if image_digest is not None:
            if matching_tag_change is not None:
                upstream_env = matching_tag_change.environment
                upstream_digest = matching_tag_change.image_digest
                promotion_lineage_id = matching_tag_change.correlation_id or matching_tag_change.change_id

                if upstream_digest is not None:
                    if upstream_digest.lower() == image_digest.lower():
                        tier = ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED
                        notes = (
                            f"Verified immutable container image digest '{image_digest}' against upstream "
                            f"environment '{upstream_env}'."
                        )
                        is_divergent = False
                    else:
                        tier = ProvenanceTier.DIGEST_DIVERGENCE
                        notes = (
                            f"CRITICAL DIGEST DIVERGENCE: Target image digest '{image_digest}' does not match "
                            f"upstream '{upstream_env}' digest '{upstream_digest}' for tag '{image_tag}'."
                        )
                        is_divergent = True
                        risk_factor = ChangeRiskFactor(
                            category="artifact",
                            severity=ForecastConcernLevel.CRITICAL_CONCERN,
                            summary=(
                                f"Digest divergence detected: container image digest differs from verified "
                                f"upstream promotion for tag '{image_tag}' (tag collision risk)."
                            ),
                            evidence_refs=[ev_id],
                            escalation_recommendation="Recommend M1 RiskEngine HIGH/CRITICAL escalation due to cryptographic divergence",
                        )
                else:
                    # Upstream has matching tag but no digest recorded
                    tier = ProvenanceTier.UNVERIFIED_ARTIFACT
                    notes = (
                        f"Target deployment specifies digest '{image_digest}', but upstream '{upstream_env}' "
                        f"has no recorded cryptographic digest for tag '{image_tag}'."
                    )
                    risk_factor = ChangeRiskFactor(
                        category="artifact",
                        severity=ForecastConcernLevel.LOW_CONCERN,
                        summary=f"Upstream promotion '{upstream_env}' lacks cryptographic digest for tag '{image_tag}'.",
                        evidence_refs=[ev_id],
                    )
            else:
                # No matching upstream tag change found
                # Check if digest itself was deployed anywhere upstream
                matching_digest_change = next(
                    (c for c in upstream_changes if c.image_digest and c.image_digest.lower() == image_digest.lower()),
                    None,
                )
                if matching_digest_change is not None:
                    upstream_env = matching_digest_change.environment
                    upstream_digest = matching_digest_change.image_digest
                    promotion_lineage_id = matching_digest_change.correlation_id or matching_digest_change.change_id
                    tier = ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED
                    notes = f"Verified container image digest '{image_digest}' against upstream deployment in '{upstream_env}'."
                    is_divergent = False
                else:
                    tier = ProvenanceTier.UNVERIFIED_ARTIFACT
                    notes = (
                        f"Target has digest '{image_digest}', but no prior upstream promotion was "
                        f"recorded in context graph."
                    )
                    risk_factor = ChangeRiskFactor(
                        category="artifact",
                        severity=ForecastConcernLevel.LOW_CONCERN,
                        summary="Target image digest has no prior upstream promotion record.",
                        evidence_refs=[ev_id],
                    )
        else:
            # Digest is NOT provided (mutable tag fallback)
            if matching_tag_change is not None:
                upstream_env = matching_tag_change.environment
                upstream_digest = matching_tag_change.image_digest
                promotion_lineage_id = matching_tag_change.correlation_id or matching_tag_change.change_id
                tier = ProvenanceTier.MUTABLE_TAG_MATCH
                notes = (
                    f"Mutable tag '{image_tag}' matches upstream deployment in '{upstream_env}', "
                    f"but target deployment lacks immutable cryptographic digest."
                )
                risk_factor = ChangeRiskFactor(
                    category="artifact",
                    severity=ForecastConcernLevel.MODERATE_CONCERN,
                    summary=f"Mutable tag '{image_tag}' deployed without cryptographic digest verification.",
                    evidence_refs=[ev_id],
                    escalation_recommendation="Recommend deploying with immutable sha256 digest to prevent tag mutation",
                )
            else:
                tier = ProvenanceTier.UNVERIFIED_ARTIFACT
                notes = f"Mutable tag '{image_tag}' has no recorded upstream promotion in context graph."
                risk_factor = ChangeRiskFactor(
                    category="artifact",
                    severity=ForecastConcernLevel.MODERATE_CONCERN,
                    summary=f"Unpromoted mutable tag '{image_tag}' with no verified upstream promotion.",
                    evidence_refs=[ev_id],
                )

        evidence = ChangeEvidence(
            evidence_id=ev_id,
            evidence_type="artifact_provenance",
            classification=EvidenceClassification.OBSERVED,
            source_reference="context_graph",
            description=notes,
            confidence=0.98 if tier == ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED else 0.70,
            properties={
                "provenance_tier": tier.value,
                "image_repository": image_repository,
                "image_tag": image_tag,
                "image_digest": image_digest,
                "upstream_digest": upstream_digest,
                "upstream_environment": upstream_env,
                "is_divergent": is_divergent,
            },
        )

        provenance = ArtifactProvenance(
            image_repository=image_repository,
            image_tag=image_tag,
            image_digest=image_digest,
            provenance_tier=tier,
            upstream_environment=upstream_env,
            upstream_digest=upstream_digest,
            promotion_lineage_id=promotion_lineage_id,
            is_divergent=is_divergent,
            confidence=0.98 if tier == ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED else 0.70,
            source_references=[ev_id],
            verification_notes=notes,
        )

        return provenance, evidence, risk_factor

    def _evaluate_dependency_safety(
        self,
        tenant_id: str,
        workload_name: str,
        namespace: str,
        cluster: str,
        environment: str,
        task_id: str | None,
        action_id: str | None,
        action_type: str,
    ) -> tuple[PredictedImpact, list[ChangeEvidence], list[ChangeRiskFactor], list[str]]:
        """
        Evaluate dependency safety context, critical paths, and blast radius (M5.3).
        """
        evidence_items: list[ChangeEvidence] = []
        risk_factors: list[ChangeRiskFactor] = []
        uncertainties: list[str] = []

        try:
            safety_ctx: DependencySafetyContext = self.safety_analyzer.build_safety_context(
                tenant_id=tenant_id,
                target_workload=workload_name,
                namespace=namespace,
                cluster_id=cluster,
                task_id=task_id,
                action_id=action_id,
                environment=environment,
            )
        except Exception as e:
            logger.error(f"Dependency safety traversal failed: {e}")
            ev_id = str(uuid4())
            evidence_items.append(
                ChangeEvidence(
                    evidence_id=ev_id,
                    evidence_type="dependency_safety_error",
                    classification=EvidenceClassification.UNKNOWN,
                    source_reference="dependency_safety",
                    description=f"Dependency safety traversal error: {e}",
                    confidence=0.0,
                    is_unknown=True,
                )
            )
            uncertainties.append("Dependency safety analysis failed; topology is unverified.")
            impact = PredictedImpact(
                blast_radius_classification=BlastRadiusClassification.UNKNOWN,
                affected_workloads=[workload_name],
                affected_environments=[environment],
                affected_namespaces=[namespace],
                upstream_dependencies=[],
                downstream_dependents=[],
                unhealthy_dependencies_count=0,
                degraded_dependents_count=0,
                confidence=0.2,
                uncertainty=["Safety traversal error"],
                evidence_refs=[ev_id],
                impact_summary="Dependency traversal failed; blast radius cannot be safely bounded.",
            )
            return impact, evidence_items, risk_factors, uncertainties

        ev_topo_id = str(uuid4())
        direct_up = [
            getattr(d, "name", None) or getattr(d, "node_name", None) or getattr(d, "external_id", None) or d.node_id
            for d in safety_ctx.direct_upstream_dependencies
        ]
        all_down = [
            getattr(d, "name", None) or getattr(d, "node_name", None) or getattr(d, "external_id", None) or d.node_id
            for d in (safety_ctx.direct_downstream_dependents + safety_ctx.transitive_downstream_dependents)
        ]
        affected_wls = list(dict.fromkeys(safety_ctx.affected_workloads or [workload_name]))
        affected_nss = list(dict.fromkeys(safety_ctx.affected_namespaces or [namespace]))

        # Count unhealthy upstream dependencies
        all_up_nodes = safety_ctx.direct_upstream_dependencies + safety_ctx.transitive_upstream_dependencies
        unhealthy_up = [
            d for d in all_up_nodes
            if d.health_status in (DependencyHealthStatus.UNHEALTHY, DependencyHealthStatus.DEGRADED)
        ]
        unhealthy_up_count = len(unhealthy_up)

        # Count degraded downstream dependents
        all_down_nodes = safety_ctx.direct_downstream_dependents + safety_ctx.transitive_downstream_dependents
        degraded_down = [
            d for d in all_down_nodes
            if d.health_status in (DependencyHealthStatus.DEGRADED, DependencyHealthStatus.UNHEALTHY)
        ]
        degraded_down_count = len(degraded_down)

        blast_class = safety_ctx.blast_radius_classification
        is_unknown_topo = (
            getattr(safety_ctx, "is_unknown", False)
            or getattr(safety_ctx, "is_unknown_topology", False)
            or (blast_class == BlastRadiusClassification.UNKNOWN)
        )

        if is_unknown_topo:
            uncertainties.append("Workload or dependency topology is unindexed in context graph: UNKNOWN != SAFE.")
            risk_factors.append(
                ChangeRiskFactor(
                    category="topology",
                    severity=ForecastConcernLevel.MODERATE_CONCERN,
                    summary="Topology is unindexed in context graph: blast radius cannot be bounded.",
                    evidence_refs=[ev_topo_id],
                )
            )

        if safety_ctx.is_stale:
            uncertainties.append("Dependency topology observations exceed 15-minute freshness threshold.")
            risk_factors.append(
                ChangeRiskFactor(
                    category="topology",
                    severity=ForecastConcernLevel.LOW_CONCERN,
                    summary="Dependency topology is stale (>15m old).",
                    evidence_refs=[ev_topo_id],
                )
            )

        # Unhealthy upstream dependency risk factor
        if unhealthy_up_count > 0:
            unhealthy_names = ", ".join(
                getattr(d, "name", None) or getattr(d, "node_name", None) or getattr(d, "external_id", None) or d.node_id
                for d in unhealthy_up[:3]
            )
            has_critical = any(d.criticality.value == "CRITICAL" for d in unhealthy_up if hasattr(d, "criticality"))
            severity = ForecastConcernLevel.CRITICAL_CONCERN if has_critical else ForecastConcernLevel.ELEVATED_CONCERN
            risk_factors.append(
                ChangeRiskFactor(
                    category="dependency",
                    severity=severity,
                    summary=(
                        f"{unhealthy_up_count} upstream dependencies are currently unhealthy or degraded "
                        f"({unhealthy_names})."
                    ),
                    evidence_refs=[ev_topo_id],
                    escalation_recommendation="Recommend M1 RiskEngine HIGH escalation: target depends on degraded upstream services",
                )
            )

        # Large blast radius risk factor
        if blast_class in (BlastRadiusClassification.CLUSTER, BlastRadiusClassification.MULTI_CLUSTER):
            risk_factors.append(
                ChangeRiskFactor(
                    category="dependency",
                    severity=ForecastConcernLevel.ELEVATED_CONCERN,
                    summary=(
                        f"Broad blast radius ({blast_class.value}): changes potentially propagate across "
                        f"{len(all_down)} downstream dependents and multiple namespaces."
                    ),
                    evidence_refs=[ev_topo_id],
                    escalation_recommendation="Recommend staged deployment with strict verification",
                )
            )

        topo_notes = (
            f"Blast radius classified as {blast_class.value}. "
            f"Observed {len(direct_up)} direct upstream dependencies and {len(all_down)} downstream dependents."
        )

        evidence_items.append(
            ChangeEvidence(
                evidence_id=ev_topo_id,
                evidence_type="topology_blast_radius",
                classification=(
                    EvidenceClassification.UNKNOWN if is_unknown_topo else EvidenceClassification.OBSERVED
                ),
                source_reference="context_graph",
                description=topo_notes,
                confidence=0.5 if is_unknown_topo else 0.95,
                is_unknown=is_unknown_topo,
                is_stale=safety_ctx.is_stale,
                properties={
                    "blast_radius": blast_class.value,
                    "upstream_count": len(direct_up),
                    "downstream_count": len(all_down),
                    "unhealthy_upstream_count": unhealthy_up_count,
                    "degraded_downstream_count": degraded_down_count,
                },
            )
        )

        impact = PredictedImpact(
            blast_radius_classification=blast_class,
            affected_workloads=affected_wls,
            affected_environments=[environment],
            affected_namespaces=affected_nss,
            upstream_dependencies=direct_up,
            downstream_dependents=all_down,
            unhealthy_dependencies_count=unhealthy_up_count,
            degraded_dependents_count=degraded_down_count,
            confidence=0.5 if is_unknown_topo else 0.92,
            uncertainty=list(uncertainties),
            evidence_refs=[ev_topo_id],
            impact_summary=topo_notes,
        )

        return impact, evidence_items, risk_factors, uncertainties

    def _evaluate_health_intelligence(
        self,
        tenant_id: str,
        workload_name: str,
        namespace: str,
        cluster_id: str,
    ) -> tuple[list[ChangeEvidence], list[ChangeRiskFactor], list[str], bool, bool]:
        """
        Evaluate workload health scores, active crashloops, and restarts (M4.3).
        """
        evidence_items: list[ChangeEvidence] = []
        risk_factors: list[ChangeRiskFactor] = []
        uncertainties: list[str] = []
        is_stale = False
        is_unknown = False

        try:
            scores = self.health_repo.get_workload_scores(
                tenant_id=tenant_id,
                workload_name=workload_name,
                namespace=namespace,
                limit=5,
            )
        except Exception as e:
            logger.warning(f"Error reading health scores: {e}")
            scores = []

        if not scores:
            is_unknown = True
            ev_id = str(uuid4())
            evidence_items.append(
                ChangeEvidence(
                    evidence_id=ev_id,
                    evidence_type="workload_health",
                    classification=EvidenceClassification.UNKNOWN,
                    source_reference="health_intelligence",
                    description=f"No health telemetry or health scores found for workload '{workload_name}'.",
                    confidence=0.0,
                    is_unknown=True,
                )
            )
            uncertainties.append(f"Workload '{workload_name}' health status is unknown: UNKNOWN != HEALTHY.")
            risk_factors.append(
                ChangeRiskFactor(
                    category="health",
                    severity=ForecastConcernLevel.LOW_CONCERN,
                    summary=f"No health scores recorded for workload '{workload_name}'.",
                    evidence_refs=[ev_id],
                )
            )
            return evidence_items, risk_factors, uncertainties, is_stale, is_unknown

        latest_score = scores[0]
        obs_dt = _ensure_utc(latest_score.get("observed_at"))
        if obs_dt:
            age_s = (datetime.now(timezone.utc) - obs_dt).total_seconds()
            if age_s > self.freshness_window_seconds:
                is_stale = True
                uncertainties.append(f"Health score telemetry is stale ({int(age_s / 60)}m old, exceeds 15m threshold).")

        score_val = float(latest_score.get("score", 1.0))
        crash_loops = int(latest_score.get("crash_loop_pods", 0))
        oom_kills = int(latest_score.get("oom_killed_pods", 0))
        total_restarts = int(latest_score.get("total_restarts", 0))

        ev_health_id = str(uuid4())
        desc = (
            f"Workload health score {score_val:.2f}. "
            f"CrashLoops: {crash_loops}, OOMKills: {oom_kills}, Restarts: {total_restarts}."
        )

        evidence_items.append(
            ChangeEvidence(
                evidence_id=ev_health_id,
                evidence_type="workload_health",
                classification=EvidenceClassification.OBSERVED,
                source_reference="health_intelligence",
                description=desc,
                confidence=0.6 if is_stale else 0.95,
                is_stale=is_stale,
                properties={
                    "score": score_val,
                    "crash_loop_pods": crash_loops,
                    "oom_killed_pods": oom_kills,
                    "total_restarts": total_restarts,
                },
            )
        )

        # CrashLoop factor
        if crash_loops > 0 or oom_kills > 0:
            risk_factors.append(
                ChangeRiskFactor(
                    category="health",
                    severity=ForecastConcernLevel.ELEVATED_CONCERN,
                    summary=(
                        f"Active stability faults detected: {crash_loops} crash-looping pod(s) "
                        f"and {oom_kills} OOMKilled pod(s)."
                    ),
                    evidence_refs=[ev_health_id],
                    escalation_recommendation="Recommend resolving pod crashes prior to executing planned rollout",
                )
            )
        elif score_val < 0.6:
            risk_factors.append(
                ChangeRiskFactor(
                    category="health",
                    severity=ForecastConcernLevel.MODERATE_CONCERN,
                    summary=f"Degraded workload health score ({score_val:.2f}) observed.",
                    evidence_refs=[ev_health_id],
                )
            )

        if is_stale:
            risk_factors.append(
                ChangeRiskFactor(
                    category="health",
                    severity=ForecastConcernLevel.LOW_CONCERN,
                    summary="Workload health data is stale (>15m old).",
                    evidence_refs=[ev_health_id],
                )
            )

        return evidence_items, risk_factors, uncertainties, is_stale, is_unknown

    def _evaluate_historical_patterns(
        self,
        tenant_id: str,
        workload_name: str,
        environment: str,
        namespace: str,
    ) -> tuple[list[HistoricalChangePattern], list[ChangeEvidence], list[ChangeRiskFactor], list[str]]:
        """
        Evaluate historical failure records and organizational post-mortems (M4.2).
        """
        patterns: list[HistoricalChangePattern] = []
        evidence_items: list[ChangeEvidence] = []
        risk_factors: list[ChangeRiskFactor] = []
        uncertainties: list[str] = []

        try:
            candidates = self.memory_repo.find_similar_learning_candidates(
                tenant_id=tenant_id,
                environment=environment,
                service=workload_name,
                workload=workload_name,
                limit=10,
            )
        except Exception as e:
            logger.warning(f"Error querying historical learning records: {e}")
            candidates = []

        if not candidates:
            ev_id = str(uuid4())
            evidence_items.append(
                ChangeEvidence(
                    evidence_id=ev_id,
                    evidence_type="historical_memory",
                    classification=EvidenceClassification.OBSERVED,
                    source_reference="incident_memory",
                    description=f"Zero matching historical incident or failure patterns found for '{workload_name}'.",
                    confidence=0.9,
                )
            )
            return patterns, evidence_items, risk_factors, uncertainties

        for c in candidates:
            # Deterministic similarity scoring matching IncidentLearningEngine
            score = 0.0
            if c.workload and c.workload.strip().lower() == workload_name.strip().lower():
                score += 0.35
            if c.service and c.service.strip().lower() == workload_name.strip().lower():
                score += 0.25
            if c.environment and c.environment.strip().lower() == environment.strip().lower():
                score += 0.20
            if c.namespace and c.namespace.strip().lower() == namespace.strip().lower():
                score += 0.20

            final_score = min(1.0, round(score, 2))
            if final_score < 0.25:
                continue

            ev_id = str(uuid4())
            is_recurrence_flag = (final_score >= 0.85) or c.rollback_required or c.is_recurrence
            prev_outcome = c.final_remediation_outcome or ("rolled_back" if c.rollback_required else "resolved")

            pat = HistoricalChangePattern(
                pattern_id=f"pat-{c.learning_id[:8]}",
                pattern_type="similar_incident",
                workload=c.workload or workload_name,
                environment=c.environment or environment,
                similarity_score=final_score,
                incident_id=c.incident_id,
                title=c.signature_summary or f"Historical Incident {c.incident_id}",
                root_cause_summary=c.root_cause_summary,
                previous_outcome=prev_outcome,
                recurrence_indicator=is_recurrence_flag,
                evidence_refs=[ev_id],
                lessons_learned=c.lessons_learned,
            )
            patterns.append(pat)

            evidence_items.append(
                ChangeEvidence(
                    evidence_id=ev_id,
                    evidence_type="historical_pattern",
                    classification=EvidenceClassification.INFERRED,
                    source_reference="incident_memory",
                    description=(
                        f"Matched historical incident {c.incident_id} (similarity: {final_score:.2f}) "
                        f"with outcome '{prev_outcome}'."
                    ),
                    confidence=final_score,
                    properties={
                        "incident_id": c.incident_id,
                        "similarity_score": final_score,
                        "previous_outcome": prev_outcome,
                        "rollback_required": c.rollback_required,
                    },
                )
            )

            # Recurrence factor
            if is_recurrence_flag and (c.rollback_required or prev_outcome == "rolled_back"):
                severity = (
                    ForecastConcernLevel.ELEVATED_CONCERN
                    if final_score >= 0.80
                    else ForecastConcernLevel.MODERATE_CONCERN
                )
                risk_factors.append(
                    ChangeRiskFactor(
                        category="historical",
                        severity=severity,
                        summary=(
                            f"High similarity ({final_score:.2f}) to past incident {c.incident_id} "
                            f"which required a rollback. Root cause: {c.root_cause_summary or 'unspecified'}."
                        ),
                        evidence_refs=[ev_id],
                        escalation_recommendation="Review historical post-mortem lessons before proceeding",
                    )
                )

        return patterns, evidence_items, risk_factors, uncertainties

    def _evaluate_environment_drift(
        self,
        tenant_id: str,
        workload_name: str,
        target_environment: str,
    ) -> tuple[list[ChangeEvidence], list[ChangeRiskFactor]]:
        """
        Evaluate configuration and replica drift between staging and target (M5.4).
        """
        evidence_items: list[ChangeEvidence] = []
        risk_factors: list[ChangeRiskFactor] = []

        if target_environment.lower() != "production":
            return evidence_items, risk_factors

        try:
            drift = self.cross_env_service.detect_environment_drift(
                tenant_id=tenant_id,
                workload_name=workload_name,
                source_env="staging",
                target_env="production",
            )
        except Exception as e:
            logger.warning(f"Error checking environment drift: {e}")
            return evidence_items, risk_factors

        if drift and (drift.image_drift or drift.replica_drift or drift.config_drift):
            ev_id = str(uuid4())
            notes = (
                f"Observed environment drift between staging and production: "
                f"ImageDrift={drift.image_drift}, ReplicaDrift={drift.replica_drift}, "
                f"ConfigDrift={drift.config_drift}."
            )
            evidence_items.append(
                ChangeEvidence(
                    evidence_id=ev_id,
                    evidence_type="environment_drift",
                    classification=EvidenceClassification.CORRELATED,
                    source_reference="cross_environment",
                    description=notes + " (causality not asserted)",
                    confidence=0.85,
                    properties={
                        "image_drift": drift.image_drift,
                        "replica_drift": drift.replica_drift,
                        "config_drift": drift.config_drift,
                    },
                )
            )

            risk_factors.append(
                ChangeRiskFactor(
                    category="drift",
                    severity=ForecastConcernLevel.MODERATE_CONCERN,
                    summary=(
                        f"Environment drift detected between staging and production "
                        f"(Replicas: Staging={drift.source_replicas} vs Prod={drift.target_replicas})."
                    ),
                    evidence_refs=[ev_id],
                )
            )

        return evidence_items, risk_factors

    def _synthesize_risk_forecast(
        self,
        risk_factors: list[ChangeRiskFactor],
        is_topology_unknown: bool,
        is_health_stale: bool,
        is_health_unknown: bool,
        has_digest: bool,
        has_history: bool,
    ) -> tuple[ChangeRiskForecast, float]:
        """
        Deterministic, bounded concern score calculation.
        """
        if any(f.severity == ForecastConcernLevel.CRITICAL_CONCERN for f in risk_factors):
            overall_concern = ForecastConcernLevel.CRITICAL_CONCERN
        elif any(f.severity == ForecastConcernLevel.ELEVATED_CONCERN for f in risk_factors):
            overall_concern = ForecastConcernLevel.ELEVATED_CONCERN
        elif any(f.severity == ForecastConcernLevel.MODERATE_CONCERN for f in risk_factors):
            overall_concern = ForecastConcernLevel.MODERATE_CONCERN
        elif any(f.severity == ForecastConcernLevel.LOW_CONCERN for f in risk_factors):
            overall_concern = ForecastConcernLevel.LOW_CONCERN
        else:
            overall_concern = ForecastConcernLevel.INFORMATIONAL

        # Deterministic confidence deduction
        confidence = 1.0
        if is_topology_unknown:
            confidence -= 0.20
        if is_health_stale:
            confidence -= 0.15
        if is_health_unknown:
            confidence -= 0.10
        if not has_digest:
            confidence -= 0.10
        if not has_history:
            confidence -= 0.05

        confidence = max(0.10, min(1.0, round(confidence, 2)))

        summary = (
            f"Pre-change engineering intelligence evaluated {len(risk_factors)} concern factor(s). "
            f"Overall advisory concern level: {overall_concern.value} (Confidence: {confidence:.2f})."
        )

        forecast = ChangeRiskForecast(
            overall_concern=overall_concern,
            risk_factors=risk_factors,
            confidence=confidence,
            summary=summary,
        )

        return forecast, confidence

    def _synthesize_simulation_context(
        self,
        predicted_impact: PredictedImpact,
        provenance: ArtifactProvenance,
        risk_factors: list[ChangeRiskFactor],
    ) -> PreChangeSimulationContext:
        """
        Synthesize simulation preconditions and verification requirements.
        """
        warnings = [f"[{f.category.upper()}] {f.summary}" for f in risk_factors]
        verifications: list[str] = []

        if provenance.image_digest:
            verifications.append(
                f"Verify deployed container image digest matches expected '{provenance.image_digest}'"
            )

        for dep in predicted_impact.upstream_dependencies[:3]:
            verifications.append(f"Verify upstream dependency '{dep}' connectivity and health")

        verifications.append("Verify workload pod readiness and zero restart surge")

        return PreChangeSimulationContext(
            predicted_blast_radius=predicted_impact.blast_radius_classification.value,
            precondition_warnings=warnings,
            required_post_verifications=verifications,
            provenance_verified=(provenance.provenance_tier == ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED),
        )
