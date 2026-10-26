from __future__ import annotations

from jarvis.domain.actions import (
    ActionType,
    CANONICAL_PROTECTED_SERVICES,
    DeploymentAction,
    HostRollbackAction,
    HostServiceAction,
    RollbackAction,
)
from jarvis.domain.dependency_safety import (
    CriticalityClassification,
    DependencyHealthStatus,
    DependencySafetyContext,
)
from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.intent import IntentSchema
from jarvis.domain.pre_change import (
    PreChangeAssessment,
    ProvenanceTier,
)
from jarvis.domain.risk import (
    PlanRiskAssessment,
    RiskAssessment,
    RiskLevel,
    StepRisk,
)


class RiskEngine:
    """
    Deterministic risk assessment engine for M1.

    The engine evaluates both:
    1. User intent before planning.
    2. The resulting action plan after planning (optionally enriched with DependencySafetyContext
       and/or PreChangeAssessment advisory engineering intelligence).

    It does not execute actions and does not grant authorization.
    """

    def assess_intent(self, intent: IntentSchema) -> RiskAssessment:
        """
        Stage 1: assess risk from the user's requested intent.
        """

        if intent.environment == "production":
            return RiskAssessment(
                level=RiskLevel.HIGH,
                reasons=[
                    "Production is a high-impact environment."
                ],
                requires_approval=True,
                block=False,
                autonomous_execution_allowed=False,
            )

        if intent.environment == "staging":
            return RiskAssessment(
                level=RiskLevel.MEDIUM,
                reasons=[
                    "Staging deployment can affect shared workloads."
                ],
                requires_approval=False,
                block=False,
                autonomous_execution_allowed=True,
            )

        return RiskAssessment(
            level=RiskLevel.LOW,
            reasons=[
                "Development deployment has limited operational impact."
            ],
            requires_approval=False,
            block=False,
            autonomous_execution_allowed=True,
        )

    def assess_host_action(
        self,
        action: HostServiceAction | HostRollbackAction,
        *,
        environment: str | None = None,
        prior_state_recorded: bool = False,
        resolved_host: Any | None = None,
        host_resolver: Any | None = None,
    ) -> RiskAssessment:
        """
        Deterministic operational risk assessment for host service management (M10.1B, M10.1C).

        Policy:
        - STATUS: LOW risk, read-only, no rollback required.
        - Protected services:
          - Mutation (START/STOP/RESTART/ROLLBACK) is CRITICAL risk and BLOCKED immediately.
          - STATUS inspection is LOW risk and permitted.
        - Environment baseline:
          - Authoritative host inventory resolution via resolved_host or host_resolver
            takes strict precedence over caller-supplied environment claims.
          - production: HIGH baseline, requires approval.
          - staging: MEDIUM baseline.
          - development: LOW baseline.
          - unknown / None: HIGH baseline, requires approval (conservative, never defaults to dev).
        - STOP: One risk level above applicable baseline, capped at CRITICAL.
        - START / RESTART: Uses applicable environment baseline.
        - Rollback feasibility:
          - STOP: feasible if prior state evidence is recorded.
          - START: feasible if prior state evidence is recorded.
          - RESTART: not automatically reversible.
          - STATUS: no rollback required.
        """
        reasons: list[str] = []

        # 1. Canonical Protected Services check
        if action.service_name in CANONICAL_PROTECTED_SERVICES:
            if action.action_type == ActionType.HOST_SERVICE_STATUS:
                reasons.append(
                    f"Read-only status inspection of protected service '{action.service_name}' is permitted."
                )
                return RiskAssessment(
                    level=RiskLevel.LOW,
                    reasons=reasons,
                    requires_approval=False,
                    block=False,
                    autonomous_execution_allowed=True,
                    rollback_feasible=False,
                )
            else:
                reasons.append(
                    f"Target service '{action.service_name}' is a protected system service; "
                    "mutation is blocked to prevent host failure or lockout."
                )
                return RiskAssessment(
                    level=RiskLevel.CRITICAL,
                    reasons=reasons,
                    requires_approval=True,
                    block=True,
                    autonomous_execution_allowed=False,
                    rollback_feasible=False,
                )

        # 2. Authoritative Environment Resolution (M10.1C)
        effective_env: str | None = None
        if resolved_host is not None:
            # Check stale inventory
            if hasattr(resolved_host, "is_stale") and resolved_host.is_stale():
                effective_env = None
                reasons.append(
                    f"Host inventory record for '{getattr(resolved_host, 'host_id', 'unknown')}' is stale; "
                    "environment treated as unverified."
                )
            else:
                auth_env = getattr(resolved_host, "environment", None)
                if auth_env:
                    effective_env = auth_env
                    reasons.append(
                        f"Resolved authoritative environment '{auth_env}' from host inventory."
                    )
                    # Check caller mismatch
                    if environment and environment.strip().lower() != auth_env.strip().lower():
                        reasons.append(
                            f"Caller-asserted environment '{environment}' contradicts authoritative "
                            f"inventory environment '{auth_env}'; authoritative environment enforced."
                        )
        elif host_resolver is not None:
            try:
                from jarvis.host.resolver import HostResolutionRequest
                res = host_resolver.resolve(
                    HostResolutionRequest(
                        tenant_id=action.tenant_id,
                        host_id=action.host_id,
                        expected_environment=environment,
                    )
                )
                effective_env = res.authoritative_environment
                reasons.append(
                    f"Resolved authoritative environment '{effective_env}' via host resolver ({res.matched_rule})."
                )
            except Exception as exc:
                effective_env = None
                reasons.append(
                    f"Authoritative host resolution failed ({type(exc).__name__}: {str(exc)}); "
                    "falling back to conservative unknown environment policy."
                )
        else:
            effective_env = environment

        # 3. STATUS query (non-protected service)
        if action.action_type == ActionType.HOST_SERVICE_STATUS:
            reasons.append(
                "Host service status query is read-only with no infrastructure mutation."
            )
            if effective_env is None or effective_env.lower() not in {"production", "staging", "development"}:
                reasons.append("Target environment is unverified or unknown.")
            return RiskAssessment(
                level=RiskLevel.LOW,
                reasons=reasons,
                requires_approval=False,
                block=False,
                autonomous_execution_allowed=True,
                rollback_feasible=False,
            )

        # 4. Environment baseline for mutating actions
        env_norm = effective_env.strip().lower() if effective_env else None
        if env_norm == "production":
            baseline_level = RiskLevel.HIGH
            requires_approval = True
            reasons.append("Production host service mutation is a high-impact operation.")
        elif env_norm == "staging":
            baseline_level = RiskLevel.MEDIUM
            requires_approval = False
            reasons.append("Staging host service mutation can affect shared services.")
        elif env_norm == "development":
            baseline_level = RiskLevel.LOW
            requires_approval = False
            reasons.append("Development host service mutation has limited operational impact.")
        else:
            # Missing authoritative environment: conservative deterministic policy
            baseline_level = RiskLevel.HIGH
            requires_approval = True
            reasons.append(
                "Host environment is unknown or unverified; authoritative host inventory is required. "
                "Treating as high-impact environment for safety."
            )

        # 4. Action-specific escalation
        if action.action_type == ActionType.HOST_SERVICE_STOP:
            # STOP is one risk level above baseline, capped at CRITICAL
            if baseline_level == RiskLevel.LOW:
                final_level = RiskLevel.MEDIUM
            elif baseline_level == RiskLevel.MEDIUM:
                final_level = RiskLevel.HIGH
                requires_approval = True
            else:
                final_level = RiskLevel.CRITICAL
                requires_approval = True
            reasons.append(
                "Service STOP carries elevated service disruption risk "
                "(one risk level above environment baseline)."
            )
        elif action.action_type in {ActionType.HOST_SERVICE_START, ActionType.HOST_SERVICE_RESTART}:
            final_level = baseline_level
            reasons.append(
                f"Host service {action.action_type.split('.')[-1].upper()} evaluated at "
                f"{env_norm or 'unknown'} environment baseline."
            )
        elif action.action_type == ActionType.HOST_SERVICE_ROLLBACK:
            final_level = baseline_level
            reasons.append(
                f"Host service rollback evaluated at {env_norm or 'unknown'} environment baseline."
            )
        else:
            final_level = baseline_level

        # 5. Rollback feasibility evaluation
        if action.action_type == ActionType.HOST_SERVICE_STOP:
            if prior_state_recorded:
                rollback_feasible = True
                reasons.append(
                    "STOP is compensatable by START because prior service active state is recorded."
                )
            else:
                rollback_feasible = False
                reasons.append(
                    "STOP rollback feasibility is conditional on prior-state evidence; prior state is unrecorded."
                )
        elif action.action_type == ActionType.HOST_SERVICE_START:
            if prior_state_recorded:
                rollback_feasible = True
                reasons.append(
                    "START is compensatable by STOP because service was previously verified inactive."
                )
            else:
                rollback_feasible = False
                reasons.append(
                    "START rollback feasibility is conditional on prior-state evidence; prior state is unrecorded."
                )
        elif action.action_type == ActionType.HOST_SERVICE_RESTART:
            rollback_feasible = False
            reasons.append(
                "RESTART operation is not automatically reversible (restarting drops transient state and cannot be undone by simple restart)."
            )
        else:
            rollback_feasible = False
            reasons.append("No automated rollback available for this action type.")

        autonomous_allowed = (not requires_approval) and (final_level in {RiskLevel.LOW, RiskLevel.MEDIUM})

        return RiskAssessment(
            level=final_level,
            reasons=reasons,
            requires_approval=requires_approval,
            block=False,
            autonomous_execution_allowed=autonomous_allowed,
            rollback_feasible=rollback_feasible,
        )

    @staticmethod
    def _plan_matches_intent(
        intent: IntentSchema,
        actions: list[DeploymentAction],
    ) -> bool:
        if len(actions) != 1:
            return False

        action = actions[0]

        return (
            intent.action == "deploy"
            and intent.environment == action.namespace
            and intent.service == action.workload_name
            and intent.version == action.image_tag
            and (intent.replicas or 1) == action.replicas
        )

    def assess_plan(
        self,
        intent: IntentSchema,
        actions: list[DeploymentAction],
        *,
        dependency_context: DependencySafetyContext | None = None,
        pre_change_assessment: PreChangeAssessment | None = None,
        pre_change_context: PreChangeAssessment | None = None,
    ) -> PlanRiskAssessment:
        """
        Stage 2: assess risk from the complete planned actions.
        Optionally evaluates deterministic engineering dependency safety context (M5.3)
        and/or PreChangeAssessment advisory engineering intelligence (M5.5).
        """

        if not actions:
            raise ValueError("Cannot assess an empty action plan.")

        pca = pre_change_assessment or pre_change_context

        reasons: list[str] = []
        per_step_risk: list[StepRisk] = []
        highest_risk = RiskLevel.LOW

        for action in actions:
            if action.namespace == "production":
                step_risk = RiskLevel.CRITICAL
                step_reasons = [
                    "Plan targets the production namespace."
                ]

            elif action.replicas >= 10:
                step_risk = RiskLevel.MEDIUM
                step_reasons = [
                    "Plan requests ten or more replicas."
                ]

            else:
                step_risk = RiskLevel.LOW
                step_reasons = [
                    f"Plan targets namespace '{action.namespace}'."
                ]

            # Deterministic dependency safety evaluation (M5.3)
            if dependency_context is not None:
                # 1. Unhealthy Critical Upstream Dependency
                if (
                    dependency_context.upstream_health_status == DependencyHealthStatus.UNHEALTHY
                    or dependency_context.critical_dependency_health == DependencyHealthStatus.UNHEALTHY
                ):
                    step_reasons.append(
                        "Critical upstream dependency is UNHEALTHY; action execution risks compounding failure."
                    )
                    if step_risk in (RiskLevel.LOW, RiskLevel.MEDIUM):
                        step_risk = RiskLevel.HIGH

                # 2. Large Blast Radius (CLUSTER or MULTI_CLUSTER)
                if dependency_context.blast_radius_classification in (
                    BlastRadiusClassification.CLUSTER,
                    BlastRadiusClassification.MULTI_CLUSTER,
                ):
                    step_reasons.append(
                        f"Plan has wide dependency blast radius: classification '{dependency_context.blast_radius_classification.value}'."
                    )
                    if step_risk in (RiskLevel.LOW, RiskLevel.MEDIUM):
                        step_risk = RiskLevel.HIGH

                # 3. Degraded Downstream Dependent
                if dependency_context.downstream_health_status in (
                    DependencyHealthStatus.DEGRADED,
                    DependencyHealthStatus.UNHEALTHY,
                ):
                    step_reasons.append(
                        "Downstream dependent service is currently degraded."
                    )
                    if step_risk == RiskLevel.LOW:
                        step_risk = RiskLevel.MEDIUM

                # 4. Stale or Unknown Telemetry
                if dependency_context.is_unknown:
                    step_reasons.append(
                        "Dependency topology is unknown; impact cannot be deterministically verified."
                    )
                elif dependency_context.is_stale:
                    step_reasons.append(
                        "Dependency telemetry is stale; manual verification recommended."
                    )

            # Deterministic Pre-Change Engineering Intelligence evaluation (M5.5)
            if pca is not None:
                # 1. Cryptographic Artifact Provenance (OBSERVED facts)
                prov = pca.artifact_provenance
                if prov.provenance_tier == ProvenanceTier.DIGEST_DIVERGENCE or prov.is_divergent:
                    step_reasons.append(
                        "Cryptographic digest divergence detected (tag collision): target container image differs from upstream verified build."
                    )
                    if step_risk in (RiskLevel.LOW, RiskLevel.MEDIUM):
                        step_risk = RiskLevel.HIGH
                elif prov.provenance_tier == ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED:
                    step_reasons.append(
                        f"Immutable container image digest verified against upstream '{prov.upstream_environment or 'lineage'}': {prov.image_digest}."
                    )
                elif prov.provenance_tier == ProvenanceTier.MUTABLE_TAG_MATCH:
                    step_reasons.append(
                        "Target image uses mutable tag without cryptographic digest verification."
                    )
                elif prov.provenance_tier == ProvenanceTier.UNVERIFIED_ARTIFACT:
                    step_reasons.append(
                        "Container image artifact is unverified; missing cryptographic digest or upstream promotion lineage."
                    )

                # 2. Dependency Safety from PreChangeAssessment (if dependency_context was not provided)
                if dependency_context is None:
                    impact = pca.predicted_impact
                    if impact.unhealthy_dependencies_count > 0:
                        step_reasons.append(
                            f"Critical upstream dependency is UNHEALTHY ({impact.unhealthy_dependencies_count} unhealthy); action execution risks compounding failure."
                        )
                        if step_risk in (RiskLevel.LOW, RiskLevel.MEDIUM):
                            step_risk = RiskLevel.HIGH

                    if impact.blast_radius_classification in (
                        BlastRadiusClassification.CLUSTER,
                        BlastRadiusClassification.MULTI_CLUSTER,
                    ):
                        step_reasons.append(
                            f"Plan has wide dependency blast radius: classification '{impact.blast_radius_classification.value}'."
                        )
                        if step_risk in (RiskLevel.LOW, RiskLevel.MEDIUM):
                            step_risk = RiskLevel.HIGH

                    if impact.degraded_dependents_count > 0:
                        step_reasons.append(
                            f"Downstream dependent service is currently degraded ({impact.degraded_dependents_count} degraded)."
                        )
                        if step_risk == RiskLevel.LOW:
                            step_risk = RiskLevel.MEDIUM

                # 3. Workload Health & Stability Findings (OBSERVED facts)
                has_active_crashloop = any(
                    "crash" in f.category.lower() or "crash" in f.summary.lower()
                    for f in pca.risk_forecast.risk_factors
                )
                if has_active_crashloop:
                    step_reasons.append(
                        "Target workload currently has active crash-looping pods; deploying carries compounding stability risk."
                    )
                    if step_risk == RiskLevel.LOW:
                        step_risk = RiskLevel.MEDIUM

                has_resource_pressure = any(
                    "resource" in f.category.lower() or "oom" in f.summary.lower() or "pressure" in f.summary.lower()
                    for f in pca.risk_forecast.risk_factors
                )
                if has_resource_pressure:
                    step_reasons.append(
                        "Target workload or cluster node is under elevated resource pressure (OOM / memory / CPU)."
                    )
                    if step_risk == RiskLevel.LOW:
                        step_risk = RiskLevel.MEDIUM

                # 4. Cross-Environment Drift (CORRELATED/INFERRED)
                has_env_drift = any(
                    "drift" in f.category.lower() or "drift" in f.summary.lower()
                    for f in pca.risk_forecast.risk_factors
                )
                if has_env_drift:
                    step_reasons.append(
                        "Cross-environment configuration drift detected between source and target environments."
                    )
                    if step_risk == RiskLevel.LOW:
                        step_risk = RiskLevel.MEDIUM

                # 5. Historical Incident Recurrence (INFERRED / Advisory)
                for pattern in pca.historical_patterns:
                    if pattern.recurrence_indicator or pattern.similarity_score >= 0.8:
                        step_reasons.append(
                            f"Advisory historical recurrence: similar incident '{pattern.incident_id or pattern.pattern_id}' "
                            f"(similarity {pattern.similarity_score:.2f}, outcome: {pattern.previous_outcome or 'unknown'})."
                        )
                        # Advisory recurrence with past rollback/failure escalates LOW to MEDIUM (never independently to HIGH/CRITICAL)
                        if (
                            step_risk == RiskLevel.LOW
                            and pattern.previous_outcome in ("rolled_back", "failed")
                            and pattern.similarity_score >= 0.85
                        ):
                            step_risk = RiskLevel.MEDIUM

                # 6. UNKNOWN & STALE Epistemic Safety
                if pca.is_unknown or pca.predicted_impact.blast_radius_classification == BlastRadiusClassification.UNKNOWN:
                    step_reasons.append(
                        "Pre-change topology or telemetry is unknown; blast radius cannot be deterministically verified."
                    )
                if pca.is_stale:
                    step_reasons.append(
                        "Pre-change health telemetry is stale; manual verification recommended."
                    )

            per_step_risk.append(
                StepRisk(
                    action_id=action.action_id,
                    risk_level=step_risk,
                    reasons=step_reasons,
                )
            )

            reasons.extend(step_reasons)

            if step_risk == RiskLevel.CRITICAL:
                highest_risk = RiskLevel.CRITICAL
            elif step_risk == RiskLevel.HIGH and highest_risk != RiskLevel.CRITICAL:
                highest_risk = RiskLevel.HIGH
            elif (
                step_risk == RiskLevel.MEDIUM
                and highest_risk == RiskLevel.LOW
            ):
                highest_risk = RiskLevel.MEDIUM

        requires_approval = highest_risk in {
            RiskLevel.HIGH,
            RiskLevel.CRITICAL,
        }

        approval_reason = None
        if requires_approval:
            has_digest_div = (
                pca is not None
                and (
                    pca.artifact_provenance.provenance_tier == ProvenanceTier.DIGEST_DIVERGENCE
                    or pca.artifact_provenance.is_divergent
                )
            )
            has_dep_risk = (
                (
                    dependency_context is not None
                    and (
                        dependency_context.upstream_health_status == DependencyHealthStatus.UNHEALTHY
                        or dependency_context.critical_dependency_health == DependencyHealthStatus.UNHEALTHY
                        or dependency_context.blast_radius_classification in (
                            BlastRadiusClassification.CLUSTER,
                            BlastRadiusClassification.MULTI_CLUSTER,
                        )
                    )
                )
                or (
                    pca is not None
                    and (
                        pca.predicted_impact.unhealthy_dependencies_count > 0
                        or pca.predicted_impact.blast_radius_classification in (
                            BlastRadiusClassification.CLUSTER,
                            BlastRadiusClassification.MULTI_CLUSTER,
                        )
                    )
                )
            )
            if has_digest_div:
                approval_reason = "Plan contains a cryptographic digest divergence (tag collision) or high-impact risk."
            elif has_dep_risk:
                approval_reason = "Plan contains a high-impact action or critical dependency risk."
            else:
                approval_reason = "Plan contains a high-impact action."

        rollback_plan = [
            RollbackAction(
                action_id=f"{action.action_id}-rollback",
                action_type="kubernetes.rollback_workload",
                tenant_id=action.tenant_id,
                task_id=action.task_id,
                schema_version="1.0",
                idempotency_key=f"{action.task_id}:{action.action_id}:rollback",
                cluster=action.cluster,
                namespace=action.namespace,
                workload_name=action.workload_name,
                source_action_id=action.action_id,
                rollback_state_ref=(
                    f"{action.task_id}:{action.action_id}:rollback-state"
                ),
            )
            for action in actions
        ]

        if highest_risk == RiskLevel.CRITICAL:
            agg_blast = "production"
        elif dependency_context is not None:
            if dependency_context.blast_radius_classification == BlastRadiusClassification.MULTI_CLUSTER:
                agg_blast = "multi_cluster"
            elif dependency_context.blast_radius_classification == BlastRadiusClassification.CLUSTER:
                agg_blast = "cluster_wide"
            elif dependency_context.blast_radius_classification == BlastRadiusClassification.NAMESPACE:
                agg_blast = "namespace"
            elif len(actions) > 1:
                agg_blast = "multiple_workloads"
            else:
                agg_blast = "single_workload"
        elif pca is not None:
            b_class = pca.predicted_impact.blast_radius_classification
            if b_class == BlastRadiusClassification.MULTI_CLUSTER:
                agg_blast = "multi_cluster"
            elif b_class == BlastRadiusClassification.CLUSTER:
                agg_blast = "cluster_wide"
            elif b_class == BlastRadiusClassification.NAMESPACE:
                agg_blast = "namespace"
            elif b_class == BlastRadiusClassification.UNKNOWN:
                agg_blast = "unknown_scope"
            elif len(actions) > 1:
                agg_blast = "multiple_workloads"
            else:
                agg_blast = "single_workload"
        else:
            agg_blast = (
                "multiple_workloads"
                if len(actions) > 1
                else "single_workload"
            )

        return PlanRiskAssessment(
            overall_risk_level=highest_risk,
            per_step_risk=per_step_risk,
            requires_approval=requires_approval,
            approval_reason=approval_reason,
            plan_matches_intent=self._plan_matches_intent(intent, actions),
            rollback_feasible=True,
            rollback_plan=rollback_plan,
            aggregate_blast_radius=agg_blast,
        )