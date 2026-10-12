"""
M5 Phase 4 — Cross-Environment Change Impact & Engineering Reasoning Service.

Provides deterministic analysis for:
1. Change Lineage: Tracking sequential artifact promotion across DEV -> STAGING -> PROD
2. Temporal & Structural Correlation: Correlating upstream changes with downstream observations
3. Cross-Environment Impact: Determining related resources in production when an upstream change occurs
4. Environment Drift: Classifying image, replica, and configuration divergence between environments
5. Advisory Impact Forecasting: Pre-promotion risk and dependency intelligence

CRITICAL INVARIANTS:
1. DETERMINISTIC FACTS FIRST: Inferences explicitly separated from observed facts.
2. CORRELATION != CAUSATION: Never assert causality from temporal correlations.
3. ADVISORY ONLY: Never executes, approves, promotes, or mutates any infrastructure.
4. TENANT ISOLATION: All database queries and traversals strictly scoped to tenant_id.
5. SECRET SCRUBBING: Redacts credentials, tokens, passwords, and private keys.
6. UNKNOWN != HEALTHY: Missing environment telemetry is explicitly marked UNKNOWN or STALE.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from jarvis.domain.cross_environment import (
    ChangeLineage,
    CrossEnvironmentContext,
    CrossEnvironmentCorrelation,
    CrossEnvironmentImpactForecast,
    DriftClassification,
    EnvironmentDrift,
    EnvironmentType,
    EvidenceClassification,
    LineageEvidence,
    LineageRelationType,
)
from jarvis.domain.graph import (
    BlastRadiusClassification,
    ChangeKind,
    ChangeRecord,
    ConfidenceLevel,
    ContextNode,
    NodeType,
    validate_image_digest,
)
from jarvis.graph.impact import BlastRadiusAnalyzer
from jarvis.graph.repository import PostgresContextGraphRepository
from jarvis.graph.topology import TopologyTraversal
from jarvis.health.repository import HealthIntelligenceRepository

logger = logging.getLogger("jarvis.graph.cross_environment")

# Known environment progression tiers
ENV_ORDER = {
    "dev": 0,
    "development": 0,
    "stage": 1,
    "staging": 1,
    "prod": 2,
    "production": 2,
}


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _scrub_text(text: str | None) -> str:
    if not text:
        return ""
    sensitive_words = ["password", "secret", "token", "private_key", "bearer", "api_key"]
    lower = text.lower()
    for word in sensitive_words:
        if word in lower:
            return "[REDACTED]"
    return text


class CrossEnvironmentIntelligenceService:
    """
    Deterministic cross-environment intelligence engine.
    Analyzes change lineage, cross-environment blast radius, and drift.
    """

    DEFAULT_CORRELATION_WINDOW_SECONDS = 86400.0  # 24 hours
    FRESHNESS_THRESHOLD_SECONDS = 900.0            # 15 minutes

    def __init__(
        self,
        graph_repo: PostgresContextGraphRepository | None = None,
        health_repo: HealthIntelligenceRepository | None = None,
        traversal: TopologyTraversal | None = None,
        blast_analyzer: BlastRadiusAnalyzer | None = None,
    ) -> None:
        self.graph_repo = graph_repo or PostgresContextGraphRepository()
        self.health_repo = health_repo or HealthIntelligenceRepository()
        self.traversal = traversal or TopologyTraversal(self.graph_repo)
        self.blast_analyzer = blast_analyzer or BlastRadiusAnalyzer(self.graph_repo, self.traversal)

    # -----------------------------------------------------------------------
    # 1. Change Lineage Detection
    # -----------------------------------------------------------------------

    def detect_lineage(
        self,
        tenant_id: str,
        workload_name: str,
        since: datetime | None = None,
    ) -> list[ChangeLineage]:
        """
        Deterministically detect artifact and change progression across environments.
        Identifies promotion evidence when a matching artifact or version is deployed
        sequentially across development -> staging -> production.
        """
        changes = self.graph_repo.list_changes(
            tenant_id=tenant_id,
            workload_name=workload_name,
            since=since,
            limit=100,
        )

        if not changes:
            return []

        # Sort changes chronologically with deterministic env rank tie-breaker
        sorted_changes = sorted(
            changes,
            key=lambda c: (
                _ensure_utc(c.changed_at) or datetime.min.replace(tzinfo=timezone.utc),
                ENV_ORDER.get((c.environment or "").lower(), 0),
            ),
        )

        lineages: list[ChangeLineage] = []

        # Compare pairs across different environments
        for i in range(len(sorted_changes)):
            c_source = sorted_changes[i]
            env_src = (c_source.environment or "").lower()
            if not env_src:
                continue

            for j in range(i + 1, len(sorted_changes)):
                c_target = sorted_changes[j]
                env_tgt = (c_target.environment or "").lower()
                if not env_tgt or env_src == env_tgt:
                    continue

                # Check if this follows valid upstream -> downstream direction
                rank_src = ENV_ORDER.get(env_src, -1)
                rank_tgt = ENV_ORDER.get(env_tgt, -1)

                # Only evaluate forward progression or unmapped transitions
                if rank_src >= 0 and rank_tgt >= 0 and rank_src >= rank_tgt:
                    continue

                lineage = self._evaluate_lineage_pair(tenant_id, workload_name, c_source, c_target)
                if lineage is not None:
                    lineages.append(lineage)

        return lineages

    def _evaluate_lineage_pair(
        self,
        tenant_id: str,
        workload_name: str,
        source: ChangeRecord,
        target: ChangeRecord,
    ) -> ChangeLineage | None:
        """
        Evaluate relationship and build concrete evidence for two changes.

        Evidence Hierarchy:
        1. Same image digest + forward chronological order = strongest artifact identity (0.90)
        2. Same image digest + matching pipeline correlation = strongest promotion evidence (0.98)
        3. Same version tag without digest = weaker mutable promotion evidence (0.70 - 0.85)
        4. Divergent image digest = explicit artifact divergence (0.95 confidence DRIFTED_VERSION)
        5. Workload without version or digest = correlated artifact only (0.40)
        """
        t_src = _ensure_utc(source.changed_at)
        t_tgt = _ensure_utc(target.changed_at)
        delta_s = (t_tgt - t_src).total_seconds() if t_src and t_tgt else None

        evidence_items: list[LineageEvidence] = []
        is_promotion = False
        rel_type = LineageRelationType.UNKNOWN
        confidence = 0.5

        # 1. Temporal sequence evidence
        if delta_s is not None and delta_s >= 0:
            evidence_items.append(
                LineageEvidence(
                    evidence_type="temporal_sequence",
                    classification=EvidenceClassification.OBSERVED,
                    description=f"Source change in '{source.environment}' occurred {int(delta_s)}s prior to target change in '{target.environment}'.",
                    observed_at=t_tgt,
                    source_change_id=source.change_id,
                    target_change_id=target.change_id,
                )
            )

        # 2. Extract versions and digests
        src_ver = self._extract_version(source)
        tgt_ver = self._extract_version(target)
        src_digest = self._extract_digest(source)
        tgt_digest = self._extract_digest(target)

        # 3. Correlation / Pipeline ID check
        has_matching_correlation = False
        if source.correlation_id and target.correlation_id and source.correlation_id == target.correlation_id:
            has_matching_correlation = True
            evidence_items.append(
                LineageEvidence(
                    evidence_type="pipeline_correlation_id",
                    classification=EvidenceClassification.OBSERVED,
                    description=f"Matching pipeline correlation ID '{source.correlation_id}' links both deployment operations.",
                    observed_at=t_tgt,
                    source_change_id=source.change_id,
                    target_change_id=target.change_id,
                )
            )

        # 4. Artifact & Digest Provenance Evaluation
        if src_digest and tgt_digest:
            if src_digest == tgt_digest:
                # Authoritative cryptographic artifact match
                evidence_items.append(
                    LineageEvidence(
                        evidence_type="matching_image_digest",
                        classification=EvidenceClassification.OBSERVED,
                        description=f"Identical cryptographic image digest '{src_digest}' verified across environments.",
                        observed_at=t_tgt,
                        source_change_id=source.change_id,
                        target_change_id=target.change_id,
                        properties={"image_digest": src_digest},
                    )
                )
                if src_ver and tgt_ver and src_ver == tgt_ver:
                    evidence_items.append(
                        LineageEvidence(
                            evidence_type="matching_image_tag",
                            classification=EvidenceClassification.OBSERVED,
                            description=f"Identical artifact version tag '{src_ver}' verified in both environments.",
                            observed_at=t_tgt,
                            source_change_id=source.change_id,
                            target_change_id=target.change_id,
                        )
                    )

                if delta_s is not None and delta_s >= 0:
                    rel_type = LineageRelationType.PROMOTION
                    is_promotion = True
                    confidence = 0.98 if has_matching_correlation else 0.90
                    notes = (
                        f"Verified cryptographic artifact promotion: '{workload_name}' ({src_digest}) was deployed to "
                        f"'{source.environment}' then promoted to '{target.environment}'."
                        + (" (Matching pipeline correlation confirmed)" if has_matching_correlation else "")
                    )
                else:
                    rel_type = LineageRelationType.CORRELATED_ARTIFACT
                    is_promotion = False
                    confidence = 0.70
                    notes = f"Identical cryptographic artifact '{src_digest}' observed in both environments without forward temporal sequence."
            else:
                # Divergent digests: NOT promotion even if version tags match
                evidence_items.append(
                    LineageEvidence(
                        evidence_type="digest_divergence",
                        classification=EvidenceClassification.OBSERVED,
                        description=f"Cryptographic image digest mismatch: source has '{src_digest}', target has '{tgt_digest}'.",
                        observed_at=t_tgt,
                        source_change_id=source.change_id,
                        target_change_id=target.change_id,
                        properties={
                            "source_digest": src_digest,
                            "target_digest": tgt_digest,
                            "source_version": src_ver,
                            "target_version": tgt_ver,
                        },
                    )
                )
                rel_type = LineageRelationType.DRIFTED_VERSION
                is_promotion = False
                confidence = 0.95
                if src_ver and tgt_ver and src_ver == tgt_ver:
                    notes = (
                        f"Divergent immutable artifact identity: '{source.environment}' ({src_digest}) != "
                        f"'{target.environment}' ({tgt_digest}) despite common tag '{src_ver}'."
                    )
                else:
                    notes = (
                        f"Divergent immutable artifact identity: '{source.environment}' ({src_digest}) != "
                        f"'{target.environment}' ({tgt_digest})."
                    )
        elif src_ver and tgt_ver and src_ver == tgt_ver:
            # Fallback to tag-based matching when digests are not available (historical / legacy)
            evidence_items.append(
                LineageEvidence(
                    evidence_type="matching_image_tag",
                    classification=EvidenceClassification.OBSERVED,
                    description=f"Identical artifact version tag '{src_ver}' verified in both environments (unverified digest).",
                    observed_at=t_tgt,
                    source_change_id=source.change_id,
                    target_change_id=target.change_id,
                )
            )
            if delta_s is not None and delta_s >= 0:
                rel_type = LineageRelationType.PROMOTION
                is_promotion = True
                confidence = 0.85 if has_matching_correlation else 0.70
                notes = (
                    f"Verified artifact promotion via tag: '{workload_name}' ({src_ver}) was deployed to "
                    f"'{source.environment}' then promoted to '{target.environment}' (mutable tag without cryptographic digest)."
                )
            else:
                rel_type = LineageRelationType.CORRELATED_ARTIFACT
                is_promotion = False
                confidence = 0.50
                notes = f"Matching artifact version '{src_ver}' observed without forward temporal sequence."
        elif src_ver and tgt_ver and src_ver != tgt_ver:
            evidence_items.append(
                LineageEvidence(
                    evidence_type="version_divergence",
                    classification=EvidenceClassification.OBSERVED,
                    description=f"Source version '{src_ver}' differs from target version '{tgt_ver}'.",
                    observed_at=t_tgt,
                    source_change_id=source.change_id,
                    target_change_id=target.change_id,
                )
            )
            rel_type = LineageRelationType.DRIFTED_VERSION
            is_promotion = False
            confidence = 0.70
            notes = (
                f"Divergent versions across environments: '{source.environment}' has '{src_ver}', "
                f"whereas '{target.environment}' has '{tgt_ver}'."
            )
        else:
            rel_type = LineageRelationType.CORRELATED_ARTIFACT
            is_promotion = False
            confidence = 0.40
            notes = "Workload deployment observed in multiple environments without explicit version or digest confirmation."

        return ChangeLineage(
            tenant_id=tenant_id,
            workload_name=workload_name,
            source_environment=source.environment or "unknown",
            target_environment=target.environment or "unknown",
            source_change_id=source.change_id,
            target_change_id=target.change_id,
            source_cluster=source.cluster_id,
            target_cluster=target.cluster_id,
            source_version=src_ver,
            target_version=tgt_ver,
            source_digest=src_digest,
            target_digest=tgt_digest,
            relationship_type=rel_type,
            temporal_delta_seconds=delta_s,
            confidence=confidence,
            is_promotion=is_promotion,
            evidence=evidence_items,
            lineage_notes=notes,
        )

    @staticmethod
    def _extract_digest(change: ChangeRecord) -> str | None:
        """Extract cryptographic image digest if present in change record."""
        if change.image_digest:
            return change.image_digest
        if change.metadata:
            for k in ("image_digest", "digest", "container_digest"):
                v = change.metadata.get(k)
                if v and isinstance(v, str):
                    try:
                        return validate_image_digest(v)
                    except ValueError:
                        pass
        if change.new_value and "@sha256:" in change.new_value:
            parts = change.new_value.split("@")
            if len(parts) == 2:
                try:
                    return validate_image_digest(parts[1].strip())
                except ValueError:
                    pass
        return None

    @staticmethod
    def _extract_version(change: ChangeRecord) -> str | None:
        """Extract version or image tag from change metadata or values."""
        if change.metadata:
            for k in ("image_tag", "version", "image", "image_version", "tag"):
                v = change.metadata.get(k)
                if v and isinstance(v, str):
                    return v
        if change.new_value:
            val = change.new_value.strip()
            # Strip digest if embedded in new_value (e.g. repo:tag@sha256:...)
            if "@" in val:
                val = val.split("@")[0]
            if ":" in val:
                return val.split(":")[-1]
            if not any(kw in val.lower() for kw in ("replica", "config")):
                return val
        return None

    # -----------------------------------------------------------------------
    # 2. Temporal & Structural Cross-Environment Correlation
    # -----------------------------------------------------------------------

    def correlate_cross_environment_events(
        self,
        tenant_id: str,
        observation_id: str,
        observation_type: str,
        observation_time: datetime,
        target_workload: str,
        target_environment: str = "production",
        time_window_seconds: float = DEFAULT_CORRELATION_WINDOW_SECONDS,
    ) -> list[CrossEnvironmentCorrelation]:
        """
        Deterministically correlate recent upstream changes (e.g., in staging or dev)
        with a downstream observation (incident or health degradation in production).

        IMPORTANT: Evaluates TEMPORAL and STRUCTURAL correlations only.
        Never asserts causality without mathematical/forensic proof.
        """
        obs_time = _ensure_utc(observation_time) or datetime.now(timezone.utc)
        since_time = datetime.fromtimestamp(obs_time.timestamp() - time_window_seconds, tz=timezone.utc)

        all_changes = self.graph_repo.list_changes(
            tenant_id=tenant_id,
            since=since_time,
            limit=100,
        )

        correlations: list[CrossEnvironmentCorrelation] = []

        for ch in all_changes:
            ch_env = (ch.environment or "").lower()
            # Must be from a different environment than the observation
            if not ch_env or ch_env == target_environment.lower():
                continue

            ch_time = _ensure_utc(ch.changed_at)
            if not ch_time or ch_time > obs_time:
                continue

            delta_s = (obs_time - ch_time).total_seconds()
            if delta_s < 0 or delta_s > time_window_seconds:
                continue

            # Evaluate structural overlap
            shared_attrs: list[str] = []
            is_direct_workload = (ch.workload_name and ch.workload_name.lower() == target_workload.lower())
            if is_direct_workload:
                shared_attrs.append(f"workload:{target_workload}")

            src_ver = self._extract_version(ch)
            if src_ver:
                shared_attrs.append(f"version:{src_ver}")

            # Check if this change workload is a dependency of target workload
            is_dependency = False
            if not is_direct_workload and ch.workload_name:
                # Query target node in graph
                target_nodes = self.graph_repo.list_nodes(tenant_id, node_type=NodeType.WORKLOAD)
                tgt_node = next((n for n in target_nodes if n.name == target_workload and (n.environment or "").lower() == target_environment.lower()), None)
                if tgt_node:
                    upstream = self.traversal.get_upstream_dependencies(tenant_id, tgt_node.node_id, max_depth=3)
                    for u_node, _, _ in upstream:
                        if u_node.name.lower() == ch.workload_name.lower():
                            is_dependency = True
                            shared_attrs.append(f"dependency:{ch.workload_name}")
                            break

            if not is_direct_workload and not is_dependency:
                # No structural connection, skip
                continue

            # Compute evidence strength
            strength = 0.4
            if is_direct_workload:
                strength += 0.3
            if is_dependency:
                strength += 0.2
            if delta_s <= 1800.0:  # <= 30 mins
                strength += 0.2
            elif delta_s <= 7200.0:  # <= 2 hours
                strength += 0.1

            strength = min(1.0, max(0.0, strength))

            desc = (
                f"Upstream {ch.environment} change '{ch.change_kind.value}' on '{ch.workload_name}' "
                f"occurred {int(delta_s)}s prior to {target_environment} {observation_type} '{observation_id}'. "
                f"Shared attributes: {', '.join(shared_attrs) if shared_attrs else 'none'}. "
                "Temporal correlation only — causality not asserted."
            )

            correlations.append(
                CrossEnvironmentCorrelation(
                    tenant_id=tenant_id,
                    source_environment=ch.environment or "unknown",
                    target_environment=target_environment,
                    source_change_id=ch.change_id,
                    source_change_kind=ch.change_kind,
                    target_observation_id=observation_id,
                    target_observation_type=observation_type,
                    workload_name=ch.workload_name or target_workload,
                    source_version=src_ver,
                    target_version=None,
                    time_delta_seconds=delta_s,
                    evidence_classification=EvidenceClassification.CORRELATED,
                    shared_attributes=shared_attrs,
                    description=desc,
                    evidence_strength=strength,
                )
            )

        # Sort by evidence strength descending
        return sorted(correlations, key=lambda c: c.evidence_strength, reverse=True)

    # -----------------------------------------------------------------------
    # 3. Environment Drift Detection
    # -----------------------------------------------------------------------

    def detect_environment_drift(
        self,
        tenant_id: str,
        workload_name: str,
        source_env: str = "staging",
        target_env: str = "production",
    ) -> EnvironmentDrift:
        """
        Deterministically compare workload configuration, image version, and replicas
        between two environments (e.g. staging vs production).
        """
        nodes = self.graph_repo.list_nodes(tenant_id, node_type=NodeType.WORKLOAD)
        src_node = next((n for n in nodes if n.name == workload_name and (n.environment or "").lower() == source_env.lower()), None)
        tgt_node = next((n for n in nodes if n.name == workload_name and (n.environment or "").lower() == target_env.lower()), None)

        now = datetime.now(timezone.utc)

        # If either node is missing from the graph, report UNKNOWN truthfully
        if not src_node or not tgt_node:
            missing = []
            if not src_node:
                missing.append(source_env)
            if not tgt_node:
                missing.append(target_env)
            return EnvironmentDrift(
                tenant_id=tenant_id,
                workload_name=workload_name,
                source_environment=source_env,
                target_environment=target_env,
                image_drift=False,
                replica_drift=False,
                config_drift=False,
                drift_details=[f"Incomplete topology: workload '{workload_name}' not discovered in {', '.join(missing)}."],
                classification=DriftClassification.UNKNOWN,
                is_unknown=True,
                is_stale=False,
                observed_at=now,
            )

        # Check freshness
        is_stale = False
        for node in (src_node, tgt_node):
            obs = _ensure_utc(node.observed_at)
            if obs and (now - obs).total_seconds() > self.FRESHNESS_THRESHOLD_SECONDS:
                is_stale = True

        src_props = src_node.properties or {}
        tgt_props = tgt_node.properties or {}

        src_img = src_props.get("image") or src_props.get("image_tag") or src_node.labels.get("version")
        tgt_img = tgt_props.get("image") or tgt_props.get("image_tag") or tgt_node.labels.get("version")

        src_rep = src_props.get("replicas") or src_props.get("spec_replicas")
        tgt_rep = tgt_props.get("replicas") or tgt_props.get("spec_replicas")

        details: list[str] = []
        image_drift = False
        replica_drift = False
        config_drift = False

        if src_img and tgt_img and src_img != tgt_img:
            image_drift = True
            details.append(f"Image version differs: {source_env}='{src_img}' vs {target_env}='{tgt_img}'.")

        if src_rep is not None and tgt_rep is not None and src_rep != tgt_rep:
            replica_drift = True
            details.append(f"Replica count differs: {source_env}={src_rep} vs {target_env}={tgt_rep}.")

        # Check for other config differences (e.g. CPU or memory limits)
        for k in ("cpu_limit", "memory_limit", "log_level"):
            s_val = src_props.get(k)
            t_val = tgt_props.get(k)
            if s_val and t_val and s_val != t_val:
                config_drift = True
                details.append(f"Config '{k}' differs: {source_env}='{s_val}' vs {target_env}='{t_val}'.")

        # Classify drift: image drift where staging is testing newer version is EXPECTED
        if image_drift and not replica_drift and not config_drift:
            classification = DriftClassification.EXPECTED
        elif image_drift or replica_drift or config_drift:
            classification = DriftClassification.OBSERVED
        else:
            classification = DriftClassification.EXPECTED
            details.append(f"No drift observed between '{source_env}' and '{target_env}'.")

        return EnvironmentDrift(
            tenant_id=tenant_id,
            workload_name=workload_name,
            source_environment=source_env,
            target_environment=target_env,
            source_cluster=src_node.cluster_id,
            target_cluster=tgt_node.cluster_id,
            image_drift=image_drift,
            source_image=str(src_img) if src_img else None,
            target_image=str(tgt_img) if tgt_img else None,
            replica_drift=replica_drift,
            source_replicas=int(src_rep) if src_rep is not None else None,
            target_replicas=int(tgt_rep) if tgt_rep is not None else None,
            config_drift=config_drift,
            drift_details=details,
            classification=classification,
            is_stale=is_stale,
            is_unknown=False,
            observed_at=now,
        )

    # -----------------------------------------------------------------------
    # 4. Change Impact Forecast (Advisory)
    # -----------------------------------------------------------------------

    def forecast_change_impact(
        self,
        tenant_id: str,
        source_change_id: str,
        target_environment: str = "production",
    ) -> CrossEnvironmentImpactForecast:
        """
        Assemble deterministic advisory forecast for promoting an upstream change to production.
        Integrates with the M5.3 Context Graph and blast radius analyzer.

        INVARIANT: Advisory intelligence only. Never approves or executes promotions.
        """
        change = self.graph_repo.get_change(tenant_id, source_change_id)
        if not change:
            return CrossEnvironmentImpactForecast(
                tenant_id=tenant_id,
                source_change_id=source_change_id,
                source_workload="unknown",
                source_environment="unknown",
                target_environment=target_environment,
                blast_radius_classification=BlastRadiusClassification.UNKNOWN,
                confidence=0.0,
                reasoning=[f"Change record '{source_change_id}' not found."],
                is_unknown=True,
            )

        workload_name = change.workload_name or "unknown"
        src_ver = self._extract_version(change)
        src_env = change.environment or "staging"

        # Find corresponding target node in production
        nodes = self.graph_repo.list_nodes(tenant_id, node_type=NodeType.WORKLOAD)
        tgt_node = next((n for n in nodes if n.name == workload_name and (n.environment or "").lower() == target_environment.lower()), None)

        related_workloads: list[str] = []
        related_resources: list[str] = []
        blast_class = BlastRadiusClassification.UNKNOWN
        reasoning: list[str] = [
            f"Analyzing prospective promotion of '{workload_name}' ({src_ver or 'unversioned'}) from '{src_env}' to '{target_environment}'."
        ]

        if tgt_node:
            related_workloads.append(tgt_node.name)
            # Traverse dependents in production
            downstream = self.traversal.get_downstream_dependents(tenant_id, tgt_node.node_id, max_depth=5)
            for d_node, depth, _ in downstream:
                if d_node.node_type == NodeType.WORKLOAD:
                    related_workloads.append(d_node.name)
                related_resources.append(d_node.name)

            # Analyze impact
            impact = self.blast_analyzer.analyze_impact(tenant_id, tgt_node.node_id, max_depth=5)
            blast_class = impact.blast_radius_classification
            reasoning.append(
                f"Target environment dependency graph identifies {len(related_workloads)} related workload(s) "
                f"and {len(impact.affected_namespaces)} affected namespace(s) with '{blast_class.value}' blast radius."
            )
        else:
            reasoning.append(
                f"Target workload '{workload_name}' not currently present in '{target_environment}' topology graph."
            )

        # Check source workload health in source environment
        source_health = "UNKNOWN"
        if change.workload_name:
            scores = self.health_repo.get_workload_scores(
                tenant_id=tenant_id,
                workload_name=change.workload_name,
                namespace=change.namespace,
                limit=1,
            )
            if scores:
                s_score = scores[0].get("score") or scores[0].get("composite_score")
                if s_score is None:
                    s_score = 0.0
                source_health = "HEALTHY" if s_score >= 0.8 else "DEGRADED" if s_score >= 0.5 else "UNHEALTHY"
                reasoning.append(f"Observed recent {src_env} workload health score: {s_score:.2f} ({source_health}).")

        # Confidence calculation
        confidence = 0.5
        if tgt_node:
            confidence += 0.3
        if src_ver:
            confidence += 0.1
        if source_health != "UNKNOWN":
            confidence += 0.1
        confidence = min(1.0, max(0.1, confidence))

        return CrossEnvironmentImpactForecast(
            tenant_id=tenant_id,
            source_change_id=source_change_id,
            source_workload=workload_name,
            source_environment=src_env,
            source_version=src_ver,
            target_environment=target_environment,
            related_production_workloads=sorted(list(set(related_workloads))),
            related_production_resources=sorted(list(set(related_resources))),
            blast_radius_classification=blast_class,
            recent_source_health=source_health,
            historical_incident_count=0,
            confidence=confidence,
            reasoning=reasoning,
            is_unknown=(tgt_node is None),
        )

    # -----------------------------------------------------------------------
    # 5. Composite Cross-Environment Context Assembly
    # -----------------------------------------------------------------------

    def build_cross_environment_context(
        self,
        tenant_id: str,
        target_workload: str,
        incident_id: str | None = None,
        change_id: str | None = None,
    ) -> CrossEnvironmentContext:
        """
        Assemble comprehensive cross-environment intelligence package for a workload,
        incident, or change record.
        """
        lineages = self.detect_lineage(tenant_id, target_workload)
        drifts = [self.detect_environment_drift(tenant_id, target_workload, source_env="staging", target_env="production")]

        # Query recent changes across all environments
        recent_changes_raw = self.graph_repo.list_changes(
            tenant_id=tenant_id,
            workload_name=target_workload,
            limit=20,
        )
        recent_changes = [
            {
                "change_id": c.change_id,
                "environment": c.environment or "unknown",
                "change_kind": c.change_kind.value,
                "version": self._extract_version(c),
                "image_digest": c.image_digest,
                "description": _scrub_text(c.description),
                "changed_at": c.changed_at.isoformat(),
            }
            for c in recent_changes_raw
        ]

        # Correlations if an incident is specified
        correlations: list[CrossEnvironmentCorrelation] = []
        if incident_id:
            correlations = self.correlate_cross_environment_events(
                tenant_id=tenant_id,
                observation_id=incident_id,
                observation_type="incident",
                observation_time=datetime.now(timezone.utc),
                target_workload=target_workload,
                target_environment="production",
            )

        # Forecast if change_id is specified, or latest staging change
        forecast: CrossEnvironmentImpactForecast | None = None
        target_cid = change_id
        if not target_cid and recent_changes_raw:
            stg_change = next((c for c in recent_changes_raw if (c.environment or "").lower() in ("staging", "stage")), None)
            if stg_change:
                target_cid = stg_change.change_id

        if target_cid:
            forecast = self.forecast_change_impact(tenant_id, target_cid, target_environment="production")

        notes: list[str] = []
        promotions = [l for l in lineages if l.is_promotion]
        if promotions:
            notes.append(f"Identified {len(promotions)} confirmed artifact promotion(s) for '{target_workload}'.")

        active_drift = next((d for d in drifts if d.image_drift or d.replica_drift), None)
        if active_drift:
            notes.append(f"Environment drift detected: {'; '.join(active_drift.drift_details)}.")

        if correlations:
            notes.append(f"Found {len(correlations)} pre-incident cross-environment temporal correlation(s).")

        return CrossEnvironmentContext(
            tenant_id=tenant_id,
            target_workload=target_workload,
            lineages=lineages,
            correlations=correlations,
            drifts=drifts,
            forecast=forecast,
            recent_cross_environment_changes=recent_changes,
            summary_notes=notes,
            is_unknown=all(d.is_unknown for d in drifts) if drifts else False,
            is_stale=any(d.is_stale for d in drifts) if drifts else False,
        )
