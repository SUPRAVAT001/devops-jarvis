"""
Evidence Selection and Dependency Context for DevOps Jarvis M2 RCA.

Prepares bounded, deterministic, structured diagnostic context from Incidents,
Evidence Graphs, and OperationalEvents before feeding to pattern detection and LLM reasoning.
"""

from datetime import datetime, timezone
import logging
from typing import Any
from uuid import uuid4
from pydantic import BaseModel, ConfigDict, Field

from jarvis.domain.graph import (
    ChangeRecord,
    EngineeringContext,
    ImpactAnalysis,
    TemporalCorrelation,
)
from jarvis.domain.health import (
    CapacityHeadroom,
    DriftFinding,
    HealthFinding,
    ResourcePressure,
)
from jarvis.domain.incident import Incident, IncidentEvidence
from jarvis.domain.rca import (
    EvidenceConflict,
    EvidenceQuality,
    EvidenceReference,
    EvidenceSourceType,
    RCAEvidenceItem,
)
from jarvis.memory.timeline import scrub_credentials

logger = logging.getLogger("jarvis.rca.context")


class DependencyNode(BaseModel):
    """Represents a component in the infrastructure dependency graph."""

    model_config = ConfigDict(extra="forbid")

    id: str
    kind: str  # service, deployment, pod, database, node
    name: str
    namespace: str | None = None
    status: str = "active"
    role: str = "target"  # target, upstream, downstream, host


class DependencyEdge(BaseModel):
    """Represents a directional relationship between infrastructure components."""

    model_config = ConfigDict(extra="forbid")

    source_id: str
    target_id: str
    relationship: str  # manages, runs_on, depends_on, connects_to


class DependencyContext(BaseModel):
    """Structured graph representing the infrastructure topology around an incident."""

    model_config = ConfigDict(extra="forbid")

    nodes: list[DependencyNode] = Field(default_factory=list)
    edges: list[DependencyEdge] = Field(default_factory=list)
    primary_resource: str | None = None


class RCAContext(BaseModel):
    """Bounded, sanitized context passed to the diagnostic reasoning engine."""

    model_config = ConfigDict(extra="forbid")

    incident_id: str
    tenant_id: str
    title: str
    summary: str
    severity: str
    service: str | None = None
    workload: str | None = None
    namespace: str | None = None
    environment: str
    cluster_id: str
    started_at: str
    last_observed_at: str
    selected_evidence: list[IncidentEvidence] = Field(default_factory=list)
    evidence_references: list[EvidenceReference] = Field(default_factory=list)
    dependency_context: DependencyContext = Field(default_factory=DependencyContext)
    trace_ids: list[str] = Field(default_factory=list)
    correlation_ids: list[str] = Field(default_factory=list)
    historical_advisory: dict[str, Any] | None = Field(
        default=None,
        description="Optional, non-authoritative historical memory and similar incident matches from organizational memory.",
    )

    @classmethod
    def from_incident(
        cls,
        incident: Incident,
        historical_advisory: dict[str, Any] | None = None,
    ) -> "RCAContext":
        """Factory method to assemble an RCAContext directly from an authoritative Incident."""
        selector = EvidenceSelector()
        sanitized_evidence, evidence_refs = selector.select(incident)
        dep_builder = DependencyContextBuilder()
        dep_context = dep_builder.build(incident, sanitized_evidence)
        return cls(
            incident_id=incident.incident_id,
            tenant_id=incident.tenant_id,
            title=incident.title,
            summary=incident.summary,
            severity=str(incident.severity),
            service=incident.service,
            workload=incident.workload,
            namespace=incident.namespace,
            environment=incident.environment,
            cluster_id=incident.cluster_id,
            started_at=incident.started_at.isoformat(),
            last_observed_at=incident.last_observed_at.isoformat(),
            selected_evidence=sanitized_evidence,
            evidence_references=evidence_refs,
            dependency_context=dep_context,
            trace_ids=list(incident.trace_ids),
            correlation_ids=list(incident.correlation_ids),
            historical_advisory=historical_advisory,
        )


class StructuredRCAContext(RCAContext):
    """
    Structured, evidence-backed diagnostic context package for M5 Phase 2.

    Extends RCAContext with:
    - Multi-source prioritized evidence items with provenance and quality tiers
    - Upstream dependencies & downstream dependents from EngineeringContext
    - Recent changes with temporal offsets (non-causal language)
    - Active health & drift findings
    - Explicit evidence conflicts (preserving contradictory observations)
    - Explicit missing information / unknown telemetry
    - Impact & blast-radius context
    """

    model_config = ConfigDict(extra="forbid")

    evidence_items: list[RCAEvidenceItem] = Field(
        default_factory=list,
        description="Prioritized, bounded evidence items evaluated for diagnostic reasoning.",
    )
    upstream_dependencies: list[str] = Field(
        default_factory=list,
        description="Names/IDs of upstream services/resources the target workload depends on.",
    )
    downstream_dependents: list[str] = Field(
        default_factory=list,
        description="Names/IDs of downstream services/resources depending on the target workload.",
    )
    recent_changes: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Sanitized recent change records with timestamps and kinds.",
    )
    health_findings: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Sanitized active health findings on the target workload/namespace.",
    )
    drift_findings: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Sanitized active configuration/replica/image drift findings.",
    )
    resource_pressures: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Resource utilisation observations (CPU/Memory/Disk).",
    )
    capacity_headroom: dict[str, Any] | None = Field(
        default=None,
        description="Capacity headroom margins, if available.",
    )
    temporal_correlations: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Temporal correlations between changes and observations.",
    )
    conflicts: list[EvidenceConflict] = Field(
        default_factory=list,
        description="Explicitly detected contradictory facts across platform sources.",
    )
    missing_information: list[str] = Field(
        default_factory=list,
        description="Explicit documentation of missing or unknown telemetry.",
    )
    impact_analysis: dict[str, Any] | None = Field(
        default=None,
        description="Advisory blast-radius analysis (advisory only).",
    )
    cross_environment_changes: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Recent changes across other environments (staging/dev) relevant to target workload.",
    )
    change_lineages: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Detected change and artifact promotion lineages across environments.",
    )
    cross_environment_correlations: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Pre-incident cross-environment temporal correlations.",
    )
    environment_drift: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Observed version, replica, or configuration drift between environments.",
    )
    evidence_summary: dict[str, Any] = Field(
        default_factory=dict,
        description="Summary metadata on evidence counts, scores, and composition.",
    )


class EvidenceSelector:
    """
    Selects and sanitizes a bounded subset of evidence items from an incident.
    Prioritizes triggers, crash events, error logs, and high-confidence correlated links.
    """

    DEFAULT_MAX_EVENTS = 50
    DEFAULT_MAX_MESSAGE_CHARS = 500

    def __init__(
        self,
        max_events: int = DEFAULT_MAX_EVENTS,
        max_message_chars: int = DEFAULT_MAX_MESSAGE_CHARS,
    ) -> None:
        self.max_events = max_events
        self.max_message_chars = max_message_chars

    def select(self, incident: Incident) -> tuple[list[IncidentEvidence], list[EvidenceReference]]:
        """
        Select up to max_events from incident evidence, prioritizing critical signals.
        Returns both sanitized IncidentEvidence list and EvidenceReference list.
        """
        all_evidence = list(incident.evidence)

        # Priority scoring for evidence selection:
        # Trigger / alert / k8s_event: highest
        # Error / critical severity: higher
        # Supporting logs: normal
        def priority_score(item: IncidentEvidence) -> tuple[int, int, float]:
            role_rank = 3 if item.role == "trigger" else (2 if "k8s" in item.role or "alert" in item.source else 1)
            sev_rank = 3 if str(item.severity).lower() in ["critical", "high"] else 1
            return (role_rank, sev_rank, item.timestamp.timestamp())

        sorted_evidence = sorted(all_evidence, key=priority_score, reverse=True)
        bounded = sorted_evidence[: self.max_events]

        # Chronological sort for diagnostic reasoning
        bounded.sort(key=lambda e: e.timestamp)

        sanitized_items: list[IncidentEvidence] = []
        references: list[EvidenceReference] = []

        for item in bounded:
            # Bounded message length
            msg = item.message
            if len(msg) > self.max_message_chars:
                msg = msg[: self.max_message_chars] + "... [truncated]"

            sanitized_msg = scrub_credentials(msg) if isinstance(msg, str) else msg
            sanitized_item = item.model_copy(update={"message": sanitized_msg})
            sanitized_items.append(sanitized_item)

            ref = EvidenceReference(
                event_id=item.event_id,
                event_type=item.event_type.value if hasattr(item.event_type, "value") else str(item.event_type),
                source=item.source,
                timestamp=item.timestamp,
                summary=f"[{item.severity.upper() if hasattr(item.severity, 'upper') else item.severity}] {sanitized_msg[:100]}",
                relevance_score=1.0 if item.role == "trigger" else 0.8,
                source_type="operational_event",
                relevance_reason="Direct incident trigger signal" if item.role == "trigger" else "Correlated operational event",
                quality="VERIFIED_FACT",
            )
            references.append(ref)

        return sanitized_items, references


class MultiSourceEvidenceSelector(EvidenceSelector):
    """
    Deterministic evidence selection, prioritization, and conflict detection engine for M5.2.

    Composes multi-source evidence from:
    1. OperationalEvents (incident logs, alerts, k8s events)
    2. ChangeRecords (recent deploys, image updates, replica adjustments)
    3. HealthFindings (workload degradation, OOMKilled, crash loops)
    4. DriftFindings (spec vs runtime divergence)
    5. ResourcePressures (saturation signals)
    6. Historical Memory (strictly advisory matches)

    Preserves:
    - Provenance (source, source_id, timestamp)
    - Relevance reasons (non-causal language)
    - Inconsistencies / Conflicts (explicit EvidenceConflict)
    - Missing information
    - Tenant boundaries (cross-tenant evidence is rejected)
    - Secret scrubbing
    """

    def build_structured_context(
        self,
        incident: Incident,
        engineering_context: EngineeringContext | None = None,
        historical_advisory: dict[str, Any] | None = None,
        changes: list[ChangeRecord] | None = None,
        health_findings: list[HealthFinding] | None = None,
        drift_findings: list[DriftFinding] | None = None,
        resource_pressures: list[ResourcePressure] | None = None,
        capacity_headroom: CapacityHeadroom | None = None,
    ) -> StructuredRCAContext:
        """
        Assemble a complete StructuredRCAContext package with deterministic prioritization
        and conflict detection.
        """
        tenant_id = incident.tenant_id
        target_workload = incident.workload or (
            incident.affected_resources[0].split("/")[-1] if incident.affected_resources else None
        )
        target_namespace = incident.namespace or "default"

        all_evidence_items: list[RCAEvidenceItem] = []
        conflicts: list[EvidenceConflict] = []
        missing_information: list[str] = []

        # -------------------------------------------------------------------
        # 1. Operational Events from Incident
        # -------------------------------------------------------------------
        sanitized_op_evidence, op_refs = self.select(incident)
        for item in sanitized_op_evidence:
            # Cross-tenant guard
            if hasattr(item, "tenant_id") and item.tenant_id and item.tenant_id != tenant_id:
                logger.warning("Rejected cross-tenant operational event: %s", item.event_id)
                continue

            msg = item.message
            if len(msg) > self.max_message_chars:
                msg = msg[: self.max_message_chars] + "... [truncated]"

            # Calculate deterministic score
            is_trigger = item.role == "trigger"
            is_k8s = "k8s" in item.role or item.source in ("kubernetes", "alertmanager")
            is_critical = str(item.severity).lower() in ("critical", "error")

            score = 0.50
            if is_trigger:
                score += 0.45
            elif is_k8s and is_critical:
                score += 0.35
            elif is_critical:
                score += 0.30
            elif is_k8s:
                score += 0.20
            else:
                score += 0.10

            # Proximity boost
            if item.workload and target_workload and item.workload == target_workload:
                score += 0.05
            if item.namespace and item.namespace == target_namespace:
                score += 0.02

            score = min(1.0, max(0.1, round(score, 2)))

            reason = (
                f"Incident trigger event on workload '{item.workload or target_workload or 'unknown'}'"
                if is_trigger
                else f"Runtime {item.source} event ({item.severity})"
            )

            all_evidence_items.append(
                RCAEvidenceItem(
                    evidence_id=f"op-{item.event_id}",
                    source_type=EvidenceSourceType.OPERATIONAL_EVENT,
                    source_id=item.event_id,
                    timestamp=item.timestamp,
                    relevance_score=score,
                    relevance_reason=reason,
                    summary=f"[{str(item.severity).upper()}] {msg[:120]}",
                    details=scrub_credentials(
                        {
                            "pod": item.pod,
                            "workload": item.workload,
                            "source": item.source,
                            "role": item.role,
                            "message": msg,
                        }
                    ),
                    quality=EvidenceQuality.VERIFIED_FACT,
                )
            )

        # -------------------------------------------------------------------
        # 2. Recent Changes (ChangeRecords)
        # -------------------------------------------------------------------
        candidate_changes = changes or []
        serialized_changes: list[dict[str, Any]] = []

        for ch in candidate_changes:
            # Cross-tenant guard
            if ch.tenant_id != tenant_id:
                logger.warning("Rejected cross-tenant change record: %s", ch.change_id)
                continue

            delta_sec = (incident.started_at - ch.changed_at).total_seconds()
            is_workload_match = bool(
                (ch.workload_name and target_workload and ch.workload_name == target_workload)
                or (ch.namespace and ch.namespace == target_namespace)
            )

            # Score change relevance
            ch_score = 0.50
            if is_workload_match:
                ch_score += 0.30
            if 0 <= delta_sec <= 1800:
                ch_score += 0.15  # within 30m prior to incident
            elif 0 <= delta_sec <= 7200:
                ch_score += 0.08  # within 2h prior

            ch_score = min(1.0, max(0.2, round(ch_score, 2)))

            time_desc = (
                f"{int(abs(delta_sec))}s prior to incident onset"
                if delta_sec >= 0
                else f"{int(abs(delta_sec))}s after incident onset"
            )
            ch_reason = (
                f"Observed change '{ch.change_kind}' occurred {time_desc} "
                f"on {ch.workload_name or 'target resource'}."
            )

            item_obj = RCAEvidenceItem(
                evidence_id=f"ch-{ch.change_id}",
                source_type=EvidenceSourceType.CHANGE_RECORD,
                source_id=ch.change_id,
                timestamp=ch.changed_at,
                relevance_score=ch_score,
                relevance_reason=ch_reason,
                summary=scrub_credentials(f"[CHANGE: {ch.change_kind}] {ch.description[:120]}"),
                details=scrub_credentials(
                    {
                        "change_kind": str(ch.change_kind),
                        "workload_name": ch.workload_name,
                        "namespace": ch.namespace,
                        "description": ch.description,
                        "previous_value": ch.previous_value,
                        "new_value": ch.new_value,
                        "time_delta_seconds": delta_sec,
                    }
                ),
                quality=EvidenceQuality.TEMPORAL_CORRELATION,
            )
            all_evidence_items.append(item_obj)
            serialized_changes.append(item_obj.details)

        # -------------------------------------------------------------------
        # 3. Health Findings
        # -------------------------------------------------------------------
        candidate_health = health_findings or []
        serialized_health: list[dict[str, Any]] = []

        for hf in candidate_health:
            if hf.tenant_id != tenant_id:
                logger.warning("Rejected cross-tenant health finding: %s", hf.finding_id)
                continue

            is_direct_wl = bool(
                hf.workload_name and target_workload and hf.workload_name == target_workload
            )
            hf_kind_str = hf.kind.value if hasattr(hf.kind, "value") else str(hf.kind)

            hf_score = 0.50
            if is_direct_wl:
                if any(k in hf_kind_str.lower() for k in ("oom", "crash", "unavailable")):
                    hf_score = 0.95
                elif any(k in hf_kind_str.lower() for k in ("degraded", "restart")):
                    hf_score = 0.88
                else:
                    hf_score = 0.78
            else:
                hf_score = 0.55

            hf_score = min(1.0, max(0.2, round(hf_score, 2)))
            hf_reason = (
                f"Active health finding: {hf_kind_str} on "
                f"{hf.workload_name or 'resource'} ({hf.title})"
            )

            h_item = RCAEvidenceItem(
                evidence_id=f"hf-{hf.finding_id}",
                source_type=EvidenceSourceType.HEALTH_FINDING,
                source_id=hf.finding_id,
                timestamp=hf.observed_at,
                relevance_score=hf_score,
                relevance_reason=hf_reason,
                summary=scrub_credentials(f"[HEALTH: {hf_kind_str}] {hf.title}: {hf.description[:100]}"),
                details=scrub_credentials(
                    {
                        "kind": hf_kind_str,
                        "severity": hf.severity,
                        "workload_name": hf.workload_name,
                        "namespace": hf.namespace,
                        "observed_value": hf.observed_value,
                        "threshold_value": hf.threshold_value,
                        "title": hf.title,
                        "description": hf.description,
                    }
                ),
                quality=EvidenceQuality.DERIVED_SIGNAL,
            )
            all_evidence_items.append(h_item)
            serialized_health.append(h_item.details)

        # -------------------------------------------------------------------
        # 4. Drift Findings & Conflict Detection
        # -------------------------------------------------------------------
        candidate_drift = drift_findings or []
        serialized_drift: list[dict[str, Any]] = []

        for df in candidate_drift:
            if df.tenant_id != tenant_id:
                logger.warning("Rejected cross-tenant drift finding: %s", df.drift_id)
                continue

            is_direct_wl = bool(
                df.workload_name and target_workload and df.workload_name == target_workload
            )
            df_kind_str = df.drift_kind.value if hasattr(df.drift_kind, "value") else str(df.drift_kind)

            df_score = 0.90 if is_direct_wl else 0.65
            df_reason = (
                f"Configuration drift on {df.field_path}: "
                f"desired='{df.desired_value}' vs observed='{df.observed_value}'"
            )

            # Detect and register conflict
            is_conflicting = False
            conflict_id = None
            if df.desired_value != df.observed_value:
                is_conflicting = True
                dimension = "container_image" if "image" in df.field_path.lower() else (
                    "replicas" if "replica" in df.field_path.lower() else "configuration"
                )
                conflict_obj = EvidenceConflict(
                    subject_resource=df.workload_name,
                    dimension=dimension,
                    fact_a=scrub_credentials(f"Desired {dimension}: '{df.desired_value}' (from spec/manifest)"),
                    fact_b=scrub_credentials(f"Observed {dimension}: '{df.observed_value}' (from runtime cluster status)"),
                    description=scrub_credentials(
                        f"Runtime divergence detected on {df.workload_name}. "
                        f"Field '{df.field_path}' does not match desired state."
                    ),
                    detected_at=df.detected_at,
                )
                conflicts.append(conflict_obj)
                conflict_id = conflict_obj.conflict_id

            drift_item = RCAEvidenceItem(
                evidence_id=f"df-{df.drift_id}",
                source_type=EvidenceSourceType.DRIFT_FINDING,
                source_id=df.drift_id,
                timestamp=df.detected_at,
                relevance_score=df_score,
                relevance_reason=df_reason,
                summary=scrub_credentials(
                    f"[DRIFT: {df_kind_str}] {df.field_path} diverged: desired={df.desired_value}, observed={df.observed_value}"
                ),
                details=scrub_credentials(
                    {
                        "drift_kind": df_kind_str,
                        "field_path": df.field_path,
                        "desired_value": df.desired_value,
                        "observed_value": df.observed_value,
                        "workload_name": df.workload_name,
                        "namespace": df.namespace,
                        "explanation": df.explanation,
                    }
                ),
                quality=EvidenceQuality.VERIFIED_FACT,
                is_conflicting=is_conflicting,
                conflict_id=conflict_id,
            )
            all_evidence_items.append(drift_item)
            serialized_drift.append(drift_item.details)

        # -------------------------------------------------------------------
        # 5. Resource Pressures & Capacity Headroom
        # -------------------------------------------------------------------
        serialized_pressures: list[dict[str, Any]] = []
        for rp in (resource_pressures or []):
            if rp.tenant_id == tenant_id:
                serialized_pressures.append(
                    scrub_credentials(
                        {
                            "scope": rp.scope,
                            "scope_name": rp.scope_name,
                            "cpu_pct": rp.cpu_utilisation_pct,
                            "mem_pct": rp.memory_utilisation_pct,
                            "disk_pct": rp.disk_utilisation_pct,
                            "is_under_pressure": rp.is_under_pressure,
                            "node_conditions": rp.node_conditions,
                        }
                    )
                )

        serialized_headroom = None
        if capacity_headroom and capacity_headroom.tenant_id == tenant_id:
            serialized_headroom = scrub_credentials(
                {
                    "cpu_headroom_pct": capacity_headroom.cpu_headroom_pct,
                    "memory_headroom_pct": capacity_headroom.memory_headroom_pct,
                    "classification": capacity_headroom.classification.value if hasattr(capacity_headroom.classification, "value") else str(capacity_headroom.classification),
                    "is_low_headroom": capacity_headroom.is_low_headroom,
                }
            )

        # -------------------------------------------------------------------
        # 6. Missing Telemetry Detection
        # -------------------------------------------------------------------
        if not engineering_context or engineering_context.topology_completeness != "complete":
            missing_information.append(
                "Incomplete topology: Upstream dependencies or network edges are partially unmapped."
            )

        has_pod_logs = any(bool(e.pod) for e in sanitized_op_evidence)
        if not has_pod_logs:
            missing_information.append(
                "Container pod logs: No stdout/stderr container logs attached to incident evidence."
            )

        if not serialized_pressures:
            missing_information.append(
                "Resource utilisation metrics: CPU, memory, and disk saturation metrics unavailable."
            )

        if not historical_advisory or not historical_advisory.get("matches"):
            missing_information.append(
                "Historical precedence: No similar resolved incidents found in organizational memory."
            )

        # -------------------------------------------------------------------
        # 7. Topology Context & Impact Analysis
        # -------------------------------------------------------------------
        dep_builder = DependencyContextBuilder()
        dep_context = dep_builder.build(incident, sanitized_op_evidence)

        upstream_deps = []
        downstream_deps = []
        serialized_impact = None
        serialized_temporal_corrs: list[dict[str, Any]] = []

        if engineering_context and engineering_context.tenant_id == tenant_id:
            upstream_deps = list(engineering_context.dependency_node_ids)
            downstream_deps = list(engineering_context.related_service_ids)
            if engineering_context.impact_analysis:
                ia = engineering_context.impact_analysis
                serialized_impact = {
                    "blast_radius": ia.blast_radius_classification.value if hasattr(ia.blast_radius_classification, "value") else str(ia.blast_radius_classification),
                    "total_potentially_affected": ia.total_potentially_affected,
                    "affected_namespaces": ia.affected_namespaces,
                    "affected_clusters": ia.affected_clusters,
                    "notes": ia.analysis_notes,
                }
            for tc in engineering_context.temporal_correlations:
                serialized_temporal_corrs.append(
                    {
                        "change_id": tc.change_id,
                        "observation_id": tc.observation_id,
                        "time_delta_seconds": tc.time_delta_seconds,
                        "shared_resources": tc.shared_resources,
                        "description": tc.description,
                    }
                )

        # -------------------------------------------------------------------
        # 7b. Cross-Environment Intelligence (M5 Phase 4)
        # -------------------------------------------------------------------
        serialized_cross_changes: list[dict[str, Any]] = []
        serialized_lineages: list[dict[str, Any]] = []
        serialized_cross_corrs: list[dict[str, Any]] = []
        serialized_env_drift: list[dict[str, Any]] = []

        try:
            from jarvis.graph.cross_environment import CrossEnvironmentIntelligenceService
            cross_svc = CrossEnvironmentIntelligenceService()
            if target_workload:
                lineages = cross_svc.detect_lineage(tenant_id, target_workload)
                for l in lineages:
                    serialized_lineages.append(l.model_dump(mode="json"))

                cross_corrs = cross_svc.correlate_cross_environment_events(
                    tenant_id=tenant_id,
                    observation_id=incident.incident_id,
                    observation_type="incident",
                    observation_time=incident.started_at,
                    target_workload=target_workload,
                    target_environment=incident.environment or "production",
                )
                for cc in cross_corrs:
                    serialized_cross_corrs.append(cc.model_dump(mode="json"))
                    if cc.evidence_strength >= 0.7:
                        all_evidence_items.append(
                            RCAEvidenceItem(
                                evidence_id=f"cross-{cc.correlation_id[:8]}",
                                source_type=EvidenceSourceType.ENGINEERING_CONTEXT,
                                source_id=cc.source_change_id,
                                timestamp=incident.started_at,
                                relevance_score=round(cc.evidence_strength, 2),
                                relevance_reason=f"Pre-incident cross-environment change on {cc.source_environment}: {cc.description[:80]}",
                                summary=scrub_credentials(f"[CROSS-ENV] {cc.description}"),
                                details=scrub_credentials(cc.model_dump(mode="json")),
                                quality=EvidenceQuality.TEMPORAL_CORRELATION,
                            )
                        )

                drift = cross_svc.detect_environment_drift(
                    tenant_id=tenant_id,
                    workload_name=target_workload,
                    source_env="staging",
                    target_env=incident.environment or "production",
                )
                if not drift.is_unknown:
                    serialized_env_drift.append(drift.model_dump(mode="json"))
        except Exception as exc:
            logger.debug("Cross-environment RCA assembly skipped: %s", exc)

        # -------------------------------------------------------------------
        # 8. Prioritization & Bounding
        # -------------------------------------------------------------------
        # Sort evidence items deterministically by relevance_score descending, then timestamp
        def sort_key(item: RCAEvidenceItem) -> tuple[float, float]:
            ts = item.timestamp.timestamp() if item.timestamp else 0.0
            return (item.relevance_score, ts)

        all_evidence_items.sort(key=sort_key, reverse=True)
        total_evaluated = len(all_evidence_items)
        bounded_items = all_evidence_items[: self.max_events]

        evidence_summary = {
            "total_evaluated_count": total_evaluated,
            "selected_count": len(bounded_items),
            "conflicts_count": len(conflicts),
            "missing_count": len(missing_information),
            "operational_events_count": len(sanitized_op_evidence),
            "changes_count": len(serialized_changes),
            "health_findings_count": len(serialized_health),
            "drift_findings_count": len(serialized_drift),
            "cross_environment_correlations_count": len(serialized_cross_corrs),
            "change_lineages_count": len(serialized_lineages),
        }

        return StructuredRCAContext(
            incident_id=incident.incident_id,
            tenant_id=incident.tenant_id,
            title=incident.title,
            summary=incident.summary,
            severity=str(incident.severity),
            service=incident.service,
            workload=incident.workload or target_workload,
            namespace=incident.namespace or target_namespace,
            environment=incident.environment,
            cluster_id=incident.cluster_id,
            started_at=incident.started_at.isoformat(),
            last_observed_at=incident.last_observed_at.isoformat(),
            selected_evidence=sanitized_op_evidence,
            evidence_references=op_refs,
            dependency_context=dep_context,
            trace_ids=list(incident.trace_ids),
            correlation_ids=list(incident.correlation_ids),
            historical_advisory=historical_advisory,
            evidence_items=bounded_items,
            upstream_dependencies=upstream_deps,
            downstream_dependents=downstream_deps,
            recent_changes=serialized_changes,
            health_findings=serialized_health,
            drift_findings=serialized_drift,
            resource_pressures=serialized_pressures,
            capacity_headroom=serialized_headroom,
            temporal_correlations=serialized_temporal_corrs,
            conflicts=conflicts,
            missing_information=missing_information,
            impact_analysis=serialized_impact,
            cross_environment_changes=serialized_cross_changes,
            change_lineages=serialized_lineages,
            cross_environment_correlations=serialized_cross_corrs,
            environment_drift=serialized_env_drift,
            evidence_summary=evidence_summary,
        )


class DependencyContextBuilder:
    """
    Constructs a structural dependency graph from incident metadata and evidence items.
    """

    def build(self, incident: Incident, evidence_items: list[IncidentEvidence]) -> DependencyContext:
        nodes: dict[str, DependencyNode] = {}
        edges: list[DependencyEdge] = []

        # Service node
        service_name = incident.service or "unknown-service"
        service_id = f"service:{service_name}"
        nodes[service_id] = DependencyNode(
            id=service_id,
            kind="service",
            name=service_name,
            namespace=incident.namespace,
            role="target",
        )

        # Workload / deployment node
        workload_name = incident.workload or service_name
        workload_id = f"deployment:{workload_name}"
        nodes[workload_id] = DependencyNode(
            id=workload_id,
            kind="deployment",
            name=workload_name,
            namespace=incident.namespace,
            role="target",
        )

        edges.append(
            DependencyEdge(
                source_id=service_id,
                target_id=workload_id,
                relationship="manages",
            )
        )

        # Pod nodes observed in evidence
        for item in evidence_items:
            if item.pod:
                pod_id = f"pod:{item.pod}"
                if pod_id not in nodes:
                    nodes[pod_id] = DependencyNode(
                        id=pod_id,
                        kind="pod",
                        name=item.pod,
                        namespace=item.namespace or incident.namespace,
                        role="target",
                    )
                    edges.append(
                        DependencyEdge(
                            source_id=workload_id,
                            target_id=pod_id,
                            relationship="runs_on",
                        )
                    )

        # Scan for referenced external dependencies (e.g. postgres, redis, auth-service)
        for item in evidence_items:
            msg_lower = item.message.lower()
            if "postgres" in msg_lower or "database" in msg_lower or "deadlock" in msg_lower:
                db_id = "database:postgres"
                if db_id not in nodes:
                    nodes[db_id] = DependencyNode(
                        id=db_id,
                        kind="database",
                        name="postgres",
                        namespace=incident.namespace,
                        role="downstream",
                    )
                    edges.append(
                        DependencyEdge(
                            source_id=service_id,
                            target_id=db_id,
                            relationship="depends_on",
                        )
                    )

        return DependencyContext(
            nodes=list(nodes.values()),
            edges=edges,
            primary_resource=workload_name,
        )
