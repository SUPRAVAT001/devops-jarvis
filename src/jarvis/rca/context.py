"""
Evidence Selection and Dependency Context for DevOps Jarvis M2 RCA.

Prepares bounded, deterministic, structured diagnostic context from Incidents,
Evidence Graphs, and OperationalEvents before feeding to pattern detection and LLM reasoning.
"""

from typing import Any
from pydantic import BaseModel, ConfigDict, Field

from jarvis.domain.incident import Incident, IncidentEvidence
from jarvis.domain.rca import EvidenceReference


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

            sanitized_item = item.model_copy(update={"message": msg})
            sanitized_items.append(sanitized_item)

            ref = EvidenceReference(
                event_id=item.event_id,
                event_type=item.event_type.value if hasattr(item.event_type, "value") else str(item.event_type),
                source=item.source,
                timestamp=item.timestamp,
                summary=f"[{item.severity.upper() if hasattr(item.severity, 'upper') else item.severity}] {msg[:100]}",
                relevance_score=1.0 if item.role == "trigger" else 0.8,
            )
            references.append(ref)

        return sanitized_items, references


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
