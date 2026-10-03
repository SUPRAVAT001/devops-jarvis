"""
Autonomous Multi-Cluster Deterministic Routing Intelligence for DevOps Jarvis M3 Phase 3A.

Implements:
1. RoutingEngine: Pure, deterministic evaluation of cluster candidates without LLM, ML,
   or infrastructure mutation.
2. Tenant-scoped candidate filtering (ownership, enabled status, environment, capabilities,
   health states, active incidents, and region constraints).
3. Transparent scoring breakdown and structured reason codes.
4. RoutingHistoryRepository: Durable audit history of all routing decisions (in-memory & PostgreSQL).
5. Invariants: Zero shell, zero subprocess, zero kubectl, zero ExecutionController invocation.
"""

from datetime import datetime, timezone
from typing import Any, Protocol, Sequence
from uuid import uuid4
from pydantic import BaseModel, Field

from sqlalchemy import select
from sqlalchemy.orm import Session

from jarvis.cluster.health import ClusterHealthCollector, ClusterHealthRepository
from jarvis.cluster.provider import ClusterProviderRegistry, get_default_provider_registry
from jarvis.cluster.repository import ClusterRepository
from jarvis.db.models import ClusterRoutingDecisionModel
from jarvis.db.session import SessionLocal
from jarvis.domain.cluster import (
    CapacityStatus,
    Cluster,
    ClusterHealthSnapshot,
    ClusterHealthStatus,
    RoutingCandidate,
    RoutingDecision,
    RoutingDecisionStatus,
    RoutingReasonCode,
)


# =========================================================================
# ROUTING EVALUATION REQUEST MODEL
# =========================================================================


class RoutingEvaluationRequest(BaseModel):
    """
    Request payload to evaluate deterministic cluster routing for a tenant.
    """

    tenant_id: str = Field(
        ...,
        description="Tenant boundary.",
    )
    environment: str = Field(
        ...,
        description="Target deployment environment (e.g. development, staging, production).",
    )
    region: str | None = Field(
        default=None,
        description="Optional preferred or required geographic region.",
    )
    required_capabilities: list[str] = Field(
        default_factory=list,
        description="List of capabilities required for the workload (e.g. supports_scale, supports_rollback).",
    )
    task_id: str | None = Field(
        default=None,
        description="Optional associated control plane task ID.",
    )
    action_type: str | None = Field(
        default=None,
        description="Optional action type being planned (e.g. DEPLOYMENT).",
    )
    policy_constraints: dict[str, Any] = Field(
        default_factory=dict,
        description="Policy or governance constraints to apply.",
    )


# =========================================================================
# REPOSITORY PROTOCOL & IMPLEMENTATIONS
# =========================================================================


class RoutingHistoryRepository(Protocol):
    """Protocol for tenant-scoped cluster routing decision storage."""

    def save(self, decision: RoutingDecision) -> None:
        """Persist a routing decision record."""
        ...

    def get(self, decision_id: str, tenant_id: str) -> RoutingDecision | None:
        """Retrieve a specific routing decision by ID."""
        ...

    def list_history(
        self,
        tenant_id: str,
        limit: int = 50,
        environment: str | None = None,
    ) -> list[RoutingDecision]:
        """List historical routing decisions for tenant."""
        ...


class InMemoryRoutingHistoryRepository:
    """Thread-safe, tenant-isolated in-memory routing decision repository."""

    def __init__(self) -> None:
        self._decisions: list[RoutingDecision] = []

    def save(self, decision: RoutingDecision) -> None:
        """Append routing decision."""
        self._decisions.append(decision)

    def get(self, decision_id: str, tenant_id: str) -> RoutingDecision | None:
        """Retrieve decision scoped by tenant."""
        for d in self._decisions:
            if d.decision_id == decision_id and d.tenant_id == tenant_id:
                return d
        return None

    def list_history(
        self,
        tenant_id: str,
        limit: int = 50,
        environment: str | None = None,
    ) -> list[RoutingDecision]:
        """List historical decisions for tenant."""
        matching = [d for d in self._decisions if d.tenant_id == tenant_id]
        if environment is not None:
            matching = [d for d in matching if d.requested_environment == environment]
        matching.sort(key=lambda d: d.decision_timestamp, reverse=True)
        return matching[:limit]


class PostgresRoutingHistoryRepository:
    """PostgreSQL-backed routing history repository."""

    def __init__(self, session_factory=None) -> None:
        self._session_factory = session_factory or SessionLocal

    def save(self, decision: RoutingDecision) -> None:
        """Persist routing decision record to PostgreSQL."""
        model = ClusterRoutingDecisionModel(
            decision_id=decision.decision_id,
            tenant_id=decision.tenant_id,
            requested_environment=decision.requested_environment,
            selected_cluster_id=decision.selected_cluster_id,
            status=decision.status.value,
            candidate_cluster_ids=decision.candidate_cluster_ids,
            candidates=[c.model_dump() for c in decision.candidates],
            decision_reasons=decision.decision_reasons,
            decision_timestamp=decision.decision_timestamp,
            policy_constraints=decision.policy_constraints,
            metadata_json=decision.metadata,
        )
        with self._session_factory() as session:
            session.add(model)
            session.commit()

    def get(self, decision_id: str, tenant_id: str) -> RoutingDecision | None:
        """Retrieve decision scoped by tenant."""
        with self._session_factory() as session:
            stmt = select(ClusterRoutingDecisionModel).where(
                ClusterRoutingDecisionModel.decision_id == decision_id,
                ClusterRoutingDecisionModel.tenant_id == tenant_id,
            )
            result = session.execute(stmt).scalar_one_or_none()
            if result is None:
                return None
            return self._to_domain(result)

    def list_history(
        self,
        tenant_id: str,
        limit: int = 50,
        environment: str | None = None,
    ) -> list[RoutingDecision]:
        """List historical decisions for tenant."""
        with self._session_factory() as session:
            query = select(ClusterRoutingDecisionModel).where(
                ClusterRoutingDecisionModel.tenant_id == tenant_id
            )
            if environment is not None:
                query = query.where(
                    ClusterRoutingDecisionModel.requested_environment == environment
                )
            query = query.order_by(ClusterRoutingDecisionModel.decision_timestamp.desc()).limit(limit)

            results = session.execute(query).scalars().all()
            return [self._to_domain(m) for m in results]

    @staticmethod
    def _to_domain(model: ClusterRoutingDecisionModel) -> RoutingDecision:
        candidates = [
            RoutingCandidate(**(c if isinstance(c, dict) else {}))
            for c in (model.candidates or [])
        ]
        return RoutingDecision(
            decision_id=model.decision_id,
            tenant_id=model.tenant_id,
            requested_environment=model.requested_environment,
            selected_cluster_id=model.selected_cluster_id,
            status=RoutingDecisionStatus(model.status),
            candidate_cluster_ids=model.candidate_cluster_ids or [],
            candidates=candidates,
            decision_reasons=model.decision_reasons or [],
            decision_timestamp=model.decision_timestamp,
            policy_constraints=model.policy_constraints or {},
            metadata=model.metadata_json or {},
        )


# =========================================================================
# DETERMINISTIC ROUTING ENGINE
# =========================================================================


class RoutingEngine:
    """
    Deterministic Cluster Routing Engine for DevOps Jarvis.

    Evaluates authorized clusters belonging to a tenant and determines the
    preferred routing recommendation based on health, reliability, latency,
    capacity, and governance constraints.

    Architectural Invariants:
    - Pure decision service: zero infrastructure mutation.
    - Zero execution: does not call ExecutionController or Kubernetes API mutators.
    - Zero shell or kubectl commands.
    - Strict tenant isolation: only considers clusters owned by the requesting tenant.
    - Deterministic scoring & explainable reason codes.
    - Deterministic tie-breaking by cluster_id.
    """

    def __init__(
        self,
        cluster_repository: ClusterRepository,
        health_collector: ClusterHealthCollector | None = None,
        health_repository: ClusterHealthRepository | None = None,
        history_repository: RoutingHistoryRepository | None = None,
        provider_registry: ClusterProviderRegistry | None = None,
    ) -> None:
        self._cluster_repo = cluster_repository
        self._health_collector = health_collector or ClusterHealthCollector(
            cluster_repository=cluster_repository,
            health_repository=health_repository,
        )
        self._health_repo = health_repository
        self._history_repo = history_repository
        self._provider_reg = provider_registry or get_default_provider_registry()

    def evaluate_routing(
        self,
        request: RoutingEvaluationRequest,
        persist: bool = True,
    ) -> RoutingDecision:
        """
        Evaluate deterministic cluster routing recommendation for a tenant request.
        """
        tenant_id = request.tenant_id.strip()
        requested_env = request.environment.strip().lower()

        # 1. Fetch authorized clusters belonging to tenant (strict tenant scoping)
        if hasattr(self._cluster_repo, "list_for_tenant"):
            clusters = self._cluster_repo.list_for_tenant(tenant_id=tenant_id)
        else:
            clusters = self._cluster_repo.list(tenant_id=tenant_id)

        if not clusters:
            decision = RoutingDecision(
                tenant_id=tenant_id,
                requested_environment=requested_env,
                selected_cluster_id=None,
                status=RoutingDecisionStatus.NO_ELIGIBLE_CLUSTER,
                candidate_cluster_ids=[],
                candidates=[],
                decision_reasons=[
                    RoutingReasonCode.NO_ELIGIBLE_CLUSTER.value,
                    "No clusters configured for tenant.",
                ],
                policy_constraints=request.policy_constraints,
            )
            if persist and self._history_repo:
                self._history_repo.save(decision)
            return decision

        # 2. Evaluate each cluster against deterministic routing pipeline
        candidates: list[RoutingCandidate] = []
        for cluster in clusters:
            candidate = self._evaluate_cluster_candidate(cluster, request)
            candidates.append(candidate)

        # 3. Filter eligible candidates
        eligible_candidates = [c for c in candidates if c.eligible]
        candidate_ids = [c.cluster_id for c in candidates]

        if not eligible_candidates:
            decision = RoutingDecision(
                tenant_id=tenant_id,
                requested_environment=requested_env,
                selected_cluster_id=None,
                status=RoutingDecisionStatus.NO_ELIGIBLE_CLUSTER,
                candidate_cluster_ids=candidate_ids,
                candidates=candidates,
                decision_reasons=[
                    RoutingReasonCode.NO_ELIGIBLE_CLUSTER.value,
                    "No cluster met all eligibility and health requirements.",
                ],
                policy_constraints=request.policy_constraints,
            )
            if persist and self._history_repo:
                self._history_repo.save(decision)
            return decision

        # 4. Sort eligible candidates by composite score descending, then tie-break by cluster_id ascending
        eligible_candidates.sort(
            key=lambda c: (-c.composite_score, c.cluster_id)
        )

        selected = eligible_candidates[0]
        decision_reasons = [RoutingReasonCode.SELECTED.value]

        # Check if tie breaker was applied among equally high scores
        if len(eligible_candidates) > 1:
            second = eligible_candidates[1]
            if selected.composite_score == second.composite_score:
                decision_reasons.append(RoutingReasonCode.TIE_BREAKER_CLUSTER_ID.value)
                selected.reason_codes.append(RoutingReasonCode.TIE_BREAKER_CLUSTER_ID.value)

        # Append primary candidate rationale
        decision_reasons.extend(selected.reason_codes)

        decision = RoutingDecision(
            tenant_id=tenant_id,
            requested_environment=requested_env,
            selected_cluster_id=selected.cluster_id,
            status=RoutingDecisionStatus.SELECTED,
            candidate_cluster_ids=candidate_ids,
            candidates=candidates,
            decision_reasons=list(dict.fromkeys(decision_reasons)),  # deduplicate preserving order
            policy_constraints=request.policy_constraints,
            metadata={
                "selected_score": selected.composite_score,
                "selected_health": selected.health_status.value,
                "eligible_count": len(eligible_candidates),
                "total_candidates": len(candidates),
            },
        )

        if persist and self._history_repo:
            self._history_repo.save(decision)

        return decision

    def _evaluate_cluster_candidate(
        self,
        cluster: Cluster,
        request: RoutingEvaluationRequest,
    ) -> RoutingCandidate:
        """
        Evaluate single cluster against deterministic criteria and score.
        """
        reason_codes: list[str] = []

        # Criterion 1: Tenant ownership
        if cluster.tenant_id != request.tenant_id:
            reason_codes.append(RoutingReasonCode.TENANT_MISMATCH.value)
            return RoutingCandidate(
                cluster_id=cluster.cluster_id,
                tenant_id=cluster.tenant_id,
                environment=cluster.environment,
                region=cluster.region,
                provider=cluster.provider,
                health_status=ClusterHealthStatus.UNKNOWN,
                eligible=False,
                exclusion_reason=RoutingReasonCode.TENANT_MISMATCH.value,
                reason_codes=reason_codes,
            )

        # Criterion 2: Cluster enabled
        if not cluster.enabled:
            reason_codes.append(RoutingReasonCode.CLUSTER_DISABLED.value)
            return RoutingCandidate(
                cluster_id=cluster.cluster_id,
                tenant_id=cluster.tenant_id,
                environment=cluster.environment,
                region=cluster.region,
                provider=cluster.provider,
                health_status=ClusterHealthStatus.UNAVAILABLE,
                eligible=False,
                exclusion_reason=RoutingReasonCode.CLUSTER_DISABLED.value,
                reason_codes=reason_codes,
            )

        # Criterion 3: Environment match
        if cluster.environment.lower() != request.environment.lower():
            reason_codes.append(RoutingReasonCode.ENVIRONMENT_MISMATCH.value)
            return RoutingCandidate(
                cluster_id=cluster.cluster_id,
                tenant_id=cluster.tenant_id,
                environment=cluster.environment,
                region=cluster.region,
                provider=cluster.provider,
                health_status=cluster.health_status,
                eligible=False,
                exclusion_reason=RoutingReasonCode.ENVIRONMENT_MISMATCH.value,
                reason_codes=reason_codes,
            )

        # Criterion 4: Region constraint
        if request.region is not None and request.region.strip().lower() != cluster.region.lower():
            reason_codes.append(RoutingReasonCode.REGION_NOT_ALLOWED.value)
            return RoutingCandidate(
                cluster_id=cluster.cluster_id,
                tenant_id=cluster.tenant_id,
                environment=cluster.environment,
                region=cluster.region,
                provider=cluster.provider,
                health_status=cluster.health_status,
                eligible=False,
                exclusion_reason=RoutingReasonCode.REGION_NOT_ALLOWED.value,
                reason_codes=reason_codes,
            )

        # Criterion 5: Required capabilities
        if request.required_capabilities:
            try:
                prov = self._provider_reg.get(cluster.provider)
                caps = prov.capabilities
                for req_cap in request.required_capabilities:
                    if not getattr(caps, req_cap, False):
                        reason_codes.append(RoutingReasonCode.REQUIRED_CAPABILITY_MISSING.value)
                        return RoutingCandidate(
                            cluster_id=cluster.cluster_id,
                            tenant_id=cluster.tenant_id,
                            environment=cluster.environment,
                            region=cluster.region,
                            provider=cluster.provider,
                            health_status=cluster.health_status,
                            eligible=False,
                            exclusion_reason=f"Missing capability '{req_cap}'",
                            reason_codes=reason_codes,
                        )
            except Exception:
                pass

        # Criterion 6: Obtain health snapshot
        snapshot: ClusterHealthSnapshot | None = None
        if self._health_repo:
            snapshot = self._health_repo.get_latest(cluster.cluster_id, cluster.tenant_id)
        if snapshot is None:
            snapshot = self._health_collector.collect_snapshot(cluster, persist=True)

        health_status = snapshot.health_status

        # Criterion 7: Health availability filter (exclude UNAVAILABLE and UNHEALTHY)
        if health_status == ClusterHealthStatus.UNAVAILABLE:
            reason_codes.append(RoutingReasonCode.UNAVAILABLE.value)
            return RoutingCandidate(
                cluster_id=cluster.cluster_id,
                tenant_id=cluster.tenant_id,
                environment=cluster.environment,
                region=cluster.region,
                provider=cluster.provider,
                health_status=health_status,
                availability=0.0,
                eligible=False,
                exclusion_reason=RoutingReasonCode.UNAVAILABLE.value,
                reason_codes=reason_codes,
            )

        if health_status == ClusterHealthStatus.UNHEALTHY:
            reason_codes.append(RoutingReasonCode.UNHEALTHY.value)
            if snapshot.active_critical_incident_count > 0:
                reason_codes.append(RoutingReasonCode.ACTIVE_CRITICAL_INCIDENT.value)
            return RoutingCandidate(
                cluster_id=cluster.cluster_id,
                tenant_id=cluster.tenant_id,
                environment=cluster.environment,
                region=cluster.region,
                provider=cluster.provider,
                health_status=health_status,
                availability=snapshot.availability,
                eligible=False,
                exclusion_reason=RoutingReasonCode.UNHEALTHY.value,
                reason_codes=reason_codes,
            )

        # Criterion 8: Capacity constraint
        if snapshot.capacity_summary.status == CapacityStatus.CAPACITY_EXHAUSTED:
            reason_codes.append(RoutingReasonCode.INSUFFICIENT_CAPACITY.value)
            return RoutingCandidate(
                cluster_id=cluster.cluster_id,
                tenant_id=cluster.tenant_id,
                environment=cluster.environment,
                region=cluster.region,
                provider=cluster.provider,
                health_status=health_status,
                eligible=False,
                exclusion_reason=RoutingReasonCode.INSUFFICIENT_CAPACITY.value,
                reason_codes=reason_codes,
            )

        # Candidate is ELIGIBLE!
        reason_codes.append(RoutingReasonCode.ELIGIBLE.value)
        if health_status == ClusterHealthStatus.HEALTHY:
            reason_codes.append(RoutingReasonCode.HEALTHY.value)
        elif health_status == ClusterHealthStatus.DEGRADED:
            reason_codes.append(RoutingReasonCode.DEGRADED.value)

        # Telemetry scores
        # Latency score: 0ms -> 1.0, 500ms -> 0.75, 2000ms -> 0.0
        lat = snapshot.api_latency_ms
        latency_score = round(max(0.0, min(1.0, 1.0 - (lat / 2000.0))), 3)
        if lat <= 200.0:
            reason_codes.append(RoutingReasonCode.LOW_LATENCY.value)
        elif lat >= 500.0:
            reason_codes.append(RoutingReasonCode.HIGH_LATENCY.value)

        # Reliability score based on recent failures
        failures = snapshot.recent_failure_count
        reliability_score = round(max(0.0, 1.0 - (failures * 0.2)), 3)
        if failures > 0:
            reason_codes.append(RoutingReasonCode.RECENT_RECOVERY_FAILURE.value)

        # Capacity score
        cap_status = snapshot.capacity_summary.status
        if cap_status == CapacityStatus.CAPACITY_AVAILABLE:
            capacity_score = 1.0
            reason_codes.append(RoutingReasonCode.AVAILABLE_CAPACITY.value)
        elif cap_status == CapacityStatus.CAPACITY_UNKNOWN:
            capacity_score = 0.8
            reason_codes.append(RoutingReasonCode.CAPACITY_UNKNOWN.value)
        else:
            capacity_score = 0.0

        # Incident penalty
        incident_penalty = round(snapshot.active_incident_count * 0.15, 3)

        # Region match reason
        if request.region is not None and request.region.strip().lower() == cluster.region.lower():
            reason_codes.append(RoutingReasonCode.REGION_MATCH.value)

        # Health weight
        health_weight = 1.0 if health_status == ClusterHealthStatus.HEALTHY else 0.5

        # Deterministic composite score (0.0 to 1.0)
        # Weights: Health (35%), Latency (25%), Reliability (20%), Capacity (20%) - incident penalty
        composite = (
            0.35 * health_weight
            + 0.25 * latency_score
            + 0.20 * reliability_score
            + 0.20 * capacity_score
            - incident_penalty
        )
        composite_score = round(max(0.0, min(1.0, composite)), 4)

        return RoutingCandidate(
            cluster_id=cluster.cluster_id,
            tenant_id=cluster.tenant_id,
            environment=cluster.environment,
            region=cluster.region,
            provider=cluster.provider,
            health_status=health_status,
            capacity_score=capacity_score,
            latency_score=latency_score,
            reliability_score=reliability_score,
            policy_eligible=True,
            incident_penalty=incident_penalty,
            availability=snapshot.availability,
            composite_score=composite_score,
            reason_codes=list(dict.fromkeys(reason_codes)),
            eligible=True,
        )
