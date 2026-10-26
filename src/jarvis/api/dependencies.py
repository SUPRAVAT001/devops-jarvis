from fastapi import Depends

from jarvis.application import create_m1_service
from jarvis.approval.service import ApprovalService
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.tasks.state_machine import TaskStateMachine
from jarvis.audit.repository import PostgresAuditRepository
from jarvis.llm.mock import MockLLMProvider
from jarvis.llm.base import BaseLLMProvider


_service = create_m1_service()

_intent_provider = MockLLMProvider()


def get_intent_provider() -> BaseLLMProvider:
    return _intent_provider


def get_m1_service() -> M1OrchestrationService:
    return _service


def get_orchestration_service() -> M1OrchestrationService:
    return _service


def get_task_state_machine() -> TaskStateMachine:
    return _service.task_state_machine


def get_approval_service() -> ApprovalService:
    """Return the approval service wired to the same repository as the M1 service."""
    return _service._approval_service


def get_audit_repository() -> PostgresAuditRepository:
    return PostgresAuditRepository()


_observability_service: ObservabilityService | None = None


def get_observability_service() -> ObservabilityService:
    global _observability_service
    if _observability_service is None:
        from jarvis.observability.service import ObservabilityService
        _observability_service = ObservabilityService()
    return _observability_service


_correlation_service: CorrelationService | None = None


def get_correlation_service() -> CorrelationService:
    global _correlation_service
    if _correlation_service is None:
        from jarvis.correlation.service import CorrelationService
        _correlation_service = CorrelationService()
    return _correlation_service


_rca_service = None


def get_rca_service():
    global _rca_service
    if _rca_service is None:
        from jarvis.correlation.repository import PostgresIncidentRepository
        from jarvis.rca.engine import RCAEngine
        from jarvis.rca.repository import PostgresRCARepository
        from jarvis.rca.service import RCAService

        incident_repo = PostgresIncidentRepository()
        rca_repo = PostgresRCARepository()
        rca_engine = RCAEngine(llm_provider=_intent_provider)
        _rca_service = RCAService(
            incident_repo=incident_repo,
            rca_repo=rca_repo,
            rca_engine=rca_engine,
        )
    return _rca_service


_failover_repo = None


def get_failover_repository():
    global _failover_repo
    if _failover_repo is None:
        from jarvis.remediation.failover_repository import PostgresFailoverProposalRepository
        _failover_repo = PostgresFailoverProposalRepository()
    return _failover_repo


_remediation_service = None


def get_remediation_service():
    global _remediation_service
    if _remediation_service is None:
        from jarvis.correlation.repository import PostgresIncidentRepository
        from jarvis.rca.repository import PostgresRCARepository
        from jarvis.remediation.service import RemediationService

        _remediation_service = RemediationService(
            incident_repo=PostgresIncidentRepository(),
            rca_repo=PostgresRCARepository(),
            m1_service=get_m1_service(),
            audit_repo=get_audit_repository(),
            failover_repo=get_failover_repository(),
            cluster_repo=get_cluster_repository(),
            routing_history_repo=get_routing_history_repository(),
        )
        # Ensure self-healing observation service is attached
        get_self_healing_service()
    return _remediation_service


_self_healing_service = None


def get_self_healing_service():
    global _self_healing_service
    if _self_healing_service is None:
        from jarvis.correlation.repository import PostgresIncidentRepository
        from jarvis.rca.repository import PostgresRCARepository
        from jarvis.recovery.autonomous_policy import AutonomousExecutionPolicy
        from jarvis.recovery.evaluator import RecoveryEvaluator
        from jarvis.recovery.loop_protection import RemediationLoopProtection
        from jarvis.recovery.repository import PostgresRecoveryRepository
        from jarvis.recovery.service import SelfHealingService

        rem_svc = get_remediation_service()
        _self_healing_service = SelfHealingService(
            recovery_repo=PostgresRecoveryRepository(),
            incident_repo=PostgresIncidentRepository(),
            rca_repo=PostgresRCARepository(),
            evaluator=RecoveryEvaluator(),
            loop_protection=RemediationLoopProtection(),
            autonomous_policy=AutonomousExecutionPolicy(),
            remediation_service=rem_svc,
            task_state_machine=get_task_state_machine(),
        )
        if hasattr(rem_svc, "set_self_healing_service"):
            rem_svc.set_self_healing_service(_self_healing_service)
    return _self_healing_service


_cluster_repo = None


def get_cluster_repository():
    global _cluster_repo
    if _cluster_repo is None:
        from jarvis.cluster.repository import PostgresClusterRepository
        _cluster_repo = PostgresClusterRepository()
    return _cluster_repo


def get_cluster_resolver():
    from jarvis.cluster.resolver import ClusterResolver
    return ClusterResolver(get_cluster_repository())


_cluster_health_repo = None


def get_cluster_health_repository():
    global _cluster_health_repo
    if _cluster_health_repo is None:
        from jarvis.cluster.health import PostgresClusterHealthRepository
        _cluster_health_repo = PostgresClusterHealthRepository()
    return _cluster_health_repo


_cluster_health_collector = None


def get_cluster_health_collector():
    global _cluster_health_collector
    if _cluster_health_collector is None:
        from jarvis.cluster.health import ClusterHealthCollector
        from jarvis.correlation.repository import PostgresIncidentRepository
        from jarvis.recovery.repository import PostgresRecoveryRepository
        _cluster_health_collector = ClusterHealthCollector(
            cluster_repository=get_cluster_repository(),
            incident_repository=PostgresIncidentRepository(),
            recovery_repository=PostgresRecoveryRepository(),
            health_repository=get_cluster_health_repository(),
        )
    return _cluster_health_collector


_routing_history_repo = None


def get_routing_history_repository():
    global _routing_history_repo
    if _routing_history_repo is None:
        from jarvis.cluster.routing import PostgresRoutingHistoryRepository
        _routing_history_repo = PostgresRoutingHistoryRepository()
    return _routing_history_repo


_routing_engine = None


def get_routing_engine():
    global _routing_engine
    if _routing_engine is None:
        from jarvis.cluster.routing import RoutingEngine
        _routing_engine = RoutingEngine(
            cluster_repository=get_cluster_repository(),
            health_collector=get_cluster_health_collector(),
            health_repository=get_cluster_health_repository(),
            history_repository=get_routing_history_repository(),
        )
    return _routing_engine


def get_incident_timeline_service():
    from jarvis.memory.timeline import get_timeline_service
    return get_timeline_service()


def get_evidence_snapshot_service():
    from jarvis.memory.evidence_snapshot import get_evidence_snapshot_service as _get_ev
    return _get_ev()


def get_remediation_outcome_service():
    from jarvis.memory.outcomes import get_remediation_outcome_service as _get_outcomes
    return _get_outcomes()


def get_post_incident_learning_service():
    from jarvis.memory.learning import get_post_incident_learning_service as _get_learning
    return _get_learning()


_graph_repo = None
_engineering_context_service = None


def get_context_graph_repository():
    global _graph_repo
    if _graph_repo is None:
        from jarvis.graph.repository import PostgresContextGraphRepository
        _graph_repo = PostgresContextGraphRepository()
    return _graph_repo


def get_engineering_context_service():
    global _engineering_context_service
    if _engineering_context_service is None:
        from jarvis.graph.service import EngineeringContextService
        _engineering_context_service = EngineeringContextService(
            graph_repo=get_context_graph_repository(),
        )
    return _engineering_context_service


_dependency_safety_analyzer = None


def get_dependency_safety_analyzer():
    global _dependency_safety_analyzer
    if _dependency_safety_analyzer is None:
        from jarvis.graph.safety import DependencySafetyAnalyzer
        from jarvis.health.repository import HealthIntelligenceRepository
        _dependency_safety_analyzer = DependencySafetyAnalyzer(
            graph_repo=get_context_graph_repository(),
            health_repo=HealthIntelligenceRepository(),
        )
    return _dependency_safety_analyzer


_cross_environment_intelligence_service = None


def get_cross_environment_intelligence_service():
    global _cross_environment_intelligence_service
    if _cross_environment_intelligence_service is None:
        from jarvis.graph.cross_environment import CrossEnvironmentIntelligenceService
        from jarvis.health.repository import HealthIntelligenceRepository
        _cross_environment_intelligence_service = CrossEnvironmentIntelligenceService(
            graph_repo=get_context_graph_repository(),
            health_repo=HealthIntelligenceRepository(),
        )
    return _cross_environment_intelligence_service


_pre_change_repo = None
_pre_change_assessment_service = None


def get_pre_change_repository():
    global _pre_change_repo
    if _pre_change_repo is None:
        from jarvis.pre_change.repository import PostgresPreChangeRepository
        _pre_change_repo = PostgresPreChangeRepository()
    return _pre_change_repo


def get_pre_change_assessment_service():
    global _pre_change_assessment_service
    if _pre_change_assessment_service is None:
        from jarvis.graph.pre_change import PreChangeAssessmentService
        from jarvis.health.repository import HealthIntelligenceRepository
        from jarvis.memory.repository import PostgresIncidentMemoryRepository
        _pre_change_assessment_service = PreChangeAssessmentService(
            graph_repo=get_context_graph_repository(),
            health_repo=HealthIntelligenceRepository(),
            memory_repo=PostgresIncidentMemoryRepository(),
            pre_change_repo=get_pre_change_repository(),
        )
    return _pre_change_assessment_service


_post_change_repo = None


def get_post_change_repository():
    global _post_change_repo
    if _post_change_repo is None:
        from jarvis.learning.repository import PostgresPostChangeRepository
        _post_change_repo = PostgresPostChangeRepository()
    return _post_change_repo


_canary_repo = None


def get_canary_repository():
    global _canary_repo
    if _canary_repo is None:
        from jarvis.canary.repository import PostgresCanaryRolloutRepository
        _canary_repo = PostgresCanaryRolloutRepository()
    return _canary_repo


_cluster_telemetry_resolver = None


def get_cluster_telemetry_resolver():
    global _cluster_telemetry_resolver
    if _cluster_telemetry_resolver is None:
        from jarvis.canary.telemetry import ClusterTelemetryResolver
        cluster_repo = get_cluster_repository()
        _cluster_telemetry_resolver = ClusterTelemetryResolver(cluster_repo=cluster_repo)
    return _cluster_telemetry_resolver


_canary_coordinator = None


def get_canary_coordinator():
    global _canary_coordinator
    if _canary_coordinator is None:
        from jarvis.canary.coordinator import CanaryRolloutCoordinator
        from jarvis.canary.telemetry import CanaryTelemetryCollector
        exec_ctrl = getattr(_service, "_execution_controller", None) if _service else None
        tsm = _service.task_state_machine if _service else None
        resolver = get_cluster_telemetry_resolver()
        collector = CanaryTelemetryCollector(telemetry_resolver=resolver)
        _canary_coordinator = CanaryRolloutCoordinator(
            rollout_repo=get_canary_repository(),
            execution_controller=exec_ctrl,
            task_state_machine=tsm,
            telemetry_collector=collector,
            telemetry_resolver=resolver,
        )
    return _canary_coordinator


_multi_cluster_canary_coordinator = None


def get_multi_cluster_canary_coordinator():
    global _multi_cluster_canary_coordinator
    if _multi_cluster_canary_coordinator is None:
        from jarvis.canary.multi_cluster import MultiClusterCanaryCoordinator

        _multi_cluster_canary_coordinator = MultiClusterCanaryCoordinator(
            coordinator=get_canary_coordinator(),
            rollout_repo=get_canary_repository(),
            cluster_repository=get_cluster_repository(),
            telemetry_resolver=get_cluster_telemetry_resolver(),
            risk_engine=getattr(_service, "_risk_engine", None) if _service else None,
            policy_engine=getattr(_service, "_policy_engine", None) if _service else None,
            approval_service=getattr(_service, "_approval_service", None) if _service else None,
            simulation_service=getattr(_service, "_simulation_service", None) if _service else None,
            task_state_machine=getattr(_service, "_task_state_machine", None) if _service else None,
        )
    return _multi_cluster_canary_coordinator


def get_audit_lineage_service(
    coordinator=Depends(get_multi_cluster_canary_coordinator),
):
    from jarvis.audit.lineage import AuditLineageService
    from jarvis.db.session import SessionLocal

    return AuditLineageService(
        session_factory=SessionLocal,
        multi_cluster_coordinator=coordinator,
    )


# ---------------------------------------------------------------------------
# M10.2: Host Telemetry & Observable State Probing Dependencies
# ---------------------------------------------------------------------------

_host_repository = None
_host_observation_provider = None
_host_observation_service = None


def set_host_repository(repo) -> None:
    """Explicitly configure the host repository for testing or custom lifecycles."""
    global _host_repository
    _host_repository = repo


def reset_host_dependencies() -> None:
    """Reset host singletons for isolated test execution."""
    global _host_repository, _host_observation_provider, _host_observation_service
    global _host_discovery_repository, _host_discovery_service
    global _host_health_assessment_repository, _host_health_assessment_service
    global _host_incident_analysis_repository, _host_incident_analysis_service
    _host_repository = None
    _host_observation_provider = None
    _host_observation_service = None
    _host_discovery_repository = None
    _host_discovery_service = None
    _host_health_assessment_repository = None
    _host_health_assessment_service = None
    _host_incident_analysis_repository = None
    _host_incident_analysis_service = None



_host_discovery_repository = None
_host_discovery_service = None


def set_host_discovery_repository(repo) -> None:
    """Explicitly configure host discovery repository for testing."""
    global _host_discovery_repository
    _host_discovery_repository = repo


def set_host_discovery_service(service) -> None:
    """Explicitly configure host discovery service for testing."""
    global _host_discovery_service
    _host_discovery_service = service


def get_host_discovery_repository():
    """Retrieve host discovery repository (PostgreSQL default, InMemory fallback)."""
    global _host_discovery_repository
    if _host_discovery_repository is not None:
        return _host_discovery_repository
    import os
    repo_type = os.getenv("JARVIS_HOST_DISCOVERY_REPOSITORY_TYPE", "postgres").lower()
    if repo_type == "postgres":
        try:
            from jarvis.host.discovery_repository import PostgresHostDiscoveryRepository
            return PostgresHostDiscoveryRepository()
        except Exception:
            pass
    from jarvis.host.discovery_repository import InMemoryHostDiscoveryRepository
    return InMemoryHostDiscoveryRepository()


def get_host_discovery_service():
    """Retrieve singleton HostDiscoveryService."""
    global _host_discovery_service
    if _host_discovery_service is None:
        from jarvis.host.discovery import AgentBeaconHostDiscoveryProvider, SimulatedHostDiscoveryProvider
        from jarvis.host.discovery_service import HostDiscoveryService

        providers = {
            "simulated": SimulatedHostDiscoveryProvider(),
            "agent_beacon": AgentBeaconHostDiscoveryProvider(),
        }
        _host_discovery_service = HostDiscoveryService(
            discovery_repository=get_host_discovery_repository(),
            host_repository=get_host_repository(),
            providers=providers,
        )
    return _host_discovery_service



def get_host_repository():
    """Retrieve the authoritative host inventory repository."""
    global _host_repository
    if _host_repository is not None:
        return _host_repository
    import os
    provider = os.getenv("JARVIS_HOST_REPOSITORY_TYPE", "postgres").lower()
    if provider == "postgres":
        try:
            from jarvis.host.postgres_repository import PostgresHostRepository
            return PostgresHostRepository()
        except Exception:
            pass
    exec_ctrl = getattr(_service, "execution_controller", None) or getattr(_service, "_execution_controller", None)
    if exec_ctrl and hasattr(exec_ctrl, "_host_dispatcher") and exec_ctrl._host_dispatcher:
        return exec_ctrl._host_dispatcher._pre_dispatch_validator._host_resolver._repository
    from jarvis.application import AutoProvisioningHostRepository
    return AutoProvisioningHostRepository()


def get_host_resolver():
    """Retrieve the authoritative host target resolver."""
    exec_ctrl = getattr(_service, "execution_controller", None) or getattr(_service, "_execution_controller", None)
    if exec_ctrl and hasattr(exec_ctrl, "_host_dispatcher") and exec_ctrl._host_dispatcher:
        return exec_ctrl._host_dispatcher._pre_dispatch_validator._host_resolver
    from jarvis.host.resolver import HostResolver
    return HostResolver(get_host_repository())


def get_host_observation_provider():
    """
    Retrieve or create the host telemetry observation provider.

    Provider selection is driven by JARVIS_HOST_TELEMETRY_PROVIDER (default: simulated).
    When 'prometheus' is selected, JARVIS_PROMETHEUS_BASE_URL must be configured.

    Simulated provider is always available and is the safe default for local
    development and existing test deployments.
    """
    global _host_observation_provider
    if _host_observation_provider is None:
        from jarvis.host.config import get_host_telemetry_config
        cfg = get_host_telemetry_config()
        if cfg.provider == "prometheus":
            from jarvis.host.prometheus_provider import PrometheusHostObservationProvider
            import logging
            _logger = logging.getLogger("jarvis.api.dependencies")
            if not cfg.prometheus.is_configured:
                _logger.error(
                    "JARVIS_HOST_TELEMETRY_PROVIDER=prometheus but "
                    "JARVIS_PROMETHEUS_BASE_URL is not set. "
                    "Falling back to simulated provider to preserve service availability."
                )
                from jarvis.host.observation import SimulatedHostObservationProvider
                _host_observation_provider = SimulatedHostObservationProvider()
            else:
                _logger.info(
                    "Host telemetry: selecting Prometheus provider (base_url configured)."
                )
                _host_observation_provider = PrometheusHostObservationProvider(cfg.prometheus)
        else:
            from jarvis.host.observation import SimulatedHostObservationProvider
            _host_observation_provider = SimulatedHostObservationProvider()
    return _host_observation_provider


def get_host_observation_service():
    """Retrieve the singleton HostObservationService."""
    global _host_observation_service
    if _host_observation_service is None:
        from jarvis.host.observation import HostObservationService
        _host_observation_service = HostObservationService(
            host_resolver=get_host_resolver(),
            provider=get_host_observation_provider(),
            audit_repository=get_audit_repository(),
        )
    return _host_observation_service


_host_health_assessment_repository = None


def set_host_health_assessment_repository(repo) -> None:
    """Explicitly configure host health assessment repository for testing."""
    global _host_health_assessment_repository
    _host_health_assessment_repository = repo


def get_host_health_assessment_repository():
    """Retrieve the singleton HostHealthAssessmentRepository."""
    global _host_health_assessment_repository
    if _host_health_assessment_repository is None:
        from jarvis.host.health_repository import PostgresHostHealthAssessmentRepository
        _host_health_assessment_repository = PostgresHostHealthAssessmentRepository()
    return _host_health_assessment_repository


_host_health_assessment_service = None


def set_host_health_assessment_service(service) -> None:
    """Explicitly configure host health assessment service for testing."""
    global _host_health_assessment_service
    _host_health_assessment_service = service


def get_host_health_assessment_service():
    """Retrieve the singleton HostHealthAssessmentService."""
    global _host_health_assessment_service
    if _host_health_assessment_service is None:
        from jarvis.graph.repository import PostgresContextGraphRepository
        from jarvis.host.health_service import HostHealthAssessmentService
        from jarvis.memory.repository import PostgresIncidentMemoryRepository

        _host_health_assessment_service = HostHealthAssessmentService(
            host_repository=get_host_repository(),
            observation_service=get_host_observation_service(),
            assessment_repository=get_host_health_assessment_repository(),
            graph_repository=PostgresContextGraphRepository(),
            incident_memory_repository=PostgresIncidentMemoryRepository(),
        )
    return _host_health_assessment_service


_host_incident_analysis_repository = None


def set_host_incident_analysis_repository(repo) -> None:
    """Explicitly configure host incident analysis repository for testing."""
    global _host_incident_analysis_repository
    _host_incident_analysis_repository = repo


def get_host_incident_analysis_repository():
    """Retrieve the singleton HostIncidentAnalysisRepository."""
    global _host_incident_analysis_repository
    if _host_incident_analysis_repository is None:
        from jarvis.host.incident_repository import PostgresHostIncidentAnalysisRepository
        _host_incident_analysis_repository = PostgresHostIncidentAnalysisRepository()
    return _host_incident_analysis_repository


_host_incident_analysis_service = None


def set_host_incident_analysis_service(service) -> None:
    """Explicitly configure host incident analysis service for testing."""
    global _host_incident_analysis_service
    _host_incident_analysis_service = service


def get_host_incident_analysis_service():
    """Retrieve the singleton HostIncidentAnalysisService."""
    global _host_incident_analysis_service
    if _host_incident_analysis_service is None:
        from jarvis.graph.repository import PostgresContextGraphRepository
        from jarvis.host.incident_service import HostIncidentAnalysisService
        from jarvis.memory.repository import PostgresIncidentMemoryRepository

        _host_incident_analysis_service = HostIncidentAnalysisService(
            host_repository=get_host_repository(),
            observation_service=get_host_observation_service(),
            health_service=get_host_health_assessment_service(),
            analysis_repository=get_host_incident_analysis_repository(),
            graph_repository=PostgresContextGraphRepository(),
            memory_repository=PostgresIncidentMemoryRepository(),
        )
    return _host_incident_analysis_service


_incident_lifecycle_repository = None


def set_incident_lifecycle_repository(repo) -> None:
    """Explicitly configure incident lifecycle repository for testing."""
    global _incident_lifecycle_repository
    _incident_lifecycle_repository = repo


def get_incident_lifecycle_repository():
    """Retrieve the singleton IncidentLifecycleRepository."""
    global _incident_lifecycle_repository
    if _incident_lifecycle_repository is None:
        from jarvis.incident.repository import PostgresIncidentLifecycleRepository
        _incident_lifecycle_repository = PostgresIncidentLifecycleRepository()
    return _incident_lifecycle_repository


_incident_lifecycle_coordinator = None


def set_incident_lifecycle_coordinator(coord) -> None:
    """Explicitly configure incident lifecycle coordinator for testing."""
    global _incident_lifecycle_coordinator
    _incident_lifecycle_coordinator = coord


def get_incident_lifecycle_coordinator():
    """Retrieve the singleton IncidentLifecycleCoordinator."""
    global _incident_lifecycle_coordinator
    if _incident_lifecycle_coordinator is None:
        from jarvis.incident.coordinator import IncidentLifecycleCoordinator
        from jarvis.memory.learning import PostIncidentLearningService
        from jarvis.recovery.repository import PostgresRecoveryRepository

        _incident_lifecycle_coordinator = IncidentLifecycleCoordinator(
            lifecycle_repository=get_incident_lifecycle_repository(),
            observation_service=get_host_observation_service(),
            analysis_service=get_host_incident_analysis_service(),
            remediation_service=get_remediation_service(),
            learning_service=PostIncidentLearningService(),
            recovery_repository=PostgresRecoveryRepository(),
        )
    return _incident_lifecycle_coordinator