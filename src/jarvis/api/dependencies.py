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


_canary_coordinator = None


def get_canary_coordinator():
    global _canary_coordinator
    if _canary_coordinator is None:
        from jarvis.canary.coordinator import CanaryRolloutCoordinator
        _canary_coordinator = CanaryRolloutCoordinator(
            rollout_repo=get_canary_repository(),
        )
    return _canary_coordinator