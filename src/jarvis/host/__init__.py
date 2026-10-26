"""
DevOps Jarvis — Host Identity, Inventory, Resolution, Authorization, Transport, and Signed Lineage (M10.1C, M10.1D).
"""

from jarvis.domain.host import (
    AmbiguousHostError,
    Host,
    HostAvailabilityStatus,
    HostCapabilities,
    HostDisabledError,
    HostEnvironment,
    HostEnvironmentProvenance,
    HostEnvironmentProvenanceSource,
    HostError,
    HostLifecycleStatus,
    HostNotFoundError,
    HostPlatform,
    HostUnauthorizedError,
    HostUnavailableError,
    InvalidHostConfigurationError,
    OSFamily,
    StaleInventoryError,
    SupervisorType,
)
from jarvis.host.audit import (
    HostAuditLineageSigner,
    HostAuditLineageVerifier,
    HostAuditSignatureEnvelope,
    HostAuditVerificationResult,
    HostAuditVerificationStatus,
    canonicalize_host_audit_payload,
)
from jarvis.host.authorization import (
    HostAuthorizationDecision,
    HostAuthorizationEvaluator,
    HostAuthorizationRequest,
)
from jarvis.host.dispatcher import (
    GovernedHostDispatcher,
    GovernedHostExecutionResult,
)
from jarvis.host.pre_dispatch import (
    PreDispatchContractRequest,
    PreDispatchValidator,
    PreDispatchVerificationResult,
)
from jarvis.host.repository import (
    HostRepository,
    InMemoryHostRepository,
)
from jarvis.host.resolver import (
    HostResolutionRequest,
    HostResolutionResult,
    HostResolver,
)
from jarvis.host.transport import (
    HostTransportAdapter,
    HostTransportRequest,
    HostTransportResult,
    HostTransportStatus,
    ObservedServiceState,
    SimulatedHostTransportAdapter,
)

from jarvis.host.observation import (
    HostObservationProvider,
    HostObservationService,
    SimulatedHostObservationProvider,
)

from jarvis.domain.host_health import (
    HostDependencyImpact,
    HostHealthAssessment,
    HostHealthClassification,
    HostHealthRecommendation,
    HostHealthSignal,
    HostHistoricalIncidentRef,
    SignalStatus,
)
from jarvis.host.health_repository import (
    HostHealthAssessmentRepository,
    HostHealthStorageUnavailableError,
    InMemoryHostHealthAssessmentRepository,
    PostgresHostHealthAssessmentRepository,
)
from jarvis.host.health_service import (
    HostHealthAssessmentService,
    HostHealthEngine,
)

from jarvis.domain.host_incident import (
    HostIncidentAnalysis,
    HostIncidentAnalysisStatus,
    HostIncidentEvidenceRef,
    HostIncidentHypothesis,
    HostIncidentHypothesisStatus,
    HostIncidentInvestigationStep,
    HostIncidentTimelineEvent,
)
from jarvis.host.incident_repository import (
    HostIncidentAnalysisRepository,
    HostIncidentStorageUnavailableError,
    InMemoryHostIncidentAnalysisRepository,
    PostgresHostIncidentAnalysisRepository,
)
from jarvis.host.incident_service import (
    HostIncidentAnalysisService,
    HostIncidentCorrelationEngine,
)

__all__ = [
    "AmbiguousHostError",
    "GovernedHostDispatcher",
    "GovernedHostExecutionResult",
    "Host",
    "HostAuditLineageSigner",
    "HostAuditLineageVerifier",
    "HostAuditSignatureEnvelope",
    "HostAuditVerificationResult",
    "HostAuditVerificationStatus",
    "HostAuthorizationDecision",
    "HostAuthorizationEvaluator",
    "HostAuthorizationRequest",
    "HostAvailabilityStatus",
    "HostCapabilities",
    "HostDependencyImpact",
    "HostDisabledError",
    "HostEnvironment",
    "HostEnvironmentProvenance",
    "HostEnvironmentProvenanceSource",
    "HostError",
    "HostHealthAssessment",
    "HostHealthAssessmentRepository",
    "HostHealthAssessmentService",
    "HostHealthClassification",
    "HostHealthEngine",
    "HostHealthRecommendation",
    "HostHealthSignal",
    "HostHealthStorageUnavailableError",
    "HostHistoricalIncidentRef",
    "HostIncidentAnalysis",
    "HostIncidentAnalysisRepository",
    "HostIncidentAnalysisService",
    "HostIncidentAnalysisStatus",
    "HostIncidentCorrelationEngine",
    "HostIncidentEvidenceRef",
    "HostIncidentHypothesis",
    "HostIncidentHypothesisStatus",
    "HostIncidentInvestigationStep",
    "HostIncidentStorageUnavailableError",
    "HostIncidentTimelineEvent",
    "HostLifecycleStatus",
    "HostNotFoundError",
    "HostObservationProvider",
    "HostObservationService",
    "HostPlatform",
    "HostRepository",
    "HostResolutionRequest",
    "HostResolutionResult",
    "HostResolver",
    "HostTransportAdapter",
    "HostTransportRequest",
    "HostTransportResult",
    "HostTransportStatus",
    "HostUnauthorizedError",
    "HostUnavailableError",
    "InMemoryHostHealthAssessmentRepository",
    "InMemoryHostIncidentAnalysisRepository",
    "InMemoryHostRepository",
    "InvalidHostConfigurationError",
    "OSFamily",
    "ObservedServiceState",
    "PostgresHostHealthAssessmentRepository",
    "PostgresHostIncidentAnalysisRepository",
    "PreDispatchContractRequest",
    "PreDispatchValidator",
    "PreDispatchVerificationResult",
    "SignalStatus",
    "SimulatedHostObservationProvider",
    "SimulatedHostTransportAdapter",
    "StaleInventoryError",
    "SupervisorType",
    "canonicalize_host_audit_payload",
]
