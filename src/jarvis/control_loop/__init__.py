"""
M3 Phase 4 — Continuous Autonomous SRE Control Loop.

Provides:
- Typed control-loop event envelope
- PostgreSQL-backed durable work queue (OperationalWorkQueue)
- Event consumer / worker (ControlLoopWorker)
- Metrics instrumentation
- Safe API endpoints for status, events, and dead-letters

Architectural invariant:
  The event-driven layer ORCHESTRATES existing capabilities.
  It must never duplicate business rules from:
    TaskStateMachine, RiskEngine, PolicyEngine, ApprovalService,
    SimulationService, ExecutionController, RemediationBridge,
    RecoveryEvaluator, RoutingEngine, FailoverLoopProtection.
"""
