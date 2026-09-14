from jarvis.application import create_m1_service
from jarvis.orchestration.service import M1OrchestrationService
from jarvis.tasks.state_machine import TaskStateMachine
from jarvis.audit.repository import PostgresAuditRepository
from jarvis.llm.mock import MockIntentProvider
from jarvis.llm.provider import IntentProvider
_service = create_m1_service()

_intent_provider = MockIntentProvider()


def get_intent_provider() -> IntentProvider:
    return _intent_provider


def get_m1_service() -> M1OrchestrationService:
    return _service


def get_task_state_machine() -> TaskStateMachine:
    return _service.task_state_machine

def get_audit_repository() -> PostgresAuditRepository:
    return PostgresAuditRepository()

