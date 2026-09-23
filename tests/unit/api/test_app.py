from fastapi.testclient import TestClient
import pytest
import jwt
from fastapi.testclient import TestClient
from jarvis.api.app import app
from unittest.mock import AsyncMock, MagicMock

from jarvis.api.app import app
from jarvis.api.dependencies import get_intent_provider, get_m1_service
from jarvis.domain.intent import IntentSchema



client = TestClient(app)
SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def test_health_returns_ok() -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "version": "0.1.0",
    }

def make_token() -> str:
    return jwt.encode(
        {
            "sub": "user-123",
            "tenant_id": "tenant-456",
        },
        SECRET,
        algorithm="HS256",
    )


def test_auth_check_without_token_returns_401(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    response = client.get("/api/v1/auth-check")

    assert response.status_code == 401


def test_auth_check_with_invalid_token_returns_401(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    response = client.get(
        "/api/v1/auth-check",
        headers={"Authorization": "Bearer invalid-token"},
    )

    assert response.status_code == 401


def test_auth_check_with_valid_token_returns_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    response = client.get(
        "/api/v1/auth-check",
        headers={"Authorization": f"Bearer {make_token()}"},
    )

    assert response.status_code == 200
    assert response.json() == {
        "user_id": "user-123",
        "tenant_id": "tenant-456",
    }

def test_create_task_parses_prompt_and_calls_orchestration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    intent_provider = MagicMock()
    intent_provider.complete = AsyncMock()
    intent_provider.complete.return_value = IntentSchema(
        request_id="request-from-provider",
        tenant_id="tenant-456",
        user_id="user-123",
        action="deploy",
        service="nginx",
        environment="development",
        version="stable",
        replicas=1,
    )

    orchestration_service = MagicMock()
    orchestration_service.process.return_value = MagicMock(
        intent=intent_provider.complete.return_value,
    )

    app.dependency_overrides[get_intent_provider] = lambda: intent_provider
    app.dependency_overrides[get_m1_service] = lambda: orchestration_service

    try:
        response = client.post(
            "/api/v1/tasks",
            headers={"Authorization": f"Bearer {make_token()}"},
            json={
                "prompt": "Deploy nginx version stable to development",
                "context": {
                    "namespace": "development",
                    "environment": "development",
                },
            },
        )

        assert response.status_code == 200

        body = response.json()

        assert body["status"] == "RECEIVED"
        assert body["task_id"]
        assert body["correlation_id"] == body["task_id"]

        intent_provider.complete.assert_awaited_once_with(
            "Deploy nginx version stable to development",
            IntentSchema,
        )

        processed_intent = orchestration_service.process.call_args.args[0]

        assert processed_intent.action == "deploy"
        assert processed_intent.service == "nginx"
        assert processed_intent.environment == "development"
        assert processed_intent.version == "stable"
        assert processed_intent.replicas == 1

        assert processed_intent.tenant_id == "tenant-456"
        assert processed_intent.user_id == "user-123"
        assert processed_intent.request_id == body["task_id"]
    finally:
        app.dependency_overrides.clear()

def make_token_for(tenant_id: str) -> str:
    return jwt.encode(
        {
            "sub": "user-123",
            "tenant_id": tenant_id,
        },
        SECRET,
        algorithm="HS256",
    )


def test_get_task_cannot_cross_tenant_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    create_response = client.post(
        "/api/v1/tasks",
        headers={
            "Authorization": f"Bearer {make_token_for('tenant-a')}",
        },
        json={
            "prompt": "Deploy nginx version stable to development",
            "context": {
                "namespace": "development",
                "environment": "development",
            },
        },
    )

    assert create_response.status_code == 200

    task_id = create_response.json()["task_id"]

    response = client.get(
        f"/api/v1/tasks/{task_id}",
        headers={
            "Authorization": f"Bearer {make_token_for('tenant-b')}",
        },
    )

    assert response.status_code == 404
    assert response.json() == {"detail": "Task not found."}

def test_application_startup_recovers_interrupted_tasks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recovery_calls: list[str] = []

    monkeypatch.setattr(
        "jarvis.api.app.recover_interrupted_tasks",
        lambda: recovery_calls.append("called"),
    )

    with TestClient(app):
        pass

    assert recovery_calls == ["called"]
