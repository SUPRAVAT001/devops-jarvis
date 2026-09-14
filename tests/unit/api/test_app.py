from fastapi.testclient import TestClient
import pytest
import jwt
from fastapi.testclient import TestClient
from jarvis.api.app import app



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

def test_create_task_uses_authenticated_tenant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    response = client.post(
        "/api/v1/tasks",
        headers={"Authorization": f"Bearer {make_token()}"},
        json={
            "prompt": "Deploy nginx version stable",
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
            "prompt": "Deploy nginx version stable",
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