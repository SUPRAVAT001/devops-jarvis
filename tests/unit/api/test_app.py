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


def test_get_approval_returns_details(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    from jarvis.api.dependencies import get_approval_service
    from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
    from datetime import datetime, timedelta, timezone

    mock_approval_svc = MagicMock()
    mock_approval = ApprovalRequest(
        approval_id="appr-123",
        task_id="task-123",
        action_id="act-123",
        tenant_id="tenant-456",
        requester_id="user-123",
        reason="Production deployment",
        status=ApprovalStatus.PENDING,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=2),
    )
    mock_approval_svc.get.return_value = mock_approval

    app.dependency_overrides[get_approval_service] = lambda: mock_approval_svc

    try:
        response = client.get(
            "/api/v1/approvals/appr-123",
            headers={"Authorization": f"Bearer {make_token()}"},
        )
        assert response.status_code == 200
        data = response.json()
        assert data["approval_id"] == "appr-123"
        assert data["status"] == "pending"
        assert data["task_id"] == "task-123"
        mock_approval_svc.get.assert_called_once_with(
            "appr-123",
            tenant_id="tenant-456",
        )
    finally:
        app.dependency_overrides.clear()


def test_get_approval_returns_404_for_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    from jarvis.api.dependencies import get_approval_service

    mock_approval_svc = MagicMock()
    mock_approval_svc.get.side_effect = KeyError("Not found")

    app.dependency_overrides[get_approval_service] = lambda: mock_approval_svc

    try:
        response = client.get(
            "/api/v1/approvals/appr-unknown",
            headers={"Authorization": f"Bearer {make_token()}"},
        )
        assert response.status_code == 404
        assert response.json() == {"detail": "Approval not found."}
    finally:
        app.dependency_overrides.clear()


def test_approve_task_calls_resume_and_returns_task_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    from jarvis.api.dependencies import (
        get_approval_service,
        get_orchestration_service,
        get_task_state_machine,
    )
    from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
    from jarvis.domain.task import Task, TaskState
    from datetime import datetime, timedelta, timezone

    mock_approval_svc = MagicMock()
    approved_req = ApprovalRequest(
        approval_id="appr-123",
        task_id="task-123",
        action_id="act-123",
        tenant_id="tenant-456",
        requester_id="user-123",
        reason="Production deployment",
        status=ApprovalStatus.APPROVED,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=2),
    )
    mock_approval_svc.approve.return_value = approved_req

    mock_orchestration_svc = MagicMock()
    mock_tsm = MagicMock()
    mock_tsm.get_task.return_value = Task(
        task_id="task-123",
        tenant_id="tenant-456",
        user_id="user-123",
        state=TaskState.SUCCESS,
        current_step="SUCCESS",
    )

    app.dependency_overrides[get_approval_service] = lambda: mock_approval_svc
    app.dependency_overrides[get_orchestration_service] = lambda: mock_orchestration_svc
    app.dependency_overrides[get_task_state_machine] = lambda: mock_tsm

    try:
        response = client.post(
            "/api/v1/approvals/appr-123/approve",
            headers={"Authorization": f"Bearer {make_token()}"},
            json={
                "approver_id": "approver-789",
                "comment": "Looks good, deploy to prod.",
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert data["task_id"] == "task-123"
        assert data["status"] == "success"

        mock_approval_svc.approve.assert_called_once_with(
            approval_id="appr-123",
            approver_id="approver-789",
            comment="Looks good, deploy to prod.",
            tenant_id="tenant-456",
        )
        mock_orchestration_svc.resume_approved_task.assert_called_once_with(
            task_id="task-123",
            tenant_id="tenant-456",
            approval=approved_req,
        )
    finally:
        app.dependency_overrides.clear()


def test_reject_task_marks_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    from jarvis.api.dependencies import (
        get_approval_service,
        get_orchestration_service,
        get_task_state_machine,
    )
    from jarvis.domain.approval import ApprovalRequest, ApprovalStatus
    from jarvis.domain.task import Task, TaskState
    from datetime import datetime, timedelta, timezone

    mock_approval_svc = MagicMock()
    rejected_req = ApprovalRequest(
        approval_id="appr-123",
        task_id="task-123",
        action_id="act-123",
        tenant_id="tenant-456",
        requester_id="user-123",
        reason="Production deployment",
        status=ApprovalStatus.REJECTED,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=2),
    )
    mock_approval_svc.reject.return_value = rejected_req

    mock_orchestration_svc = MagicMock()
    mock_tsm = MagicMock()
    mock_tsm.get_task.return_value = Task(
        task_id="task-123",
        tenant_id="tenant-456",
        user_id="user-123",
        state=TaskState.REJECTED,
        current_step="REJECTED",
    )

    app.dependency_overrides[get_approval_service] = lambda: mock_approval_svc
    app.dependency_overrides[get_orchestration_service] = lambda: mock_orchestration_svc
    app.dependency_overrides[get_task_state_machine] = lambda: mock_tsm

    try:
        response = client.post(
            "/api/v1/approvals/appr-123/reject",
            headers={"Authorization": f"Bearer {make_token()}"},
            json={
                "approver_id": "approver-789",
                "comment": "Freezing changes ahead of peak traffic.",
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert data["task_id"] == "task-123"
        assert data["status"] == "rejected"

        mock_approval_svc.reject.assert_called_once_with(
            approval_id="appr-123",
            approver_id="approver-789",
            comment="Freezing changes ahead of peak traffic.",
            tenant_id="tenant-456",
        )
        mock_orchestration_svc.resume_rejected_task.assert_called_once_with(
            task_id="task-123",
            tenant_id="tenant-456",
            reason="Freezing changes ahead of peak traffic.",
        )
    finally:
        app.dependency_overrides.clear()

