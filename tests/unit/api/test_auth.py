import jwt
import pytest
from fastapi import HTTPException
from fastapi.security import HTTPAuthorizationCredentials

from jarvis.api.auth import get_authenticated_context


SECRET = "test-secret-for-jarvis-jwt-tests-32-bytes-min"


def credentials_for(payload: dict) -> HTTPAuthorizationCredentials:
    token = jwt.encode(payload, SECRET, algorithm="HS256")
    return HTTPAuthorizationCredentials(
        scheme="Bearer",
        credentials=token,
    )


def test_valid_token_returns_authenticated_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    credentials = credentials_for(
        {
            "sub": "user-123",
            "tenant_id": "tenant-456",
        }
    )

    context = get_authenticated_context(credentials)

    assert context.user_id == "user-123"
    assert context.tenant_id == "tenant-456"


def test_invalid_token_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    credentials = HTTPAuthorizationCredentials(
        scheme="Bearer",
        credentials="invalid-token",
    )

    with pytest.raises(HTTPException) as exc_info:
        get_authenticated_context(credentials)

    assert exc_info.value.status_code == 401


def test_missing_tenant_id_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JARVIS_JWT_SECRET", SECRET)

    credentials = credentials_for({"sub": "user-123"})

    with pytest.raises(HTTPException) as exc_info:
        get_authenticated_context(credentials)

    assert exc_info.value.status_code == 401

def test_missing_jwt_secret_uses_dev_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When JARVIS_JWT_SECRET is unset the dev fallback is used.

    A token signed with a *different* secret (or an arbitrary string) must
    still be rejected with 401 — the fallback must not open a security hole.
    Production deployments should always set JARVIS_JWT_SECRET explicitly.
    """
    monkeypatch.delenv("JARVIS_JWT_SECRET", raising=False)

    credentials = HTTPAuthorizationCredentials(
        scheme="Bearer",
        credentials="not-a-valid-jwt",
    )

    # Must raise 401, not crash with RuntimeError
    with pytest.raises(HTTPException) as exc_info:
        get_authenticated_context(credentials)

    assert exc_info.value.status_code == 401