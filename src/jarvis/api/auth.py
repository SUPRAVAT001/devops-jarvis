import os
from dataclasses import dataclass

import jwt
from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer


@dataclass(frozen=True)
class AuthenticatedContext:
    user_id: str
    tenant_id: str
    roles: tuple[str, ...] = ("operator",)

    def has_role(self, role: str) -> bool:
        return role in self.roles or "admin" in self.roles


security = HTTPBearer()


_DEV_SECRET = "devops-jarvis-development-secret-key-32-bytes-minimum"


def get_jwt_secret() -> str:
    """Return the JWT signing secret.

    In development (no JARVIS_JWT_SECRET set) we fall back to the same
    constant used by create_token() in app.py so the UI can operate
    without requiring pre-set environment variables.
    Production deployments MUST set JARVIS_JWT_SECRET explicitly.
    """
    return os.getenv("JARVIS_JWT_SECRET", _DEV_SECRET)


def get_authenticated_context(
    credentials: HTTPAuthorizationCredentials = Depends(security),
) -> AuthenticatedContext:
    try:
        payload = jwt.decode(
            credentials.credentials,
            get_jwt_secret(),
            algorithms=["HS256"],
        )
    except jwt.PyJWTError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication token.",
        ) from exc

    user_id = payload.get("sub")
    tenant_id = payload.get("tenant_id")

    if not isinstance(user_id, str) or not user_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token is missing subject.",
        )

    if not isinstance(tenant_id, str) or not tenant_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token is missing tenant_id.",
        )

    roles_payload = payload.get("roles") or payload.get("role")
    if isinstance(roles_payload, list):
        roles = tuple(str(r) for r in roles_payload)
    elif isinstance(roles_payload, str):
        roles = (roles_payload,)
    else:
        roles = ("operator",)

    return AuthenticatedContext(
        user_id=user_id,
        tenant_id=tenant_id,
        roles=roles,
    )