import os
from dataclasses import dataclass

import jwt
from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer


@dataclass(frozen=True)
class AuthenticatedContext:
    user_id: str
    tenant_id: str


security = HTTPBearer()


def get_jwt_secret() -> str:
    secret = os.getenv("JARVIS_JWT_SECRET")

    if not secret:
        raise RuntimeError("JARVIS_JWT_SECRET is not configured.")

    return secret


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

    return AuthenticatedContext(
        user_id=user_id,
        tenant_id=tenant_id,
    )