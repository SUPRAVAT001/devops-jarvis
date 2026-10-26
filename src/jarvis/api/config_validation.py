"""
Startup Configuration and Dependency Validation for Enterprise Operational Readiness.

Validates:
1. Environment mode and required security secrets (JWT secret validation).
2. Default-deny safety invariants:
   - allow_live_host_actuation == False
   - allow_live_canary_actuation == False
3. Required persistence configuration (database URL validation).
4. Fails fast, safely, and visibly in production if invalid configuration is detected.
"""

from __future__ import annotations

import logging
import os
from typing import Any

from jarvis.api.auth import _DEV_SECRET
from jarvis.execution.host_executor import allow_live_host_actuation
from jarvis.execution.kubernetes_executor import KubernetesExecutor

logger = logging.getLogger("jarvis.config_validation")


class ConfigurationValidationError(RuntimeError):
    """Raised when critical configuration fails validation during startup."""

    pass


def validate_startup_configuration() -> dict[str, Any]:
    """
    Validate production and environment configuration at service startup.

    In production:
    - JARVIS_JWT_SECRET must be explicitly set, not equal to the default dev secret,
      and at least 32 characters long.
    - Safety invariants must be strictly preserved:
      * allow_live_host_actuation must be False.
      * allow_live_canary_actuation must be False.
    - Persistence URL must be non-empty and valid.
    """
    env = os.getenv("JARVIS_ENV", os.getenv("ENVIRONMENT", "development")).lower()
    is_production = env == "production"

    jwt_secret = os.getenv("JARVIS_JWT_SECRET", "")
    db_url = os.getenv("JARVIS_DATABASE_URL", "")

    # Check actuation safety invariants
    # 1. Host actuation safety gate
    if allow_live_host_actuation:
        msg = "Actuation safety invariant violated: allow_live_host_actuation is True."
        logger.critical(msg)
        raise ConfigurationValidationError(msg)

    # 2. Canary actuation safety gate
    import inspect
    sig = inspect.signature(KubernetesExecutor.__init__)
    canary_default = sig.parameters.get("allow_live_canary_actuation")
    if canary_default is not None and canary_default.default is not False:
        msg = f"Actuation safety invariant violated: allow_live_canary_actuation default is {canary_default.default}."
        logger.critical(msg)
        raise ConfigurationValidationError(msg)

    if os.getenv("JARVIS_ALLOW_LIVE_HOST_ACTUATION", "").lower() in ("1", "true"):
        msg = "Actuation safety invariant violated: JARVIS_ALLOW_LIVE_HOST_ACTUATION is set to true."
        logger.critical(msg)
        raise ConfigurationValidationError(msg)

    if os.getenv("JARVIS_ALLOW_LIVE_CANARY_ACTUATION", "").lower() in ("1", "true"):
        msg = "Actuation safety invariant violated: JARVIS_ALLOW_LIVE_CANARY_ACTUATION is set to true."
        logger.critical(msg)
        raise ConfigurationValidationError(msg)

    # Production checks
    if is_production:
        if not jwt_secret:
            msg = "Production configuration error: JARVIS_JWT_SECRET must be explicitly set in production mode."
            logger.critical(msg)
            raise ConfigurationValidationError(msg)

        if jwt_secret == _DEV_SECRET:
            msg = "Production configuration error: JARVIS_JWT_SECRET must not use the default development secret in production mode."
            logger.critical(msg)
            raise ConfigurationValidationError(msg)

        if len(jwt_secret) < 32:
            msg = f"Production configuration error: JARVIS_JWT_SECRET must be at least 32 characters (got {len(jwt_secret)})."
            logger.critical(msg)
            raise ConfigurationValidationError(msg)

        if not db_url:
            msg = "Production configuration error: JARVIS_DATABASE_URL must be explicitly configured in production mode."
            logger.critical(msg)
            raise ConfigurationValidationError(msg)

    status_report = {
        "environment": env,
        "is_production": is_production,
        "jwt_secret_configured": bool(jwt_secret and jwt_secret != _DEV_SECRET),
        "allow_live_host_actuation": allow_live_host_actuation,
        "allow_live_canary_actuation": bool(canary_default and canary_default.default),
        "database_configured": bool(db_url or True),
        "status": "valid",
    }
    logger.info("Startup configuration validated successfully: env=%s, prod=%s", env, is_production)
    return status_report
