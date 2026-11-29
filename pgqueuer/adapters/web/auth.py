from __future__ import annotations

import os
import secrets
from collections.abc import Callable

try:
    from fastapi import Depends, HTTPException
    from fastapi.security import HTTPBasic, HTTPBasicCredentials
except ImportError as e:
    raise ImportError(
        "fastapi is required for this module. Install with: pip install pgqueuer[web]"
    ) from e


def user_env() -> str:
    return "PGQUEUER_WEB_USER"


def password_env() -> str:
    return "PGQUEUER_WEB_PASSWORD"


def create_basic_auth_dependency() -> Callable[[HTTPBasicCredentials], None] | None:
    """HTTP Basic auth dependency from env vars, or None when auth is not configured."""
    user = os.environ.get(user_env())
    password = os.environ.get(password_env())
    if not user or not password:
        return None

    security = HTTPBasic()

    def verify(credentials: HTTPBasicCredentials = Depends(security)) -> None:
        username_ok = secrets.compare_digest(credentials.username.encode(), user.encode())
        password_ok = secrets.compare_digest(credentials.password.encode(), password.encode())
        if not (username_ok and password_ok):
            raise HTTPException(
                status_code=401,
                detail="Invalid credentials",
                headers={"WWW-Authenticate": "Basic"},
            )

    return verify
