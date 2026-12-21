from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable

import jwt
from fastapi import Depends, Query, Request
from pwdlib import PasswordHash

from app.core.config import get_settings
from app.core.errors import AppError

password_hash = PasswordHash.recommended()  
UNUSABLE_PASSWORD_MARKER = "!"


def hash_password(plain_password: str) -> str:
    return password_hash.hash(plain_password)


def verify_password(plain_password: str, stored_hash: str) -> bool:
    if not stored_hash or stored_hash == UNUSABLE_PASSWORD_MARKER:
        return False
    return password_hash.verify(plain_password, stored_hash)


@dataclass(frozen=True)
class AuthUser:
    user_id: str
    role: str
    actor_id: str | None = None  


def create_access_token(
    user_id: str,
    role: str,
    actor_id: str | None = None,
    expires_minutes: int | None = None,
) -> str:
    settings = get_settings()
    expire_delta = timedelta(minutes=expires_minutes or settings.jwt_expire_minutes)
    now = datetime.now(timezone.utc)
    payload = {
        "sub": user_id,
        "role": role,
        "actor_id": actor_id or user_id,
        "iat": int(now.timestamp()),
        "exp": int((now + expire_delta).timestamp()),
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def _extract_bearer_token(request: Request, query_token: str | None) -> str:
    auth_header = request.headers.get("Authorization")
    if auth_header:
        parts = auth_header.split(" ", 1)
        if len(parts) == 2 and parts[0].lower() == "bearer" and parts[1].strip():
            return parts[1].strip()
        raise AppError(401, "INVALID_AUTH_HEADER", "Use 'Authorization: Bearer <token>'.")
    
    if query_token:
        return query_token
    raise AppError(401, "MISSING_TOKEN", "Authentication token is required.")


async def get_current_user(
    request: Request,
    token: str | None = Query(default=None, include_in_schema=False),
) -> AuthUser:
    settings = get_settings()
    raw_token = _extract_bearer_token(request, token)
    try:
        payload = jwt.decode(
            raw_token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "role", "exp"]},
        )
    except jwt.ExpiredSignatureError:
        raise AppError(401, "TOKEN_EXPIRED", "Authentication token has expired.")
    except jwt.InvalidTokenError:
        raise AppError(401, "INVALID_TOKEN", "Authentication token is invalid.")

    return AuthUser(
        user_id=str(payload["sub"]),
        role=str(payload["role"]),
        actor_id=str(payload.get("actor_id") or payload["sub"]),
    )


def require_roles(*allowed_roles: str) -> Callable:
    async def _checker(user: AuthUser = Depends(get_current_user)) -> AuthUser:
        if user.role not in allowed_roles:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Role '{user.role}' cannot access this resource.",
            )
        return user

    return _checker