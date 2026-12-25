"""Login with an opaque token (Web О3.1) and the current user of a request (О3.2).

The token is 32 random bytes; the server keeps only its SHA-256 in auth_session, so both
instances check it in the shared database and logout destroys the record.
"""

import hashlib
import secrets
import uuid
from dataclasses import dataclass
from datetime import datetime

from ..core import config, db
from ..core.problems import Problem
from ..domain import events
from ..models.generated import LoginRequest
from ..repositories import users
from . import outbox


@dataclass(frozen=True)
class User:
    id: str
    login: str
    name: str
    role: str
    auth_session_id: str
    expires_at: datetime


def hash_secret(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def unauthorized(detail: str) -> Problem:
    return Problem(401, "unauthorized", "Authentication required", detail, headers={"WWW-Authenticate": "Bearer"})


async def authenticate(token: str) -> User:
    async with db.connection() as conn:
        row = await users.find_by_token(conn, hash_secret(token))
    if row is None:
        raise unauthorized("Токен недійсний, відкликаний або його строк дії минув")
    return User(row["id"], row["login"], row["name"], row["role"], row["auth_session_id"], row["expires_at"])


async def login(body: LoginRequest) -> dict:
    token = secrets.token_urlsafe(32)
    async with db.connection() as conn, conn.transaction():
        user = await users.find_by_credentials(conn, body.login, body.password.get_secret_value())
        if user is None:
            raise Problem(401, "invalid-credentials", "Invalid login or password", "Неправильний логін або пароль")
        row = await users.create_auth_session(
            conn, str(uuid.uuid4()), hash_secret(token), user["id"], config.SESSION_TTL_S
        )
    return {"access_token": token, "token_type": "Bearer", "expires_at": row["expires_at"].isoformat()}


async def logout(user: User) -> None:
    """Destroys the server record. The gateways get an explicit signal through the outbox and
    close the WebSocket connections of this login session with code 1008 (О5.1)."""
    async with db.connection() as conn, conn.transaction():
        if await users.delete_auth_session(conn, user.auth_session_id):
            await outbox.emit(
                conn,
                topic=events.NOTIFICATIONS_TOPIC,
                key=user.id,
                event_type=events.SESSION_REVOKED,
                entity_id=user.auth_session_id,
                entity_version=1,
                data={"user_id": user.id, "auth_session_id": user.auth_session_id},
            )


def profile(user: User) -> dict:
    return {
        "id": user.id,
        "login": user.login,
        "name": user.name,
        "role": user.role,
        "session_expires_at": user.expires_at.isoformat(),
    }
