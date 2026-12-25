"""Notifications of a user: the feed with growing positions (Web О5.3) and WebSocket tickets (О5.1).

`add` is called by the event worker inside ITS transaction. The position comes from a per-user
counter row that stays locked until commit, so positions of one user are committed in order:
a reader that saw position N can never later find a new record with a smaller position.
The same transaction writes the outbox row that carries the notification to the topic
`notifications`, from where every gateway reads it.
"""

import secrets
import uuid
from typing import Any

from psycopg import AsyncConnection

from ..core import config, db
from ..domain import events
from ..repositories import notifications, users
from . import outbox
from .auth import User, hash_secret


async def add(conn: AsyncConnection, *, user_id: str, kind: str, payload: dict[str, Any], dedup_key: str) -> int | None:
    """Returns the position, or None when a notification with this dedup_key already exists."""
    if await notifications.exists(conn, user_id, dedup_key):
        return None
    position = await notifications.next_position(conn, user_id)
    notification_id = str(uuid.uuid4())
    row = await notifications.insert(conn, user_id, position, notification_id, dedup_key, kind, payload)
    await outbox.emit(
        conn,
        topic=events.NOTIFICATIONS_TOPIC,
        key=user_id,
        event_type=events.NOTIFICATION,
        entity_id=notification_id,
        entity_version=1,
        data={
            "user_id": user_id,
            "id": notification_id,
            "position": position,
            "kind": kind,
            "payload": payload,
            "created_at": row["created_at"].isoformat(),
        },
    )
    return position


def _view(row: dict) -> dict:
    return {
        "id": str(row["id"]),
        "position": row["position"],
        "kind": row["kind"],
        "payload": row["payload"],
        "created_at": row["created_at"].isoformat(),
    }


async def feed(user: User, after: int, limit: int) -> dict:
    async with db.connection() as conn:
        rows = await notifications.after(conn, user.id, after, limit)
    return {"items": [_view(row) for row in rows]}


async def head(user: User) -> dict:
    async with db.connection() as conn:
        return {"position": await notifications.head(conn, user.id)}


async def issue_ticket(user: User) -> dict:
    """A one-time ticket for 30 s. It is bound to the login session, so the gateway knows which
    connections to close on logout. Only the SHA-256 of the ticket is stored."""
    ticket = secrets.token_urlsafe(24)
    async with db.connection() as conn:
        row = await users.create_ws_ticket(
            conn, hash_secret(ticket), user.id, user.auth_session_id, config.WS_TICKET_TTL_S
        )
    return {"ticket": ticket, "expires_at": row["expires_at"].isoformat()}


async def use_ticket(ticket: str) -> dict | None:
    """For the gateway: the user and the login session of a valid ticket, or None. The user comes
    from the ticket, never from the client."""
    async with db.connection() as conn:
        return await users.use_ws_ticket(conn, hash_secret(ticket))
