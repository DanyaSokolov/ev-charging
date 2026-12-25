"""SQL of the notification feed and of the "handler, event" marks (notification*, processed_message)."""

from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from ._sql import many, one


async def exists(conn: AsyncConnection, user_id: str, dedup_key: str) -> bool:
    row = await one(conn, "SELECT 1 FROM notification WHERE user_id = %s AND dedup_key = %s", [user_id, dedup_key])
    return row is not None


async def next_position(conn: AsyncConnection, user_id: str) -> int:
    """The counter row stays locked until commit, so positions of one user are committed in order."""
    row = await one(
        conn,
        """INSERT INTO notification_head (user_id, last_position) VALUES (%s, 1)
           ON CONFLICT (user_id) DO UPDATE SET last_position = notification_head.last_position + 1
           RETURNING last_position""",
        [user_id],
    )
    return row["last_position"]


async def insert(
    conn: AsyncConnection,
    user_id: str,
    position: int,
    notification_id: str,
    dedup_key: str,
    kind: str,
    payload: dict[str, Any],
) -> dict:
    return await one(
        conn,
        """INSERT INTO notification (user_id, position, id, dedup_key, kind, payload)
           VALUES (%s, %s, %s, %s, %s, %s) RETURNING created_at""",
        [user_id, position, notification_id, dedup_key, kind, Jsonb(payload)],
    )


async def after(conn: AsyncConnection, user_id: str, position: int, limit: int) -> list[dict]:
    return await many(
        conn,
        """SELECT id, position, kind, payload, created_at FROM notification
           WHERE user_id = %s AND position > %s ORDER BY position LIMIT %s""",
        [user_id, position, limit],
    )


async def head(conn: AsyncConnection, user_id: str) -> int:
    row = await one(conn, "SELECT last_position FROM notification_head WHERE user_id = %s", [user_id])
    return row["last_position"] if row else 0


async def is_processed(conn: AsyncConnection, handler: str, event_id: str) -> bool:
    row = await one(conn, "SELECT 1 FROM processed_message WHERE handler = %s AND event_id = %s", [handler, event_id])
    return row is not None


async def mark_processed(conn: AsyncConnection, handler: str, event_id: str) -> bool:
    """Inside the transaction of the effect. False: another delivery has already been committed."""
    row = await one(
        conn,
        "INSERT INTO processed_message (handler, event_id) VALUES (%s, %s) ON CONFLICT DO NOTHING RETURNING event_id",
        [handler, event_id],
    )
    return row is not None
