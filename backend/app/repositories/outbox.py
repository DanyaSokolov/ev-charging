"""SQL of the transactional outbox (table outbox)."""

from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from ._sql import many


async def insert(
    conn: AsyncConnection, topic: str, key: str, envelope: dict[str, Any], headers: dict[str, str]
) -> None:
    await conn.execute(
        """INSERT INTO outbox (id, topic, msg_key, type, entity_id, entity_version, payload, headers)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
        [
            envelope["id"],
            topic,
            key,
            envelope["type"],
            envelope["subject"],
            envelope["entityversion"],
            Jsonb(envelope),
            Jsonb(headers),
        ],
    )


async def take_unpublished(conn: AsyncConnection, batch: int) -> list[dict]:
    """SKIP LOCKED: several publishers would not take the same rows."""
    return await many(
        conn,
        """SELECT seq, id, topic, msg_key, type, payload, headers FROM outbox
           WHERE published_at IS NULL ORDER BY seq LIMIT %s FOR UPDATE SKIP LOCKED""",
        [batch],
    )


async def mark_published(conn: AsyncConnection, seqs: list[int]) -> None:
    await conn.execute("UPDATE outbox SET published_at = now() WHERE seq = ANY(%s)", [seqs])
