"""SQL of idempotency keys of the Web routes (table idempotency_key)."""

from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from ._sql import one


async def try_lock(conn: AsyncConnection, user_id: str, operation: str, key: str) -> bool:
    """Advisory lock until the end of the transaction; does not wait when another request holds it."""
    row = await one(
        conn, "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0)) AS taken", [f"{user_id}|{operation}|{key}"]
    )
    return row["taken"]


async def find(conn: AsyncConnection, user_id: str, operation: str, key: str) -> dict | None:
    return await one(
        conn,
        """SELECT fingerprint, response_status, response_headers, response_body, expires_at > now() AS alive
           FROM idempotency_key WHERE user_id = %s AND operation = %s AND key = %s""",
        [user_id, operation, key],
    )


async def delete(conn: AsyncConnection, user_id: str, operation: str, key: str) -> None:
    await conn.execute(
        "DELETE FROM idempotency_key WHERE user_id = %s AND operation = %s AND key = %s", [user_id, operation, key]
    )


async def insert(
    conn: AsyncConnection,
    user_id: str,
    operation: str,
    key: str,
    fingerprint: str,
    state: str,
    status: int,
    headers: dict[str, str],
    body: Any,
    ttl_s: int,
) -> None:
    await conn.execute(
        """INSERT INTO idempotency_key
             (user_id, operation, key, fingerprint, state, response_status, response_headers, response_body, expires_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now() + make_interval(secs => %s))""",
        [user_id, operation, key, fingerprint, state, status, Jsonb(headers), Jsonb(body), ttl_s],
    )


async def delete_expired(conn: AsyncConnection, batch: int) -> int:
    cursor = await conn.execute(
        """DELETE FROM idempotency_key WHERE ctid IN (
             SELECT ctid FROM idempotency_key WHERE expires_at <= now() LIMIT %s FOR UPDATE SKIP LOCKED)""",
        [batch],
    )
    return cursor.rowcount
