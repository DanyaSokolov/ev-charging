"""SQL of the accepted requests POST /v1/session-starts and of their idempotency keys (DPC labs 1, 3)."""

from psycopg import AsyncConnection

from ._sql import one


async def insert_key(conn: AsyncConnection, key: str, body_hash: str, request_id: str) -> bool:
    """False: the key is known - a repeat or a concurrent duplicate (it waits for the first one here)."""
    row = await one(
        conn,
        """INSERT INTO session_start_key (key, body_hash, request_id) VALUES (%s, %s, %s)
           ON CONFLICT (key) DO NOTHING RETURNING key""",
        [key, body_hash, request_id],
    )
    return row is not None


async def get_key(conn: AsyncConnection, key: str) -> dict:
    return await one(conn, "SELECT body_hash, request_id FROM session_start_key WHERE key = %s", [key])


async def insert_request(conn: AsyncConnection, request_id: str, station_id: str, kw: int) -> bool:
    """False: a request with this session_id has been accepted before."""
    row = await one(
        conn,
        """INSERT INTO session_start_request (id, station_id, kw, state) VALUES (%s, %s, %s, 'queued')
           ON CONFLICT (id) DO NOTHING RETURNING id""",
        [request_id, station_id, kw],
    )
    return row is not None


async def get(conn: AsyncConnection, request_id: str) -> dict | None:
    return await one(
        conn,
        """SELECT id, station_id, kw, state, reason, execution, queue_ms, process_ms, deliver_ms
           FROM session_start_request WHERE id = %s""",
        [request_id],
    )


async def mark_processing(conn: AsyncConnection, request_id: str, execution: str) -> None:
    await conn.execute(
        "UPDATE session_start_request SET state = 'processing', execution = %s WHERE id = %s", [execution, request_id]
    )


async def mark_final(
    conn: AsyncConnection, request_id: str, state: str, reason: str | None, queue_ms: float, process_ms: float
) -> None:
    await conn.execute(
        """UPDATE session_start_request
           SET state = %s, reason = %s, finished_at = now(), queue_ms = %s, process_ms = %s WHERE id = %s""",
        [state, reason, queue_ms, process_ms, request_id],
    )


async def set_delivered(conn: AsyncConnection, request_id: str, deliver_ms: float) -> None:
    """The first GET that returned the final state; later reads do not change the mark."""
    await conn.execute(
        "UPDATE session_start_request SET deliver_ms = %s WHERE id = %s AND deliver_ms IS NULL",
        [deliver_ms, request_id],
    )
