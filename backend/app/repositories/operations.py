"""SQL of long operations (table operation): the command "start charging"."""

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from ._sql import one

_COLUMNS = "id, kind, session_id, status, version, result, created_at, updated_at"


async def has_active(conn: AsyncConnection, session_id: str) -> bool:
    row = await one(
        conn, "SELECT 1 FROM operation WHERE session_id = %s AND status IN ('pending', 'running')", [session_id]
    )
    return row is not None


async def insert(conn: AsyncConnection, operation_id: str, user_id: str, session_id: str) -> dict:
    return await one(
        conn,
        f"""INSERT INTO operation (id, user_id, kind, session_id) VALUES (%s, %s, 'charging.start', %s)
            RETURNING {_COLUMNS}""",
        [operation_id, user_id, session_id],
    )


async def get_owned(conn: AsyncConnection, operation_id: str, user_id: str) -> dict | None:
    return await one(conn, f"SELECT {_COLUMNS} FROM operation WHERE id = %s AND user_id = %s", [operation_id, user_id])


async def mark_running(conn: AsyncConnection, operation_id: str) -> None:
    """The version grows once, on pending -> running; a repeated delivery only counts the attempt."""
    await conn.execute(
        """UPDATE operation
           SET version = version + (status = 'pending')::int, status = 'running',
               attempts = attempts + 1, updated_at = now()
           WHERE id = %s AND status IN ('pending', 'running')""",
        [operation_id],
    )


async def finish(conn: AsyncConnection, operation_id: str, status: str, result: dict) -> None:
    await conn.execute(
        """UPDATE operation SET status = %s, result = %s, version = version + 1, updated_at = now()
           WHERE id = %s AND status IN ('pending', 'running')""",
        [status, Jsonb(result), operation_id],
    )
