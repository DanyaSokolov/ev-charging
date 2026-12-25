"""SQL of the coordinated role (DPC lab 6): post limits, registered generations, operation history."""

from psycopg import AsyncConnection

from ._sql import many, one

LOCK_KEY = 190601  # advisory lock of the role registry and the protected writes

_HISTORY = """SELECT seq, kind, op_id, station_id, post_id, limit_kw, owner, generation, accepted, reason,
                     current_generation, station_sum_after, station_limit, fencing, at
              FROM operation_history WHERE kind = 'register' OR station_id = %s"""


async def lock_registry(conn: AsyncConnection) -> None:
    """Held until the end of the transaction: a registration and a write cannot interleave."""
    await conn.execute("SELECT pg_advisory_xact_lock(%s)", [LOCK_KEY])


async def current_generation(conn: AsyncConnection) -> dict | None:
    """The largest registered generation with its owner."""
    return await one(
        conn, "SELECT generation, owner, registered_at FROM role_generation ORDER BY generation DESC LIMIT 1"
    )


async def insert_generation(conn: AsyncConnection, generation: int, owner: str) -> None:
    await conn.execute("INSERT INTO role_generation (generation, owner) VALUES (%s, %s)", [generation, owner])


async def record_registration(conn: AsyncConnection, record: dict) -> None:
    """Appends a registration that changed something: a new generation or a refused one."""
    await conn.execute(
        """INSERT INTO operation_history (kind, owner, generation, accepted, reason, current_generation, fencing)
           VALUES ('register', %(owner)s, %(generation)s, %(accepted)s, %(reason)s, %(current_generation)s,
                   %(fencing)s)""",
        record,
    )


async def operation(conn: AsyncConnection, op_id: str) -> dict | None:
    return await one(
        conn,
        """SELECT seq, accepted, reason, current_generation, station_sum_after, station_limit
           FROM operation_history WHERE op_id = %s""",
        [op_id],
    )


async def post(conn: AsyncConnection, station_id: str, post_id: str) -> dict | None:
    return await one(
        conn,
        """SELECT s.limit_kw AS station_limit, p.limit_kw
           FROM station_power s JOIN post_limit p USING (station_id)
           WHERE s.station_id = %s AND p.post_id = %s""",
        [station_id, post_id],
    )


async def set_post_limit(conn: AsyncConnection, station_id: str, post_id: str, limit_kw: int) -> int:
    """Changes the limit of the post and returns the new sum of the post limits of the station."""
    await conn.execute(
        "UPDATE post_limit SET limit_kw = %s WHERE station_id = %s AND post_id = %s", [limit_kw, station_id, post_id]
    )
    row = await one(conn, "SELECT sum(limit_kw)::int AS total FROM post_limit WHERE station_id = %s", [station_id])
    return row["total"]


async def record_write(conn: AsyncConnection, record: dict) -> int:
    """Appends the write (accepted or rejected) to the history; returns its number on the resource."""
    row = await one(
        conn,
        """INSERT INTO operation_history (kind, op_id, station_id, post_id, limit_kw, owner, generation, accepted,
                                          reason, current_generation, station_sum_after, station_limit, fencing)
           VALUES ('write', %(op_id)s, %(station_id)s, %(post_id)s, %(limit_kw)s, %(owner)s, %(generation)s,
                   %(accepted)s, %(reason)s, %(current_generation)s, %(station_sum_after)s, %(station_limit)s,
                   %(fencing)s)
           RETURNING seq""",
        record,
    )
    return row["seq"]


async def station_limit(conn: AsyncConnection, station_id: str) -> int | None:
    row = await one(conn, "SELECT limit_kw FROM station_power WHERE station_id = %s", [station_id])
    return row["limit_kw"] if row else None


async def post_limits(conn: AsyncConnection, station_id: str) -> list[dict]:
    return await many(
        conn, "SELECT post_id, limit_kw FROM post_limit WHERE station_id = %s ORDER BY post_id", [station_id]
    )


async def history(conn: AsyncConnection, station_id: str) -> list[dict]:
    """Registrations and the writes of one station in the order of the resource."""
    return await many(conn, f"{_HISTORY} ORDER BY seq", [station_id])


async def recent_history(conn: AsyncConnection, station_id: str, limit: int) -> list[dict]:
    """The last `limit` records, oldest first."""
    rows = await many(conn, f"{_HISTORY} ORDER BY seq DESC LIMIT %s", [station_id, limit])
    return rows[::-1]
