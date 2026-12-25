"""SQL of the shared resource station_power and of the effect table session_effect (DPC labs 1, 3).

Only the effect receiver (services/power.py) calls the writing functions.
"""

from psycopg import AsyncConnection

from ._sql import one


async def station_exists(conn: AsyncConnection, station_id: str) -> bool:
    return await one(conn, "SELECT 1 FROM station_power WHERE station_id = %s", [station_id]) is not None


async def read_station(conn: AsyncConnection, station_id: str, *, lock: bool = False) -> dict | None:
    """lock=True takes the row lock of the station until the end of the transaction: the critical
    section of the resource. NO KEY UPDATE does not conflict with the KEY SHARE locks that the
    foreign keys of the effect rows take on the same row."""
    return await one(
        conn,
        f"SELECT limit_kw, allocated_kw FROM station_power WHERE station_id = %s {'FOR NO KEY UPDATE' if lock else ''}",
        [station_id],
    )


async def insert_effect(conn: AsyncConnection, session_id: str, station_id: str, kw: int) -> bool:
    """The unique key of the effect. False: this session_id has been delivered before."""
    row = await one(
        conn,
        """INSERT INTO session_effect (session_id, station_id, kw) VALUES (%s, %s, %s)
           ON CONFLICT (session_id) DO NOTHING RETURNING session_id""",
        [session_id, station_id, kw],
    )
    return row is not None


async def count_delivery(conn: AsyncConnection, session_id: str) -> dict:
    """A repeated delivery: one more delivery is counted and the stored decision is returned."""
    return await one(
        conn,
        "UPDATE session_effect SET deliveries = deliveries + 1 WHERE session_id = %s RETURNING decision, reason",
        [session_id],
    )


async def store_decision(conn: AsyncConnection, session_id: str, decision: str, reason: str | None) -> None:
    await conn.execute(
        "UPDATE session_effect SET decision = %s, reason = %s WHERE session_id = %s", [decision, reason, session_id]
    )


async def add_allocated(conn: AsyncConnection, station_id: str, kw: int) -> None:
    """Relative change (negative kw returns power); the caller holds the row lock of the station."""
    await conn.execute(
        "UPDATE station_power SET allocated_kw = allocated_kw + %s WHERE station_id = %s", [kw, station_id]
    )


async def effect_station(conn: AsyncConnection, session_id: str) -> str | None:
    row = await one(conn, "SELECT station_id FROM session_effect WHERE session_id = %s", [session_id])
    return row["station_id"] if row else None


async def mark_released(conn: AsyncConnection, session_id: str) -> int | None:
    """Conditional write: only an accepted, not yet released effect is marked. Returns its kw,
    or None when there is nothing to release (no effect, rejected, already released)."""
    row = await one(
        conn,
        """UPDATE session_effect SET released_at = now()
           WHERE session_id = %s AND decision = 'accepted' AND released_at IS NULL RETURNING kw""",
        [session_id],
    )
    return row["kw"] if row else None


async def station_state(conn: AsyncConnection, station_id: str) -> dict | None:
    """The resource next to what the effect table says about it (the two sides of the invariant)."""
    return await one(
        conn,
        """SELECT s.station_id, s.limit_kw, s.allocated_kw,
                  count(e.session_id) FILTER (WHERE e.released_at IS NULL)::int AS sessions,
                  coalesce(sum(e.kw) FILTER (WHERE e.released_at IS NULL), 0)::int AS sessions_kw,
                  count(e.released_at)::int AS released_sessions
           FROM station_power s
           LEFT JOIN session_effect e ON e.station_id = s.station_id AND e.decision = 'accepted'
           WHERE s.station_id = %s GROUP BY s.station_id""",
        [station_id],
    )


# ---- the comparison mode without synchronisation (only the test station) ---------------------


async def overwrite_allocated(conn: AsyncConnection, station_id: str, allocated_kw: int) -> None:
    """Writes the value computed from an earlier read: concurrent writers lose each other's updates."""
    await conn.execute("UPDATE station_power SET allocated_kw = %s WHERE station_id = %s", [allocated_kw, station_id])


async def insert_decided_effect(
    conn: AsyncConnection, session_id: str, station_id: str, kw: int, decision: str, reason: str | None
) -> None:
    await conn.execute(
        """INSERT INTO session_effect (session_id, station_id, kw, decision, reason) VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (session_id) DO NOTHING""",
        [session_id, station_id, kw, decision, reason],
    )
