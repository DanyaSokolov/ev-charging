"""SQL of charge sessions (table charge_session). The owner is part of every query."""

from datetime import datetime
from decimal import Decimal

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from ._sql import many, one

_COLUMNS = """cs.id, cs.user_id, cs.connector_id, c.station_id, cs.kw, cs.target_percent, cs.energy_kwh,
              cs.cost_minor, cs.currency, cs.status, cs.version, cs.created_at, cs.expires_at,
              cs.started_at, cs.finished_at, cs.pricing, cs.cost_breakdown"""
_FROM = "FROM charge_session cs JOIN connector c ON c.id = cs.connector_id"


async def insert(
    conn: AsyncConnection, session_id: str, user_id: str, connector_id: str, kw: int, currency: str, ttl_s: int
) -> None:
    await conn.execute(
        """INSERT INTO charge_session (id, user_id, connector_id, kw, currency, status, expires_at)
           VALUES (%s, %s, %s, %s, %s, 'held', now() + make_interval(secs => %s))""",
        [session_id, user_id, connector_id, kw, currency, ttl_s],
    )


async def get_owned(conn: AsyncConnection, session_id: str, user_id: str, *, lock: bool = False) -> dict | None:
    """A foreign id and a missing id give the same empty result (Web О3.2)."""
    return await one(
        conn,
        f"SELECT {_COLUMNS} {_FROM} WHERE cs.id = %s AND cs.user_id = %s {'FOR UPDATE OF cs' if lock else ''}",
        [session_id, user_id],
    )


async def page(conn: AsyncConnection, user_id: str, after: tuple[datetime, str] | None, limit: int) -> list[dict]:
    """Newest first by the pair (created_at, id); `after` is the last row of the previous page."""
    where, params = "", [user_id]
    if after is not None:
        where = "AND (cs.created_at, cs.id) < (%s, %s)"
        params += list(after)
    return await many(
        conn,
        f"SELECT {_COLUMNS} {_FROM} WHERE cs.user_id = %s {where} ORDER BY cs.created_at DESC, cs.id DESC LIMIT %s",
        [*params, limit],
    )


async def set_target(conn: AsyncConnection, session_id: str, user_id: str, version: int, target_percent: int) -> bool:
    """The version check and the write are one statement (Web Д2.4)."""
    row = await one(
        conn,
        """UPDATE charge_session SET target_percent = %s, version = version + 1
           WHERE id = %s AND user_id = %s AND version = %s AND status IN ('held', 'charging') RETURNING id""",
        [target_percent, session_id, user_id, version],
    )
    return row is not None


async def keep_hold_alive(conn: AsyncConnection, session_id: str, grace_s: int) -> None:
    await conn.execute(
        "UPDATE charge_session SET expires_at = greatest(expires_at, now() + make_interval(secs => %s)) WHERE id = %s",
        [grace_s, session_id],
    )


async def mark_charging(conn: AsyncConnection, session_id: str) -> dict | None:
    return await one(
        conn,
        """UPDATE charge_session SET status = 'charging', started_at = now(), version = version + 1
           WHERE id = %s AND status = 'held' RETURNING version""",
        [session_id],
    )


async def mark_cancelled(conn: AsyncConnection, session_id: str, moment: datetime) -> dict | None:
    return await one(
        conn,
        """UPDATE charge_session SET status = 'cancelled', finished_at = %s, version = version + 1
           WHERE id = %s AND status = 'held' RETURNING connector_id, version""",
        [moment, session_id],
    )


async def mark_finished(
    conn: AsyncConnection,
    session_id: str,
    moment: datetime,
    energy_kwh: Decimal,
    cost_minor: int,
    pricing: str,
    parts: list[dict],
) -> None:
    await conn.execute(
        """UPDATE charge_session
           SET status = 'finished', finished_at = %s, energy_kwh = %s, cost_minor = %s,
               pricing = %s, cost_breakdown = %s, version = version + 1
           WHERE id = %s AND status = 'charging'""",
        [moment, energy_kwh, cost_minor, pricing, Jsonb(parts), session_id],
    )


async def expire_holds(conn: AsyncConnection, batch: int) -> int:
    """Expired holds without an active start command -> expired, their connectors -> available.
    FOR UPDATE SKIP LOCKED: app-a and app-b run it together without doing a release twice."""
    row = await one(
        conn,
        """WITH exp AS (
             SELECT cs.id, cs.connector_id FROM charge_session cs
             WHERE cs.status = 'held' AND cs.expires_at <= now()
               AND NOT EXISTS (SELECT 1 FROM operation o
                               WHERE o.session_id = cs.id AND o.status IN ('pending', 'running'))
             ORDER BY cs.expires_at LIMIT %s FOR UPDATE OF cs SKIP LOCKED
           ), upd AS (
             UPDATE charge_session cs SET status = 'expired', finished_at = now(), version = cs.version + 1
             FROM exp WHERE cs.id = exp.id RETURNING cs.id
           ), con AS (
             UPDATE connector c SET status = 'available' FROM exp
             WHERE c.id = exp.connector_id AND c.status = 'occupied'
             RETURNING c.id
           )
           SELECT (SELECT count(*) FROM upd) AS expired, (SELECT count(*) FROM con) AS connectors""",
        [batch],
    )
    return row["expired"]
