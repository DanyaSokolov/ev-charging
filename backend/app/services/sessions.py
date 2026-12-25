"""Charge sessions: the main operation, the list, the conditional change and the stop.

Main operation `create` (Web О1.4, О2.1, О2.2): the connector is taken and the session row is
written in ONE transaction together with the idempotency record and the outbox event; the
answer is built only after the commit. Invariant 1 (one active session per connector) is kept by
the atomic conditional write `repositories.stations.take`: zero updated rows means the connector
is not available -> 409. Invariant 2 (station power) belongs to the DPC part: power is allocated
when charging starts (services/charging.py) and returned here through `power.release`.
"""

import asyncio
import uuid
from datetime import UTC, datetime
from typing import Any

from psycopg import AsyncConnection

from ..core import config, db
from ..core.faults import fault
from ..core.problems import Problem
from ..domain import cursor as paging
from ..domain import events, pricing, session_rules
from ..models.generated import SessionCreate
from ..repositories import operations, sessions, stations
from . import idempotency, outbox, power
from .auth import User
from .idempotency import Call, Outcome

NOT_FOUND = ("session-not-found", "Charge session not found", "Сесії з таким ідентифікатором немає")


def view(row: dict) -> dict[str, Any]:
    def iso(value: datetime | None) -> str | None:
        return value.isoformat() if value else None

    cost = None if row["cost_minor"] is None else {"amount_minor": row["cost_minor"], "currency": row["currency"]}
    return {
        "id": row["id"],
        "connector_id": row["connector_id"],
        "station_id": row["station_id"],
        "kw": row["kw"],
        "target_percent": row["target_percent"],
        "energy_kwh": str(row["energy_kwh"]),
        "cost": cost,
        "pricing": row["pricing"],
        "cost_breakdown": row["cost_breakdown"],
        "status": row["status"],
        "version": row["version"],
        "created_at": iso(row["created_at"]),
        "expires_at": iso(row["expires_at"]),
        "started_at": iso(row["started_at"]),
        "finished_at": iso(row["finished_at"]),
    }


def etag(version: int) -> str:
    return f'"{version}"'


async def load(conn: AsyncConnection, session_id: str, user_id: str, *, lock: bool = False) -> dict:
    row = await sessions.get_owned(conn, session_id, user_id, lock=lock)
    if row is None:
        raise Problem(404, *NOT_FOUND)
    return row


# ---------------------------------------------------------------- main operation


def _check_target(body: SessionCreate) -> None:
    if (body.connector_id is None) == (body.station_id is None):
        raise Problem(
            422,
            "invalid-request",
            "Invalid request data",
            "Потрібне рівно одне з полів connector_id і station_id",
            errors=[{"field": "body", "message": "exactly one of connector_id and station_id is required"}],
        )


async def _take_unsafe(conn: AsyncConnection, connector_id: str) -> bool:
    """Experiment only (README, "Досліди"): check and write are separate steps, as in a naive
    implementation. Two requests read "available" and both occupy the connector."""
    if await stations.read_status(conn, connector_id) != "available":
        return False
    await asyncio.sleep(0.05)
    await stations.set_occupied_unchecked(conn, connector_id)
    return True


async def _take_named(conn: AsyncConnection, connector_id: str, kw: int) -> tuple[str, str]:
    connector = await stations.get_connector(conn, connector_id)
    if connector is None:
        raise Problem(404, "connector-not-found", "Connector not found", "Поста з таким ідентифікатором немає")
    if kw > connector["max_kw"]:
        raise Problem(
            422,
            "invalid-request",
            "Invalid request data",
            f"Пост підтримує не більше {connector['max_kw']} кВт",
            errors=[{"field": "body.kw", "message": f"must be <= {connector['max_kw']}"}],
        )
    unsafe = config.INVARIANT_MODE == "unsafe" and connector["station_id"] == config.UNSAFE_STATION
    taken = await _take_unsafe(conn, connector_id) if unsafe else await stations.take(conn, connector_id)
    if not taken:
        raise Problem(
            409,
            "connector-unavailable",
            "Connector is not available",
            "Пост зайнятий іншою сесією або виведений на обслуговування",
        )
    return connector["station_id"], connector_id


async def _take_any(conn: AsyncConnection, station_id: str, kw: int) -> tuple[str, str]:
    if await stations.get_station(conn, station_id) is None:
        raise Problem(404, "station-not-found", "Station not found", "Станції з таким ідентифікатором немає")
    connector_id = await stations.take_free(conn, station_id, kw)
    if connector_id is None:
        raise Problem(
            409, "connector-unavailable", "No free connector", "На станції немає вільного поста потрібної потужності"
        )
    return station_id, connector_id


async def _create(conn: AsyncConnection, user: User, body: SessionCreate, traceparent: str | None) -> Outcome:
    if body.connector_id is not None:
        station_id, connector_id = await _take_named(conn, body.connector_id, body.kw)
    else:
        station_id, connector_id = await _take_any(conn, body.station_id, body.kw)
    station = await stations.get_station(conn, station_id)

    session_id = str(uuid.uuid4())
    await sessions.insert(conn, session_id, user.id, connector_id, body.kw, station["currency"], config.HOLD_TTL_S)
    row = await load(conn, session_id, user.id)
    await outbox.emit(
        conn,
        topic=events.DOMAIN_TOPIC,
        key=session_id,
        event_type=events.SESSION_CREATED,
        entity_id=session_id,
        entity_version=row["version"],
        data={
            "session_id": session_id,
            "user_id": user.id,
            "connector_id": connector_id,
            "station_id": station_id,
            "kw": body.kw,
        },
        traceparent=traceparent,
    )
    return Outcome(201, view(row), {"Location": f"/v1/sessions/{session_id}", "ETag": etag(row["version"])})


async def create(user: User, body: SessionCreate, key: str | None, instance: str, traceparent: str | None) -> Outcome:
    """The owner is the authenticated user, never a field of the body."""
    call = Call(user.id, "sessions.create", idempotency.require_key(key), body.model_dump(), instance)
    _check_target(body)
    async with db.connection() as conn, conn.transaction():
        outcome = await idempotency.run(conn, call, lambda: _create(conn, user, body, traceparent))
    fault("after_commit_before_response")  # the transaction is committed; the answer has not been sent yet
    return outcome


# ---------------------------------------------------------------- list, object, conditional change


async def list_page(user: User, cursor: str | None, limit: int) -> dict:
    """Own sessions, newest first, ordered by the pair (created_at, id); the cursor is opaque."""
    after = None
    if cursor is not None:
        try:
            after = paging.decode_cursor(cursor)
        except paging.BadCursor:
            raise Problem(
                400, "invalid-cursor", "Cursor is damaged", "Курсор пошкоджено або він не з цього списку"
            ) from None
    async with db.connection() as conn:
        rows = await sessions.page(conn, user.id, after, limit + 1)
    items, more = rows[:limit], len(rows) > limit
    next_cursor = paging.encode_cursor(items[-1]["created_at"], items[-1]["id"]) if more else None
    return {"items": [view(row) for row in items], "next_cursor": next_cursor}


async def get(user: User, session_id: str) -> dict:
    async with db.connection() as conn:
        return await load(conn, session_id, user.id)


def _version_of(if_match: str | None) -> int:
    if if_match is None:
        raise Problem(
            428,
            "precondition-required",
            "If-Match header is required",
            "Надішліть If-Match зі значенням ETag поточної версії",
        )
    tag = if_match.strip()
    if not (len(tag) >= 3 and tag.startswith('"') and tag.endswith('"') and tag[1:-1].isdigit()):
        raise Problem(412, "precondition-failed", "Version is stale", "If-Match не відповідає поточній версії")
    return int(tag[1:-1])


async def set_target(user: User, session_id: str, if_match: str | None, target_percent: int) -> dict:
    """Conditional change (Web Д2.4): the version check and the write are one statement."""
    version = _version_of(if_match)
    async with db.connection() as conn, conn.transaction():
        updated = await sessions.set_target(conn, session_id, user.id, version, target_percent)
        row = await load(conn, session_id, user.id)  # 404 for a foreign or missing session
        if updated:
            return row
        if row["version"] != version:
            raise Problem(
                412,
                "precondition-failed",
                "Version is stale",
                "If-Match не відповідає поточній версії",
                headers={"ETag": etag(row["version"])},
            )
        raise Problem(
            409, "session-not-active", "Session is not active", "Цільовий заряд можна змінити лише для активної сесії"
        )


# ---------------------------------------------------------------- stop (cancel or finish)


async def _cost(conn: AsyncConnection, row: dict, finished_at: datetime) -> tuple[pricing.Cost, str, str]:
    """Flat price, or the time-of-day tariff when the feature flag is on and the station has one."""
    station = await stations.get_station(conn, row["station_id"])
    if await stations.flag_enabled(conn, "tod_tariff"):
        periods = [pricing.Period(**period) for period in await stations.tariff_periods(conn, row["station_id"])]
        if pricing.covers_day(periods):
            cost = pricing.tod_cost(row["kw"], row["started_at"], finished_at, periods, station["tz"])
            return cost, "tod", station["tz"]
    cost = pricing.flat_cost(row["kw"], row["started_at"], finished_at, station["price_minor_per_kwh"])
    return cost, "flat", station["tz"]


async def _finish(conn: AsyncConnection, row: dict, now: datetime) -> tuple[str, dict]:
    """charging -> finished: energy and cost are fixed; returns the event type and its extra data."""
    cost, mode, tz = await _cost(conn, row, now)
    parts = pricing.breakdown(cost, tz)
    await sessions.mark_finished(conn, row["id"], now, cost.energy_kwh, cost.amount_minor, mode, parts)
    extra = {"energy_kwh": str(cost.energy_kwh), "cost_minor": cost.amount_minor, "currency": row["currency"]}
    if mode == "tod":  # schema v2 is published only by the new behaviour
        return events.CHARGING_FINISHED_V2, extra | {"pricing": mode, "cost_breakdown": parts}
    return events.CHARGING_FINISHED_V1, extra


async def _stop_active(conn: AsyncConnection, user: User, row: dict, traceparent: str | None) -> dict:
    if await operations.has_active(conn, row["id"]):
        raise Problem(
            409,
            "start-in-progress",
            "Start command is in progress",
            "Команда запуску ще виконується; зупинити сесію можна після її завершення",
            headers={"Retry-After": "2"},
        )
    now = datetime.now(UTC)
    if row["status"] == "held":
        await sessions.mark_cancelled(conn, row["id"], now)
        event_type, extra = events.SESSION_CANCELLED, {}
    else:
        event_type, extra = await _finish(conn, row, now)
    await stations.release(conn, row["connector_id"])
    await power.release(conn, row["id"])  # the DPC part returns the power of the session, exactly once
    row = await load(conn, row["id"], user.id)
    await outbox.emit(
        conn,
        topic=events.DOMAIN_TOPIC,
        key=row["id"],
        event_type=event_type,
        entity_id=row["id"],
        entity_version=row["version"],
        data={
            "session_id": row["id"],
            "user_id": user.id,
            "connector_id": row["connector_id"],
            "station_id": row["station_id"],
            **extra,
        },
        traceparent=traceparent,
    )
    return row


async def stop(user: User, session_id: str, traceparent: str | None) -> dict:
    """held -> cancelled, charging -> finished. The session row is locked, so the connector and the
    power are released exactly once; a repeated stop finds a final state and returns it without
    touching the resources (Web Д2.5)."""
    async with db.connection() as conn, conn.transaction():
        row = await load(conn, session_id, user.id, lock=True)
        if row["status"] in session_rules.ACTIVE:
            row = await _stop_active(conn, user, row, traceparent)
    return row
