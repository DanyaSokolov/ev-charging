"""Long operation "start charging" (Web О4.1): the route creates an operation and answers 202.

The request itself calls nobody: in one transaction it writes the operation, the outbox event
`charging.requested` and the idempotency record. The event worker (services/charging.py) asks the
DPC part for power and calls the station controller later.
"""

import uuid
from datetime import UTC, datetime

from psycopg import AsyncConnection

from ..core import config, db
from ..core.problems import Problem
from ..domain import events, session_rules
from ..repositories import operations, sessions
from . import idempotency, outbox
from . import sessions as session_service
from .auth import User
from .idempotency import Call, Outcome

RETRY_AFTER_S = "2"
ACTIVE = ("pending", "running")


def view(row: dict) -> dict:
    return {
        "id": row["id"],
        "kind": row["kind"],
        "session_id": row["session_id"],
        "status": row["status"],
        "version": row["version"],
        "result": row["result"],
        "created_at": row["created_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
    }


async def _check_startable(conn: AsyncConnection, session: dict) -> None:
    now = datetime.now(UTC)
    if session_rules.is_expired(now, session["status"], session["expires_at"]):
        raise Problem(
            409,
            "hold-expired",
            "Hold has expired",
            "Строк утримання поста минув: під'єднатися треба було до expires_at",
        )
    if not session_rules.can_start(now, session["status"], session["expires_at"]):
        raise Problem(
            409,
            "session-not-startable",
            "Session cannot be started",
            f"Запустити можна лише сесію у стані held; поточний стан — {session['status']}",
        )
    if await operations.has_active(conn, session["id"]):
        raise Problem(
            409,
            "start-in-progress",
            "Start command is in progress",
            "Для цієї сесії вже виконується команда запуску",
            headers={"Retry-After": RETRY_AFTER_S},
        )


async def _start(conn: AsyncConnection, user: User, session_id: str, traceparent: str | None) -> Outcome:
    session = await session_service.load(conn, session_id, user.id, lock=True)
    await _check_startable(conn, session)
    # the hold stays alive while the command is on its way (see services/housekeeping.py)
    await sessions.keep_hold_alive(conn, session_id, config.START_GRACE_S)
    operation_id = str(uuid.uuid4())
    row = await operations.insert(conn, operation_id, user.id, session_id)
    await outbox.emit(
        conn,
        topic=events.DOMAIN_TOPIC,
        key=session_id,
        event_type=events.CHARGING_REQUESTED,
        entity_id=session_id,
        entity_version=session["version"],
        data={
            "operation_id": operation_id,
            "session_id": session_id,
            "user_id": user.id,
            "connector_id": session["connector_id"],
            "station_id": session["station_id"],
            "kw": session["kw"],
        },
        traceparent=traceparent,
    )
    return Outcome(202, view(row), {"Location": f"/v1/operations/{operation_id}", "Retry-After": RETRY_AFTER_S})


async def start(user: User, session_id: str, key: str | None, instance: str, traceparent: str | None) -> Outcome:
    call = Call(user.id, "sessions.start", idempotency.require_key(key), {"session_id": session_id}, instance)
    async with db.connection() as conn, conn.transaction():
        return await idempotency.run(conn, call, lambda: _start(conn, user, session_id, traceparent))


async def get(user: User, operation_id: str) -> dict:
    """Only the owner: a foreign operation and a missing one give the same 404."""
    async with db.connection() as conn:
        row = await operations.get_owned(conn, operation_id, user.id)
    if row is None:
        raise Problem(404, "operation-not-found", "Operation not found", "Операції з таким ідентифікатором немає")
    return row
