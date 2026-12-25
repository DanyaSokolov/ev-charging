"""Use-cases of the receiver route: accept a request "start the session" and read its state (DPC labs 1, 3).

Order of an acceptance: 1) refuse while shutting down (503); 2) take a place in the bounded queue
or refuse with 429 - before any database work, so a refusal under overload costs no query and
stores nothing; 3) store the request (and its Idempotency-Key) in one transaction; 4) let the
worker that holds the place process it.
"""

from dataclasses import dataclass

from psycopg import AsyncConnection

from ..core import db
from ..core.problems import Problem
from ..domain import session_start as rules
from ..models.generated import SessionStart
from ..repositories import power as power_repo
from ..repositories import session_starts as repo
from .pipeline import pipeline


@dataclass(frozen=True)
class Accepted:
    id: str
    state: str
    reason: str | None
    replayed: bool  # True: the request had been accepted before, nothing new is queued


async def accept(body: SessionStart, idempotency_key: str | None) -> Accepted:
    if pipeline.draining:
        raise Problem(503, "shutting-down", "Service is shutting down", headers={"Retry-After": "5"})
    item = pipeline.reserve(body.session_id, body.station_id, body.kw)
    try:
        accepted = await _store(body, idempotency_key)
    except BaseException:
        pipeline.drop(item)
        raise
    if accepted.replayed:
        pipeline.drop(item)
    else:
        pipeline.admit(item)
    return accepted


async def _store(body: SessionStart, key: str | None) -> Accepted:
    async with db.connection() as conn:
        if not await power_repo.station_exists(conn, body.station_id):
            raise Problem(422, "unknown-station", "Unknown station", f"Станції {body.station_id} немає")
        async with conn.transaction():
            digest = rules.body_hash(body.session_id, body.station_id, body.kw)
            if key is not None and not await repo.insert_key(conn, key, digest, body.session_id):
                return await _replay_key(conn, key, digest)
            if await repo.insert_request(conn, body.session_id, body.station_id, body.kw):
                return Accepted(body.session_id, "queued", None, replayed=False)
            if key is not None:  # a new key for a known session: the exception rolls the key back
                raise Problem(409, "session-conflict", "session_id already exists")
            return _replay_session(await repo.get(conn, body.session_id), body)


async def _replay_key(conn: AsyncConnection, key: str, digest: str) -> Accepted:
    """The same Idempotency-Key again: the same request with the same body, 409 with another one."""
    known = await repo.get_key(conn, key)
    if known["body_hash"] != digest:
        raise Problem(409, "idempotency-conflict", "Idempotency-Key was used with another body")
    row = await repo.get(conn, known["request_id"])
    if row is None:
        raise Problem(409, "request-in-progress", "The first request with this key is still being accepted")
    return Accepted(row["id"], row["state"], row["reason"], replayed=True)


def _replay_session(row: dict, body: SessionStart) -> Accepted:
    """The same session_id without a key: one acceptance, the same identifier."""
    if not rules.same_request(row, body.station_id, body.kw):
        raise Problem(409, "session-conflict", "session_id already exists with other parameters")
    return Accepted(row["id"], row["state"], row["reason"], replayed=True)


async def get_state(request_id: str) -> dict:
    async with db.connection() as conn:
        row = await repo.get(conn, request_id)
        if row is None:
            raise Problem(404, "not-found", "No such request")
        timing = {name: row[name] for name in ("queue_ms", "process_ms", "deliver_ms")}
        if row["state"] in rules.TERMINAL:
            marks, first = pipeline.timelog.delivered(request_id)
            if first:  # this GET is the first one that gives the final state to a client
                await repo.set_delivered(conn, request_id, marks.deliver_ms())
            if marks is not None and marks.delivered is not None:
                timing |= {"deliver_ms": round(marks.deliver_ms(), 3), "order_ok": marks.ordered()}
    return {**row, "session_id": row["id"], "timing": timing}
