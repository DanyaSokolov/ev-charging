"""The resource side of the coordinated role "power balancer" (DPC lab 6).

Fencing lives here, on the resource, not in the coordinator. One transaction (under one advisory
lock, so a registration and a write cannot interleave) checks the generation of the writer
against the largest registered generation, changes the limit of the post and appends the
history record. Invariant: the sum of the post limits of a station <= limit_kw of the station.
With FENCING=off (the comparison mode, only for the test station) the generation is not checked.
"""

import asyncio
from typing import Any

from psycopg import AsyncConnection

from ..core import config, db
from ..core.etcd import Etcd
from ..core.jsonlog import log
from ..core.problems import Problem
from ..domain import fencing
from ..models.generated import GenerationRegistration, LimitWrite
from ..repositories import coordination as repo

UNFENCED_STATIONS = frozenset({"test-nofence"})


def _role_in_etcd() -> dict[str, Any]:
    """The owner of the role key; its generation is the etcd revision at which the key was created."""
    try:
        key = Etcd(config.ETCD_URL).get(config.ROLE_KEY)
    except (OSError, ValueError, KeyError) as error:
        return {"owner": None, "generation": None, "lease": None, "etcd": f"unavailable: {type(error).__name__}"}
    if key is None:
        return {"owner": None, "generation": None, "lease": None, "etcd": "ok"}
    return {"owner": key["value"], "generation": key["create_revision"], "lease": key["lease"], "etcd": "ok"}


async def coordinator() -> dict[str, Any]:
    role = await asyncio.to_thread(_role_in_etcd)
    async with db.connection() as conn:
        registered = await repo.current_generation(conn)
    return {"role": config.ROLE_KEY, **role, "registered": registered, "fencing": config.FENCING}


async def register(body: GenerationRegistration) -> dict[str, Any]:
    """A new owner registers its generation; an older one than the registered is refused."""
    async with db.connection() as conn, conn.transaction():
        await repo.lock_registry(conn)
        current = await repo.current_generation(conn)
        verdict = fencing.registration(current, body.owner, body.generation)
        newest = current["generation"] if current else None
        if verdict.new:
            await repo.insert_generation(conn, body.generation, body.owner)
        if verdict.new or not verdict.accepted:  # a plain repeat adds nothing to the history
            record = {"accepted": verdict.accepted, "reason": verdict.reason, "current_generation": newest}
            await repo.record_registration(conn, {**body.model_dump(), **record, "fencing": config.FENCING})
    log("generation.register", owner=body.owner, generation=body.generation, accepted=verdict.accepted)
    if not verdict.accepted:
        raise _refused("Generation is not accepted", verdict.reason, newest)
    return {"registered": True, "generation": body.generation, "owner": body.owner}


def _refused(title: str, reason: str, current_generation: int | None, **extra: Any) -> Problem:
    return Problem(409, reason, title, reason=reason, current_generation=current_generation, **extra)


async def write_limit(station_id: str, post_id: str, body: LimitWrite) -> dict[str, Any]:
    """The protected write: the generation check, the change and the history record are one transaction."""
    if not config.FENCING and station_id not in UNFENCED_STATIONS:
        raise Problem(403, "unsafe-mode", "FENCING=off works only with the test station test-nofence")
    async with db.connection() as conn, conn.transaction():
        await repo.lock_registry(conn)
        known = await repo.operation(conn, body.op_id) if body.op_id is not None else None
        if known is not None:  # a repeated delivery of the same operation returns the stored answer
            return _stored_answer(known)
        record = await _apply_write(conn, station_id, post_id, body)
    if not record["accepted"]:
        log("write.fenced", owner=body.owner, generation=body.generation, post=post_id, reason=record["reason"])
        raise _refused(
            "Write rejected by the generation check", record["reason"], record["current_generation"], seq=record["seq"]
        )
    return {**record, "repeated": False}


def _stored_answer(known: dict) -> dict[str, Any]:
    if not known["accepted"]:
        raise _refused("Write rejected", known["reason"], known["current_generation"], seq=known["seq"])
    return {**known, "repeated": True}


async def _apply_write(conn: AsyncConnection, station_id: str, post_id: str, body: LimitWrite) -> dict[str, Any]:
    """Inside the transaction of the write. An accepted and a rejected write both go to the history."""
    post = await repo.post(conn, station_id, post_id)
    if post is None:
        raise Problem(404, "not-found", "No such post")
    current = await repo.current_generation(conn)
    newest = current["generation"] if current else None
    reason = fencing.write_refusal(newest, body.generation) if config.FENCING else None
    record = {
        **body.model_dump(),
        "station_id": station_id,
        "post_id": post_id,
        "accepted": reason is None,
        "reason": reason,
        "current_generation": newest,
        "station_sum_after": None,
        "station_limit": post["station_limit"],
        "fencing": config.FENCING,
    }
    if reason is None:
        record["station_sum_after"] = await repo.set_post_limit(conn, station_id, post_id, body.limit_kw)
    record["seq"] = await repo.record_write(conn, record)
    return record


async def posts(station_id: str) -> dict[str, Any]:
    async with db.connection() as conn:
        limit_kw = await repo.station_limit(conn, station_id)
        if limit_kw is None:
            raise Problem(404, "not-found", "No such station")
        limits = await repo.post_limits(conn, station_id)
    total = sum(post["limit_kw"] for post in limits)
    return {
        "station_id": station_id,
        "limit_kw": limit_kw,
        "posts": limits,
        "posts_sum_kw": total,
        "invariant_ok": total <= limit_kw,
    }


async def history(station_id: str, limit: int) -> dict[str, Any]:
    async with db.connection() as conn:
        rows = await repo.recent_history(conn, station_id, limit)
    return {"station_id": station_id, "count": len(rows), "history": rows}


async def check_history(station_id: str) -> dict[str, Any]:
    """One request checks the whole history of a station (rules: domain/fencing.py)."""
    async with db.connection() as conn:
        rows = await repo.history(conn, station_id)
    return fencing.check_history(station_id, rows)
