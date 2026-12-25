"""The effect receiver of the shared resource station_power (DPC labs 1 and 3).

The domain effect is "session start", its key is session_id. The receiver is called by the local
worker pool and by the HTTP effect route that Ray tasks call; nothing else allocates power.

locked       one transaction: the row lock of the station (the critical section: check and
             change), the effect row with the unique key, the decision.
unprotected  the same steps as separate statements without a lock - the comparison mode of the
             experiment, only for the test station: concurrent workers lose updates and exceed
             the limit.

`release` returns the power of a finished session; the Web part calls it inside its own transaction.
"""

import asyncio

from psycopg import AsyncConnection

from ..core import config, db
from ..core.jsonlog import log
from ..core.problems import Problem
from ..domain import power as rule
from ..domain.power import Decision
from ..models.generated import SessionStart
from ..repositories import power as repo

UNPROTECTED_STATIONS = frozenset({"test-unprotected"})


def _unknown_station(station_id: str) -> Problem:
    return Problem(422, "unknown-station", "Unknown station", f"Станції {station_id} немає")


async def apply_effect(session_id: str, station_id: str, kw: int) -> Decision:
    """RESOURCE_MODE=unprotected changes only the test station; every other one stays protected."""
    if config.RESOURCE_MODE == "unprotected" and station_id in UNPROTECTED_STATIONS:
        return await _apply_unprotected(session_id, station_id, kw)
    return await _apply_locked(session_id, station_id, kw)


async def _apply_locked(session_id: str, station_id: str, kw: int) -> Decision:
    async with db.connection() as conn, conn.transaction():
        # The row lock is taken FIRST. Inserting the effect row before it would take a KEY SHARE
        # lock on the same station row (foreign key); two transactions that both hold it and both
        # ask for the update lock deadlock.
        station = await repo.read_station(conn, station_id, lock=True)
        if station is None:
            raise _unknown_station(station_id)
        if not await repo.insert_effect(conn, session_id, station_id, kw):
            stored = await repo.count_delivery(conn, session_id)
            return Decision(stored["decision"], stored["reason"], duplicate=True)

        decision = rule.decide(station["limit_kw"], station["allocated_kw"], kw)
        if decision.decision == rule.ACCEPTED:
            await repo.add_allocated(conn, station_id, kw)
        await repo.store_decision(conn, session_id, decision.decision, decision.reason)
        return decision


async def _apply_unprotected(session_id: str, station_id: str, kw: int) -> Decision:
    """No lock and no transaction around check + change: read, decide, write the value computed
    from what was read. Two workers that read the same allocated_kw both write read + kw."""
    async with db.connection() as conn:
        station = await repo.read_station(conn, station_id)
        await asyncio.sleep(config.UNPROTECTED_GAP_MS / 1000)  # other workers read the same value meanwhile
        decision = rule.decide(station["limit_kw"], station["allocated_kw"], kw)
        if decision.decision == rule.ACCEPTED:
            await repo.overwrite_allocated(conn, station_id, station["allocated_kw"] + kw)
        await repo.insert_decided_effect(conn, session_id, station_id, kw, decision.decision, decision.reason)
    return decision


async def receive(effect: SessionStart, request_id: str) -> Decision:
    """The HTTP delivery of an effect (Ray tasks). Always the protected path."""
    if config.RECEIVER_DELAY_MS:
        await asyncio.sleep(config.RECEIVER_DELAY_MS / 1000)  # a slow receiver: the backpressure experiment
    decision = await _apply_locked(effect.session_id, effect.station_id, effect.kw)
    log(
        "effect.received",
        session_id=effect.session_id,
        decision=decision.decision,
        duplicate=decision.duplicate,
        request_id=request_id,
    )
    return decision


async def release(conn: AsyncConnection, session_id: str) -> bool:
    """Return the power of a finished session to its station, exactly once.

    Runs inside the caller's open transaction and opens nothing itself. True: the power was
    released now; False: there is nothing to release (no effect, a rejected one, already released).
    The station row is locked before the effect row, in the same order as the receiver.
    """
    station_id = await repo.effect_station(conn, session_id)
    if station_id is None:
        return False
    await repo.read_station(conn, station_id, lock=True)
    kw = await repo.mark_released(conn, session_id)
    if kw is None:
        return False
    await repo.add_allocated(conn, station_id, -kw)
    return True


async def station_state(station_id: str) -> dict:
    async with db.connection() as conn:
        state = await repo.station_state(conn, station_id)
    if state is None:
        raise Problem(404, "not-found", "No such station")
    state["invariant_ok"] = rule.invariant_ok(state["limit_kw"], state["allocated_kw"], state["sessions_kw"])
    return state
