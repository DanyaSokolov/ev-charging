"""The shared resource station_power against a real database: allocation and release of power.

Runs when DATABASE_URL points to a migrated database, for example the one of the compose project:
    DATABASE_URL=postgresql://app:app@localhost:5433/app uv run pytest -q tests/test_dpc_power.py
The sessions have unique identifiers and every allocated kW is released, so the data of the
station is the same after the tests.
"""

import asyncio
import os
import uuid
from collections.abc import Awaitable, Callable

import pytest

from app.core import db
from app.domain import power as rule
from app.services import power

pytestmark = pytest.mark.skipif(not os.environ.get("DATABASE_URL"), reason="DATABASE_URL is not set")

STATION = "st-city"  # limit 150 kW


def run(scenario: Callable[[], Awaitable[None]]) -> None:
    async def with_pool() -> None:
        await db.open_pool(size=8)
        try:
            await scenario()
        finally:
            await db.close_pool()

    asyncio.run(with_pool())


def session() -> str:
    return f"s-test-{uuid.uuid4().hex}"


async def release(session_id: str) -> bool:
    async with db.connection() as conn, conn.transaction():
        return await power.release(conn, session_id)


def test_release_returns_the_power_exactly_once():
    async def scenario() -> None:
        before = await power.station_state(STATION)
        sid = session()
        assert (await power.apply_effect(sid, STATION, 7)).decision == rule.ACCEPTED
        held = await power.station_state(STATION)
        assert held["allocated_kw"] == before["allocated_kw"] + 7 and held["invariant_ok"]

        assert await release(sid) is True
        assert await release(sid) is False  # a repeat releases nothing
        after = await power.station_state(STATION)
        assert after["allocated_kw"] == before["allocated_kw"] and after["invariant_ok"]
        assert after["released_sessions"] == before["released_sessions"] + 1

    run(scenario)


def test_concurrent_releases_of_one_session_release_once():
    async def scenario() -> None:
        before = await power.station_state(STATION)
        sid = session()
        await power.apply_effect(sid, STATION, 11)
        results = await asyncio.gather(*(release(sid) for _ in range(6)))
        assert sorted(results) == [False] * 5 + [True]
        after = await power.station_state(STATION)
        assert after["allocated_kw"] == before["allocated_kw"] and after["invariant_ok"]

    run(scenario)


def test_nothing_to_release_for_an_unknown_or_rejected_session():
    async def scenario() -> None:
        before = await power.station_state(STATION)
        sid = session()
        rejected = await power.apply_effect(sid, STATION, before["limit_kw"] + 1)
        assert (rejected.decision, rejected.reason) == (rule.REJECTED, rule.LIMIT_EXCEEDED)
        assert await release(sid) is False
        assert await release(session()) is False
        assert (await power.station_state(STATION))["allocated_kw"] == before["allocated_kw"]

    run(scenario)


def test_release_is_undone_with_the_transaction_of_the_caller():
    async def scenario() -> None:
        sid = session()
        await power.apply_effect(sid, STATION, 5)
        held = await power.station_state(STATION)
        with pytest.raises(RuntimeError):
            async with db.connection() as conn, conn.transaction():
                assert await power.release(conn, sid) is True
                raise RuntimeError("the caller failed after the release")
        assert (await power.station_state(STATION))["allocated_kw"] == held["allocated_kw"]
        assert await release(sid) is True

    run(scenario)


def test_starts_releases_and_repeats_keep_the_invariant():
    async def scenario() -> None:
        before = await power.station_state(STATION)
        sessions = [session() for _ in range(40)]
        starts = [power.apply_effect(sid, STATION, 11) for sid in sessions for _ in range(2)]  # every effect twice
        decisions = await asyncio.gather(*starts)
        assert sum(not decision.duplicate for decision in decisions) == len(sessions)
        full = await power.station_state(STATION)
        assert full["invariant_ok"] and full["allocated_kw"] <= full["limit_kw"]

        released = await asyncio.gather(*(release(sid) for sid in sessions for _ in range(2)))
        accepted = (full["allocated_kw"] - before["allocated_kw"]) // 11
        assert sum(released) == accepted
        after = await power.station_state(STATION)
        assert after["allocated_kw"] == before["allocated_kw"] and after["invariant_ok"]

    run(scenario)
