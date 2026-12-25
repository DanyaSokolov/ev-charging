"""Periodic work of a Web API instance: expire holds, remove old idempotency keys, logins, tickets.

Every statement works in batches with FOR UPDATE SKIP LOCKED, so app-a and app-b run it at the
same time without waiting for each other or doing a release twice.
"""

import asyncio

import psycopg

from ..core import config, db
from ..core.jsonlog import log
from ..repositories import idempotency, sessions, users


async def once() -> dict[str, int]:
    batch = config.CLEANUP_BATCH
    async with db.connection() as conn:
        async with conn.transaction():
            expired = await sessions.expire_holds(conn, batch)
        return {
            "holds_expired": expired,
            "keys_deleted": await idempotency.delete_expired(conn, batch),
            "logins_deleted": await users.delete_expired_logins(conn, batch),
            "tickets_deleted": await users.delete_old_tickets(conn, batch),
        }


async def loop() -> None:
    while True:
        await asyncio.sleep(config.HOUSEKEEPING_PERIOD_S)
        try:
            done = await once()
            if any(done.values()):
                log("housekeeping", **done)
        except asyncio.CancelledError:
            raise
        except (psycopg.Error, OSError, TimeoutError) as exc:
            log("housekeeping.error", error=type(exc).__name__)
