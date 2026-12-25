"""Repeat an outgoing call until it gives a final answer; temporary failures are retried with a pause."""

import asyncio
import json
from collections.abc import Awaitable, Callable

import httpx

from ..core.background import pause
from ..core.jsonlog import log


class Temporary(Exception):
    """The answer says nothing final (429, 503, timeout): the same call must be repeated."""


async def until_final[T](call: Callable[[], Awaitable[T]], stop: asyncio.Event, *, what: str, key: str) -> T:
    """Raises `Stopping` when the process is asked to stop while waiting."""
    delay, attempt = 1.0, 0
    while True:
        attempt += 1
        try:
            return await call()
        except (Temporary, httpx.HTTPError, json.JSONDecodeError) as exc:
            # a timeout is included: the result is unknown, only a repeat with the same key tells
            log(
                f"{what}.temporary_failure",
                key=key,
                attempt=attempt,
                reason=str(exc) or type(exc).__name__,
                pause_s=delay,
            )
        await pause(stop, delay)
        delay = min(delay * 2, 5.0)
