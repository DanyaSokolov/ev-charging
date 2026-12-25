"""Client of the station controller - the slow external system of the card (simulator tools/external-sim).

Every call carries Idempotency-Key = operation id: the controller remembers the final answer of a
key, so a repeat after a timeout or after a crash of the worker creates no second start.
"""

import asyncio

import httpx

from ..core import config
from .retry import Temporary, until_final


def client() -> httpx.AsyncClient:
    return httpx.AsyncClient(base_url=config.EXTERNAL_URL, timeout=config.EXTERNAL_TIMEOUT_S)


async def _start(http: httpx.AsyncClient, operation_id: str, body: dict, trace: dict[str, str]) -> dict:
    reply = await http.post(config.EXTERNAL_ROUTE, json=body, headers={"Idempotency-Key": operation_id, **trace})
    if reply.status_code == 200:
        return reply.json()
    if 400 <= reply.status_code < 500:
        return {"status": "rejected", "reason": f"контролер відхилив запит (HTTP {reply.status_code})"}
    raise Temporary(f"HTTP {reply.status_code}")


async def start(
    http: httpx.AsyncClient, operation_id: str, body: dict, trace: dict[str, str], stop: asyncio.Event
) -> dict:
    """`{"status": "accepted", "effect_id": ...}` or `{"status": "rejected", "reason": ...}`."""
    return await until_final(lambda: _start(http, operation_id, body, trace), stop, what="external", key=operation_id)
