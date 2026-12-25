"""WebSocket connections of ONE gateway process and delivery of notifications to them (Web ЛР5).

A connection lives in one process only; the shared database gives no access to a socket of the
other gateway, so every gateway reads the whole topic `notifications` and serves its own users.
Sending never blocks the reader: every connection has a bounded queue; overflow closes it (1013).
"""

import asyncio
import contextlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime

from fastapi import WebSocket

from ..core import config, lifecycle
from ..core.jsonlog import log
from ..domain import events

FRAME_FIELDS = ("id", "position", "kind", "payload", "created_at")


@dataclass(eq=False)
class Connection:
    socket: WebSocket
    user_id: str
    auth_session_id: str
    expires_at: datetime
    queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=config.WS_SEND_BUFFER))
    closing: bool = False


_connections: dict[str, set[Connection]] = {}


def register(conn: Connection) -> None:
    _connections.setdefault(conn.user_id, set()).add(conn)
    log("ws.opened", user_id=conn.user_id)


def unregister(conn: Connection) -> None:
    group = _connections.get(conn.user_id, set())
    group.discard(conn)
    if not group:
        _connections.pop(conn.user_id, None)
    log("ws.closed", user_id=conn.user_id)


def count() -> dict:
    return {
        "instance": config.INSTANCE,
        "connections": sum(len(group) for group in _connections.values()),
        "users": len(_connections),
    }


async def close(conn: Connection, code: int, reason: str) -> None:
    if conn.closing:
        return
    conn.closing = True
    with contextlib.suppress(Exception):
        await conn.socket.close(code=code, reason=reason)
    log("ws.closed_by_gateway", user_id=conn.user_id, code=code, reason=reason)


async def _deliver(data: dict, mine: list[Connection]) -> None:
    frame = json.dumps({"type": "notification", **{name: data[name] for name in FRAME_FIELDS}}, ensure_ascii=False)
    for conn in mine:
        try:
            conn.queue.put_nowait(frame)
        except asyncio.QueueFull:  # slow client: the buffer has a limit, the feed keeps the history
            await close(conn, 1013, "send buffer overflow")
    if mine:
        log("ws.delivered", user_id=data["user_id"], position=data["position"], connections=len(mine))


async def on_event(raw: bytes) -> None:
    """One message of the topic `notifications`: a notification or the signal of a logout."""
    event = events.parse(raw)
    if event is None:
        return
    data = event["data"]
    mine = list(_connections.get(data.get("user_id"), ()))
    if event["type"] == events.SESSION_REVOKED:
        for conn in mine:
            if conn.auth_session_id == data.get("auth_session_id"):
                await close(conn, 1008, "logged out")
    elif event["type"] == events.NOTIFICATION:
        await _deliver(data, mine)


async def _drain(everyone: list[Connection]) -> None:
    for index, conn in enumerate(everyone):
        await close(conn, 1012, "service restart")
        if index % 10 == 9:
            await asyncio.sleep(0.1)  # in portions: the clients do not reconnect all at once


async def watch() -> None:
    """Closes connections of expired logins; on SIGTERM closes everything gradually with 1012 (О6.3)."""
    while True:
        await asyncio.sleep(0.2)
        everyone = [conn for group in _connections.values() for conn in group]
        if lifecycle.is_draining():
            await _drain(everyone)
            continue
        now = datetime.now(UTC)
        for conn in everyone:
            if conn.expires_at <= now:
                await close(conn, 1008, "login expired")
