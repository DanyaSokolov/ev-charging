"""WebSocket route of a gateway (Web О5.1): the Origin and the one-time ticket are checked BEFORE accept()."""

import asyncio
import json

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from ..core import config, lifecycle
from ..core.jsonlog import log
from ..services import notifications, realtime

router = APIRouter()


@router.get("/connections")
async def count() -> dict:
    """For the experiments: how many connections this gateway holds."""
    return realtime.count()


async def _refuse(socket: WebSocket, code: int, reason: str) -> None:
    log("ws.refused", reason=reason, origin=socket.headers.get("origin"))
    await socket.close(code=code, reason=reason)  # before accept(): the handshake answers HTTP 403


async def _serve(socket: WebSocket, conn: realtime.Connection) -> None:
    async def write() -> None:
        while True:
            await socket.send_text(await conn.queue.get())

    writer = asyncio.create_task(write())
    try:
        await socket.send_text(json.dumps({"type": "hello", "gateway": config.INSTANCE}))
        while True:
            await socket.receive_text()  # the client sends nothing meaningful; this detects the close
    except WebSocketDisconnect, RuntimeError:  # RuntimeError: closed by the gateway itself while waiting
        pass
    finally:
        writer.cancel()


@router.websocket("/v1/ws")
async def notifications_socket(socket: WebSocket) -> None:
    if lifecycle.is_draining():
        return await _refuse(socket, 1012, "service restart")
    if socket.headers.get("origin") != config.CLIENT_ORIGIN:
        return await _refuse(socket, 1008, "origin not allowed")
    owner = await notifications.use_ticket(socket.query_params.get("ticket", ""))
    if owner is None:
        return await _refuse(socket, 1008, "ticket is invalid, used or expired")

    await socket.accept()
    conn = realtime.Connection(socket, owner["user_id"], owner["auth_session_id"], owner["expires_at"])
    realtime.register(conn)
    try:
        await _serve(socket, conn)
    finally:
        realtime.unregister(conn)
