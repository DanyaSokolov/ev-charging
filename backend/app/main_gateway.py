"""A WebSocket gateway process (gateway-a, gateway-b): `python -m app.core.serve app.main_gateway:app`."""

import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api import health, ws
from .core import config, db
from .core.appfactory import create_app
from .core.jsonlog import log
from .services import realtime
from .workers import notification_reader


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool(size=2)
    tasks = [asyncio.create_task(notification_reader.read_forever()), asyncio.create_task(realtime.watch())]
    log("gateway.started", version=config.APP_VERSION)

    yield

    for task in tasks:
        task.cancel()
    for task in tasks:
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task
    await db.close_pool()
    log("gateway.stopped")


app = create_app([health.router, ws.router], lifespan)
