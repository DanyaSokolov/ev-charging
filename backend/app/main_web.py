"""The Web API process (app-a, app-b): `python -m app.core.serve app.main_web:app`.

State lives only in PostgreSQL, so the two instances behind nginx are interchangeable.
"""

import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api import auth, health, notifications, sessions, stations
from .core import config, db
from .core.appfactory import create_app
from .core.jsonlog import log
from .services import housekeeping


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    keeper = asyncio.create_task(housekeeping.loop())
    log("app.started", version=config.APP_VERSION, invariant_mode=config.INVARIANT_MODE)

    yield  # uvicorn comes back here only after the started requests have finished

    keeper.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await keeper
    await db.close_pool()
    log("app.stopped")


app = create_app([health.router, auth.router, stations.router, sessions.router, notifications.router], lifespan)
