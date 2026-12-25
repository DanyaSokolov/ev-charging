"""The `api` process of the DPC part: `uvicorn app.main_dpc:app --host 0.0.0.0 --port 8000`.

It owns the shared resource station_power: session starts are accepted into a bounded queue and
processed by the worker pool or by Ray tasks; the same process serves the parallel computation,
the Spark report, the stream panel and the resource side of the coordinated role.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api import compute, coordination, health, panel, reports, session_starts
from .core import db
from .core.appfactory import create_app
from .core.jsonlog import log
from .services.pipeline import pipeline


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    await pipeline.start()
    pipeline.install_sigterm()
    log("api.started")

    yield

    await pipeline.stop()
    await db.close_pool()
    log("api.stopped")


app = create_app(
    [health.router, session_starts.router, compute.router, reports.router, panel.router, coordination.router], lifespan
)
