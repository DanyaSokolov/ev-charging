"""Service routes of every HTTP process: GET /health, GET /ready, GET /metrics, GET /metrics/prom (open, no token)."""

from fastapi import APIRouter
from fastapi.responses import JSONResponse, PlainTextResponse

from ..core import config, db, lifecycle, metrics

router = APIRouter()


@router.get("/health")
async def health() -> dict[str, str]:
    """Liveness: the process answers. No database call, so it stays fast under load."""
    return {"status": "ok", "instance": config.INSTANCE, "version": config.APP_VERSION}


@router.get("/ready")
async def ready() -> JSONResponse:
    """Readiness: this instance may receive requests (database reachable, not shutting down)."""
    if lifecycle.is_draining():
        return JSONResponse({"status": "draining"}, status_code=503, headers={"Retry-After": "1"})
    if not await db.ping():
        return JSONResponse({"status": "database unavailable"}, status_code=503, headers={"Retry-After": "1"})
    return JSONResponse({"status": "ready", "instance": config.INSTANCE})


@router.get("/metrics")
async def get_metrics() -> dict[str, object]:
    return metrics.snapshot()


@router.get("/metrics/prom", response_class=PlainTextResponse)
async def get_metrics_prometheus() -> str:
    return metrics.prometheus()
