"""Request id, one JSON log line per request, request metrics, the browser-origin guard and CORS.

X-Request-ID: taken from the request when it looks sane, otherwise a new one; returned in the
response. X-Instance tells the client which instance answered. The log line has the route
TEMPLATE (/v1/sessions/{id}), not the path with ids; headers with passwords or tokens are never
logged. A valid `traceparent` gives `trace_id` in the log line.

CORS: the only allowed browser origin is CLIENT_ORIGIN (no "*", the Origin is not mirrored).
A request with another Origin (or Sec-Fetch-Site: cross-site without an allowed Origin) that
changes state is refused with 403 BEFORE the route runs; its preflight is refused as well.
"""

import re
import time
import uuid

from fastapi import FastAPI, Request, Response
from starlette.middleware.base import RequestResponseEndpoint

from . import config, lifecycle, metrics, problems, tracing
from .jsonlog import log

_SANE_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
SAFE_METHODS = ("GET", "HEAD", "OPTIONS")
_SERVICE_ROUTES = {"/health", "/ready", "/metrics", "/metrics/prom"}
ALLOW_METHODS = "GET, POST, PATCH, PUT, DELETE, OPTIONS"
ALLOW_HEADERS = "Authorization, Content-Type, Idempotency-Key, If-Match, Traceparent, X-Request-ID"
EXPOSE_HEADERS = "Location, ETag, Retry-After, X-Request-ID, X-Instance, Idempotency-Replayed"


def _route_template(request: Request) -> str:
    route = request.scope.get("route")
    return getattr(route, "path", "unmatched")


def _origin_verdict(request: Request) -> str:
    """ "none" (not a browser cross-origin request), "allowed" or "foreign"."""
    origin = request.headers.get("origin")
    if origin is None:
        return "foreign" if request.headers.get("sec-fetch-site") == "cross-site" else "none"
    return "allowed" if origin == config.CLIENT_ORIGIN else "foreign"


async def _guarded(request: Request, call_next: RequestResponseEndpoint) -> Response:
    verdict = _origin_verdict(request)
    preflight = request.method == "OPTIONS" and "access-control-request-method" in request.headers

    if verdict == "foreign" and (preflight or request.method not in SAFE_METHODS):
        return problems.Problem(
            403, "origin-not-allowed", "Origin is not allowed", "Запити з цього походження не приймаються"
        ).response(request.url.path)

    if preflight:
        response = Response(status_code=204)
        response.headers["Access-Control-Allow-Methods"] = ALLOW_METHODS
        response.headers["Access-Control-Allow-Headers"] = ALLOW_HEADERS
        response.headers["Access-Control-Max-Age"] = "600"
    else:
        try:
            response = await call_next(request)
        except Exception as exc:
            response = problems.crash(request, exc)

    if verdict == "allowed":
        response.headers["Access-Control-Allow-Origin"] = config.CLIENT_ORIGIN
        response.headers["Access-Control-Expose-Headers"] = EXPOSE_HEADERS
    response.headers.append("Vary", "Origin")
    return response


async def observe(request: Request, call_next: RequestResponseEndpoint) -> Response:
    incoming = request.headers.get("x-request-id", "")
    request_id = incoming if _SANE_ID.match(incoming) else str(uuid.uuid4())
    request.state.request_id = request_id
    trace = tracing.trace_id(request.headers.get("traceparent"))
    request.state.traceparent = request.headers.get("traceparent") if trace else None

    started = time.perf_counter()
    metrics.request_started()
    response = await _guarded(request, call_next)
    elapsed_ms = (time.perf_counter() - started) * 1000
    route = _route_template(request)
    # /health and /metrics are not counted in the latencies: under load they would hide real requests
    metrics.request_finished(response.status_code, elapsed_ms, count_latency=route not in _SERVICE_ROUTES)

    fields: dict[str, object] = {
        "request_id": request_id,
        "method": request.method,
        "route": route,
        "status": response.status_code,
        "duration_ms": round(elapsed_ms, 1),
    }
    if trace:
        fields["trace_id"] = trace
    user_id = getattr(request.state, "user_id", None)
    if user_id:
        fields["user_id"] = user_id
    if lifecycle.is_draining():
        fields["draining"] = True
    log("http.request", **fields)

    response.headers["X-Request-ID"] = request_id
    response.headers["X-Instance"] = config.INSTANCE
    response.headers["Server-Timing"] = f"app;dur={elapsed_ms:.1f}"
    if lifecycle.is_draining():
        response.headers["Connection"] = "close"  # the listener closes soon: do not reuse this connection
    return response


def install(app: FastAPI) -> None:
    app.middleware("http")(observe)
