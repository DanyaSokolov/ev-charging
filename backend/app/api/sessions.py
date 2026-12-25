"""Routes of charge sessions: the main operation, the list, the object, the change, the stop,
the start command and its operation (Web ЛР1, ЛР2, ЛР4)."""

from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.responses import JSONResponse

from ..models.generated import SessionCreate, SessionUpdate
from ..services import operations, sessions
from ..services.auth import User
from .deps import current_user
from .responses import from_outcome

router = APIRouter(prefix="/v1")


def _session(row: dict) -> JSONResponse:
    return JSONResponse(sessions.view(row), headers={"ETag": sessions.etag(row["version"])})


@router.post("/sessions", status_code=201)
async def create_session(
    body: SessionCreate,
    request: Request,
    user: User = Depends(current_user),
    idempotency_key: str | None = Header(default=None),
) -> JSONResponse:
    outcome = await sessions.create(user, body, idempotency_key, request.url.path, request.state.traceparent)
    return from_outcome(outcome)


@router.get("/sessions")
async def list_sessions(
    cursor: str | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=50),
    user: User = Depends(current_user),
) -> dict:
    return await sessions.list_page(user, cursor, limit)


@router.get("/sessions/{session_id}")
async def get_session(session_id: str, user: User = Depends(current_user)) -> JSONResponse:
    return _session(await sessions.get(user, session_id))


@router.patch("/sessions/{session_id}")
async def update_session(
    session_id: str,
    body: SessionUpdate,
    user: User = Depends(current_user),
    if_match: str | None = Header(default=None),
) -> JSONResponse:
    return _session(await sessions.set_target(user, session_id, if_match, body.target_percent))


@router.post("/sessions/{session_id}/cancel")
async def stop_session(session_id: str, request: Request, user: User = Depends(current_user)) -> JSONResponse:
    return _session(await sessions.stop(user, session_id, request.state.traceparent))


@router.post("/sessions/{session_id}/starts", status_code=202)
async def start_charging(
    session_id: str,
    request: Request,
    user: User = Depends(current_user),
    idempotency_key: str | None = Header(default=None),
) -> JSONResponse:
    outcome = await operations.start(user, session_id, idempotency_key, request.url.path, request.state.traceparent)
    return from_outcome(outcome)


@router.get("/operations/{operation_id}")
async def get_operation(operation_id: str, user: User = Depends(current_user)) -> JSONResponse:
    row = await operations.get(user, operation_id)
    headers = {"Retry-After": operations.RETRY_AFTER_S} if row["status"] in operations.ACTIVE else {}
    return JSONResponse(operations.view(row), headers=headers)
