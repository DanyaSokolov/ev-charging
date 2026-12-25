"""Routes of the notification feed and of WebSocket tickets (Web ЛР5)."""

from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse

from ..services import notifications
from ..services.auth import User
from .deps import current_user

router = APIRouter(prefix="/v1")


@router.get("/me/notifications")
async def feed(
    after: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=50),
    user: User = Depends(current_user),
) -> dict:
    return await notifications.feed(user, after, limit)


@router.get("/me/notifications/head")
async def head(user: User = Depends(current_user)) -> dict:
    return await notifications.head(user)


@router.post("/ws-tickets", status_code=201)
async def ws_ticket(user: User = Depends(current_user)) -> JSONResponse:
    return JSONResponse(await notifications.issue_ticket(user), status_code=201)
