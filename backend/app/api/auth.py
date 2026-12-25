"""Routes of login, logout and the profile (Web О3.1)."""

from fastapi import APIRouter, Depends, Response

from ..models.generated import LoginRequest
from ..services import auth
from ..services.auth import User
from .deps import current_user

router = APIRouter(prefix="/v1")


@router.post("/auth/login")
async def login(body: LoginRequest) -> dict:
    return await auth.login(body)


@router.post("/auth/logout", status_code=204)
async def logout(user: User = Depends(current_user)) -> Response:
    await auth.logout(user)
    return Response(status_code=204)


@router.get("/me")
async def me(user: User = Depends(current_user)) -> dict:
    return auth.profile(user)
