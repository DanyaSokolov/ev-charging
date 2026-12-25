"""Dependencies of the Web routers: the user of a login token (`current_user`, `staff_user`)."""

from fastapi import Depends, Request

from ..core.problems import Problem
from ..services import auth as auth_service
from ..services.auth import User


async def current_user(request: Request) -> User:
    scheme, _, token = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        raise auth_service.unauthorized("Потрібен заголовок Authorization: Bearer <токен>")
    user = await auth_service.authenticate(token.strip())
    request.state.user_id = user.id  # for the log line of the request
    return user


async def staff_user(user: User = Depends(current_user)) -> User:
    if user.role != "staff":
        raise Problem(403, "forbidden", "Staff role required", "Ця дія доступна лише персоналу станції")
    return user
