"""Dependency of the DPC routers: the service token from the settings.

Use: `APIRouter(prefix="/v1", dependencies=[Depends(require_service_token)])`.
"""

import hmac

from fastapi import Request

from ..core import config
from ..core.problems import Problem


async def require_service_token(request: Request) -> None:
    scheme, _, token = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not hmac.compare_digest(token.encode(), config.API_TOKEN.encode()):
        raise Problem(401, "unauthorized", "API token required", headers={"WWW-Authenticate": "Bearer"})
