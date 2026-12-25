"""One way to build a FastAPI application for every HTTP process (app-a/b, api, gateways)."""

from collections.abc import Callable, Iterable

from fastapi import APIRouter, FastAPI

from . import middleware, problems


def create_app(routers: Iterable[APIRouter], lifespan: Callable) -> FastAPI:
    # The contract is openapi.yaml of the repository, so the generated schema routes are off.
    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    middleware.install(app)
    problems.install(app)
    for router in routers:
        app.include_router(router)
    return app
