"""Routes of the coordinated role "power balancer" (DPC lab 6): the resource side."""

from fastapi import APIRouter, Depends, Query

from ..models.generated import (
    Coordinator,
    GenerationRegistered,
    GenerationRegistration,
    History,
    HistoryCheck,
    LimitWrite,
    LimitWritten,
    Posts,
)
from ..services import coordination
from .service_token import require_service_token

router = APIRouter(prefix="/v1", dependencies=[Depends(require_service_token)])

STATION = Query(default="st-balance")


@router.get("/coordinator")
async def get_coordinator() -> Coordinator:
    return Coordinator.model_validate(await coordination.coordinator())


@router.post("/coordinator/generations")
async def register_generation(body: GenerationRegistration) -> GenerationRegistered:
    return GenerationRegistered.model_validate(await coordination.register(body))


@router.put("/posts/{station_id}/{post_id}/limit")
async def write_limit(station_id: str, post_id: str, body: LimitWrite) -> LimitWritten:
    return LimitWritten.model_validate(await coordination.write_limit(station_id, post_id, body))


@router.get("/posts/{station_id}")
async def get_posts(station_id: str) -> Posts:
    return Posts.model_validate(await coordination.posts(station_id))


@router.get("/history")
async def get_history(station_id: str = STATION, limit: int = Query(default=200, ge=1, le=5000)) -> History:
    return History.model_validate(await coordination.history(station_id, limit))


@router.get("/history/check")
async def check_history(station_id: str = STATION) -> HistoryCheck:
    return HistoryCheck.model_validate(await coordination.check_history(station_id))
