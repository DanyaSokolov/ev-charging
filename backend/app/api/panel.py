"""Routes of the stream panel (DPC lab 5)."""

from fastapi import APIRouter, Depends, Query

from ..models.generated import Panel, PanelBatch
from ..services import panel
from .service_token import require_service_token

router = APIRouter(prefix="/v1/panel", dependencies=[Depends(require_service_token)])


@router.get("")
async def get_panel() -> Panel:
    return Panel.model_validate(await panel.stream_panel())


@router.get("/batch")
async def get_panel_batch(
    watermark_minutes: int | None = Query(default=None, ge=0, le=1440), dedup: bool = Query(default=True)
) -> PanelBatch:
    return PanelBatch.model_validate(await panel.batch_panel(watermark_minutes, dedup))
