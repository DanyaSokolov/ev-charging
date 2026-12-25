"""Routes of the station catalog and of the staff: connector service."""

from fastapi import APIRouter, Depends

from ..models.generated import ConnectorService
from ..services import stations
from ..services.auth import User
from .deps import current_user, staff_user

router = APIRouter(prefix="/v1")


@router.get("/stations")
async def list_stations(_: User = Depends(current_user)) -> dict:
    return await stations.list_all()


@router.get("/stations/{station_id}/connectors")
async def list_connectors(station_id: str, _: User = Depends(current_user)) -> dict:
    return await stations.connectors(station_id)


@router.post("/connectors/{connector_id}/service")
async def connector_service(
    connector_id: str, body: ConnectorService | None = None, _: User = Depends(staff_user)
) -> dict:
    return await stations.switch_service(connector_id, body.state if body and body.state else "service")
