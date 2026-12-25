"""Station catalog and the staff function: connector service."""

from ..core import db
from ..core.problems import Problem
from ..repositories import stations

STATION_NOT_FOUND = ("station-not-found", "Station not found", "Станції з таким ідентифікатором немає")


def _view(row: dict) -> dict:
    return {
        "id": row["id"],
        "address": row["address"],
        "tz": row["tz"],
        "limit_kw": row["limit_kw"],
        "allocated_kw": row["allocated_kw"],
        "free_kw": row["limit_kw"] - row["allocated_kw"],
        "load_kw": row["load_kw"],
        "connectors": row["connectors"],
        "connectors_available": row["connectors_available"],
        "price": {"amount_minor": row["price_minor_per_kwh"], "currency": row["currency"], "per": "kWh"},
    }


async def list_all() -> dict:
    async with db.connection() as conn:
        rows = await stations.list_stations(conn)
    return {"items": [_view(row) for row in rows]}


async def connectors(station_id: str) -> dict:
    async with db.connection() as conn:
        if await stations.get_station(conn, station_id) is None:
            raise Problem(404, *STATION_NOT_FOUND)
        return {"items": await stations.list_connectors(conn, station_id)}


async def switch_service(connector_id: str, target: str) -> dict:
    """Staff: take a free connector out of service or return it. An occupied connector -> 409."""
    source = "available" if target == "service" else "service"
    async with db.connection() as conn, conn.transaction():
        row = await stations.switch_service(conn, connector_id, source, target)
        if row is not None:
            return row
        if await stations.get_connector(conn, connector_id) is None:
            raise Problem(404, "connector-not-found", "Connector not found", "Поста з таким ідентифікатором немає")
    raise Problem(
        409,
        "connector-occupied",
        "Connector is occupied",
        "На посту є активна сесія; вивести його на обслуговування зараз не можна",
    )
