"""Station catalog and the staff functions: connector service, tariff, feature flags."""

from ..core import db
from ..core.jsonlog import log
from ..core.problems import Problem
from ..domain import pricing
from ..models.generated import Tariff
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
        "tariff": row["tariff"],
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


async def put_tariff(station_id: str, body: Tariff) -> dict:
    """Staff (Web ЛР6): replace the time-of-day tariff; the periods must cover hours 0..24 exactly."""
    periods = [pricing.Period(p.start_hour, p.end_hour, p.price_minor_per_kwh) for p in body.periods]
    if not pricing.covers_day(periods):
        raise Problem(
            422,
            "invalid-request",
            "Invalid request data",
            "Періоди мають покривати години 0–24 без проміжків і перетинів",
            errors=[{"field": "body.periods", "message": "must cover hours 0..24 exactly once"}],
        )
    async with db.connection() as conn, conn.transaction():
        if await stations.get_station(conn, station_id, lock=True) is None:
            raise Problem(404, *STATION_NOT_FOUND)
        await stations.replace_tariff(
            conn, station_id, [(p.start_hour, p.end_hour, p.price_minor_per_kwh) for p in periods]
        )
    return {"station_id": station_id, "periods": [p.model_dump() for p in body.periods]}


async def list_flags() -> dict:
    async with db.connection() as conn:
        rows = await stations.list_flags(conn)
    return {
        "items": [{"name": r["name"], "enabled": r["enabled"], "updated_at": r["updated_at"].isoformat()} for r in rows]
    }


async def set_flag(name: str, enabled: bool) -> dict:
    """Staff (Web ЛР6): the flag lives in the shared database, so both instances switch together."""
    async with db.connection() as conn:
        row = await stations.set_flag(conn, name, enabled)
    if row is None:
        raise Problem(404, "flag-not-found", "Feature flag not found", "Такого прапорця немає")
    log("flag.changed", name=name, enabled=enabled)
    return row
