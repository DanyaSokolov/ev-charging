"""SQL of the station catalog, connectors, tariff and feature flags.

The connector row carries invariant 1 (one active session per connector): `take` and
`take_free` check and change the status in ONE statement, so two instances cannot both pass
the check. `take_unsafe_*` is the comparison mode of the experiment (read, pause, write).
The power of a station (station_power) is changed only by the DPC part; here it is only read.
"""

from psycopg import AsyncConnection

from ._sql import many, one

_STATIONS = """
SELECT s.id, s.address, s.tz, s.price_minor_per_kwh, s.currency, p.limit_kw, p.allocated_kw,
       (SELECT count(*) FROM connector c WHERE c.station_id = s.id) AS connectors,
       (SELECT count(*) FROM connector c WHERE c.station_id = s.id AND c.status = 'available') AS connectors_available,
       (SELECT coalesce(jsonb_agg(jsonb_build_object('start_hour', t.start_hour, 'end_hour', t.end_hour,
                 'price_minor_per_kwh', t.price_minor_per_kwh) ORDER BY t.start_hour), '[]')
        FROM tariff_period t WHERE t.station_id = s.id) AS tariff,
       (SELECT w.avg_kw FROM panel_window w WHERE w.station_id = s.id ORDER BY w.window_start DESC LIMIT 1) AS load_kw
FROM station s JOIN station_power p ON p.station_id = s.id
ORDER BY s.id"""


async def list_stations(conn: AsyncConnection) -> list[dict]:
    """`load_kw` is the last final window of the DPC stream panel: read-only use of its result."""
    return await many(conn, _STATIONS)


async def get_station(conn: AsyncConnection, station_id: str, *, lock: bool = False) -> dict | None:
    return await one(
        conn,
        f"SELECT id, tz, price_minor_per_kwh, currency FROM station WHERE id = %s {'FOR UPDATE' if lock else ''}",
        [station_id],
    )


async def list_connectors(conn: AsyncConnection, station_id: str) -> list[dict]:
    return await many(
        conn, "SELECT id, station_id, max_kw, status FROM connector WHERE station_id = %s ORDER BY id", [station_id]
    )


async def get_connector(conn: AsyncConnection, connector_id: str) -> dict | None:
    return await one(conn, "SELECT id, station_id, max_kw, status FROM connector WHERE id = %s", [connector_id])


async def take(conn: AsyncConnection, connector_id: str) -> bool:
    """Atomic conditional write: available -> occupied. False: somebody else holds the connector."""
    row = await one(
        conn,
        "UPDATE connector SET status = 'occupied' WHERE id = %s AND status = 'available' RETURNING id",
        [connector_id],
    )
    return row is not None


async def take_free(conn: AsyncConnection, station_id: str, kw: int) -> str | None:
    """Any free connector of the station that supports `kw`; concurrent requests skip locked rows."""
    row = await one(
        conn,
        """UPDATE connector SET status = 'occupied'
           WHERE id = (SELECT id FROM connector
                       WHERE station_id = %s AND status = 'available' AND max_kw >= %s
                       ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)
           RETURNING id""",
        [station_id, kw],
    )
    return row["id"] if row else None


async def read_status(conn: AsyncConnection, connector_id: str) -> str:
    return (await one(conn, "SELECT status FROM connector WHERE id = %s", [connector_id]))["status"]


async def set_occupied_unchecked(conn: AsyncConnection, connector_id: str) -> None:
    """Unsafe mode only: the write does not look at the current status."""
    await conn.execute("UPDATE connector SET status = 'occupied' WHERE id = %s", [connector_id])


async def release(conn: AsyncConnection, connector_id: str) -> None:
    await conn.execute(
        "UPDATE connector SET status = 'available' WHERE id = %s AND status = 'occupied'", [connector_id]
    )


async def switch_service(conn: AsyncConnection, connector_id: str, source: str, target: str) -> dict | None:
    """Staff: available <-> service; an occupied connector matches neither state and is not changed."""
    return await one(
        conn,
        """UPDATE connector SET status = %s WHERE id = %s AND status IN (%s, %s)
           RETURNING id, station_id, max_kw, status""",
        [target, connector_id, source, target],
    )


async def tariff_periods(conn: AsyncConnection, station_id: str) -> list[dict]:
    return await many(
        conn, "SELECT start_hour, end_hour, price_minor_per_kwh FROM tariff_period WHERE station_id = %s", [station_id]
    )


async def replace_tariff(conn: AsyncConnection, station_id: str, periods: list[tuple[int, int, int]]) -> None:
    await conn.execute("DELETE FROM tariff_period WHERE station_id = %s", [station_id])
    for start_hour, end_hour, price in periods:
        await conn.execute(
            "INSERT INTO tariff_period (station_id, start_hour, end_hour, price_minor_per_kwh) VALUES (%s, %s, %s, %s)",
            [station_id, start_hour, end_hour, price],
        )


async def flag_enabled(conn: AsyncConnection, name: str) -> bool:
    row = await one(conn, "SELECT enabled FROM feature_flag WHERE name = %s", [name])
    return bool(row and row["enabled"])


async def list_flags(conn: AsyncConnection) -> list[dict]:
    return await many(conn, "SELECT name, enabled, updated_at FROM feature_flag ORDER BY name")


async def set_flag(conn: AsyncConnection, name: str, enabled: bool) -> dict | None:
    return await one(
        conn,
        "UPDATE feature_flag SET enabled = %s, updated_at = now() WHERE name = %s RETURNING name, enabled",
        [enabled, name],
    )
