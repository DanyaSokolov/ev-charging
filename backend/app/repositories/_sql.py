"""Two tiny helpers so that repository functions stay one statement long."""

from typing import Any

from psycopg import AsyncConnection


async def one(conn: AsyncConnection, query: str, params: Any = None) -> dict | None:
    return await (await conn.execute(query, params)).fetchone()


async def many(conn: AsyncConnection, query: str, params: Any = None) -> list[dict]:
    return await (await conn.execute(query, params)).fetchall()
