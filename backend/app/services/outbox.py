"""Transactional outbox (Web О4.2): an event is a row written in the SAME transaction as the change.

A request never sends to the broker. The publisher process calls `publish_batch`: one round is
one transaction - take a batch of unpublished rows (FOR UPDATE SKIP LOCKED), send every row and
wait for the broker acknowledgement, and only then mark the rows published. A crash anywhere
before the commit leaves the rows unpublished: they are sent again with the SAME id, so the
guarantee is "at least once" and the consumers deduplicate by the event id.
"""

import json
from collections.abc import Awaitable, Callable
from typing import Any

from psycopg import AsyncConnection

from ..core import config, db
from ..core.faults import fault
from ..core.jsonlog import log
from ..core.tracing import trace_id
from ..domain import events
from ..repositories import outbox

Send = Callable[[str, bytes, bytes, list[tuple[str, bytes]]], Awaitable[None]]  # topic, key, value, headers


async def emit(
    conn: AsyncConnection,
    *,
    topic: str,
    key: str,
    event_type: str,
    entity_id: str,
    entity_version: int,
    data: dict[str, Any],
    traceparent: str | None = None,
) -> str:
    """Call inside the transaction of the change. Returns the stable event id."""
    envelope = events.envelope(event_type, entity_id, entity_version, data)
    await outbox.insert(conn, topic, key, envelope, {"traceparent": traceparent} if traceparent else {})
    return envelope["id"]


async def _send_row(row: dict, send: Send) -> None:
    headers = {"ce_id": str(row["id"]), "ce_type": row["type"], **row["headers"]}
    await send(
        row["topic"],
        row["msg_key"].encode(),
        json.dumps(row["payload"], ensure_ascii=False).encode(),
        [(name, value.encode()) for name, value in headers.items()],
    )
    trace = trace_id(row["headers"].get("traceparent"))
    log(
        "outbox.sent",
        event_id=str(row["id"]),
        type=row["type"],
        topic=row["topic"],
        key=row["msg_key"],
        **({"trace_id": trace} if trace else {}),
    )


async def publish_batch(send: Send) -> int:
    """`send` returns only after the broker has stored the message (acks=all)."""
    async with db.connection() as conn, conn.transaction():
        rows = await outbox.take_unpublished(conn, config.OUTBOX_BATCH)
        if not rows:
            return 0
        fault("publisher_before_send")  # the events are taken from the outbox but not sent yet
        for row in rows:
            await _send_row(row, send)
        await outbox.mark_published(conn, [row["seq"] for row in rows])
    return len(rows)
