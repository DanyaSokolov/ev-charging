"""The stream panel (DPC lab 5): final windows written by the streaming job, and the same
windows computed in one pass over the same events of the Kafka topic."""

import asyncio
from typing import Any

from ..core import config, db
from ..core.problems import Problem
from ..domain import windows as rule
from ..repositories import panel as repo
from ..repositories import telemetry_topic

TOPIC_TIMEOUT_S = 20


async def stream_panel() -> dict[str, Any]:
    async with db.connection() as conn:
        windows = await repo.windows(conn)
        progress = await repo.last_run_progress(conn)
    for window in windows:
        window["window_start"], window["window_end"] = rule.iso(window["window_start"]), rule.iso(window["window_end"])
    if progress:
        for name in ("watermark", "max_event"):
            progress[name] = rule.iso(progress[name]) if progress[name] else None
    return {"source": "stream", "window": rule.WINDOW_TEXT, "progress": progress, "windows": windows}


async def batch_panel(watermark_minutes: int | None, dedup: bool) -> dict[str, Any]:
    if watermark_minutes is None:
        watermark_minutes = config.WATERMARK_MINUTES
    try:
        async with asyncio.timeout(TOPIC_TIMEOUT_S):
            events = await telemetry_topic.read_all(config.EVENTS_TOPIC)
    except Exception as error:  # the broker is down, the topic is missing or the read timed out
        detail = f"{type(error).__name__}: {error}"[:300]
        raise Problem(503, "kafka-unavailable", "Cannot read the topic", detail) from None
    sums = rule.minute_sums(events, dedup)
    windows, watermark = rule.final_windows(sums, watermark_minutes)
    return {
        "source": "batch",
        "topic": config.EVENTS_TOPIC,
        "window": rule.WINDOW_TEXT,
        "watermark_minutes": watermark_minutes,
        "dedup": dedup,
        "messages_read": len(events),
        "events_counted": sums.counted,
        "duplicates_ignored": sums.duplicates,
        "watermark": rule.iso(watermark) if watermark else None,
        "windows": windows,
    }
