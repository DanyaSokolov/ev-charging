"""SQL of the stream panel: final windows and micro-batch progress written by spark/jobs/stream.py (DPC lab 5)."""

from psycopg import AsyncConnection

from ._sql import many, one


async def windows(conn: AsyncConnection) -> list[dict]:
    return await many(
        conn,
        """SELECT station_id, window_start, window_end, avg_kw, minutes, batch_id, written_at, writes
           FROM panel_window ORDER BY station_id, window_start""",
    )


async def last_run_progress(conn: AsyncConnection) -> dict | None:
    """Totals of the micro-batches of the most recent run of the streaming job."""
    return await one(
        conn,
        """SELECT run_id, count(*)::int AS batches, coalesce(sum(input_rows), 0)::int AS input_rows,
                  max(watermark) AS watermark, max(max_event) AS max_event,
                  coalesce(sum(dropped_late), 0)::int AS dropped_late,
                  coalesce(sum(dropped_dupes), 0)::int AS dropped_duplicates
           FROM stream_progress GROUP BY run_id ORDER BY max(recorded_at) DESC LIMIT 1""",
    )
