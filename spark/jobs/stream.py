"""Streaming job of the card C19 (lab 5): average total power of a station in a sliding window.

Source: Kafka topic charger-telemetry, events {event_id, station_id, post_id, power_kw, event_time}.
Every post reports once a minute. The metric is computed in two steps, both by EVENT time:
  1. the sum of power_kw of all posts of a station for a measurement minute (tumbling 1 minute);
  2. the average of these sums in a sliding window of 5 minutes with a step of 1 minute.
A plain sum of all measurements of five minutes would not be the power of the station.

Windows are [start, end) from the Unix epoch in UTC. The output mode is append: a window
reaches the sink only when the watermark (max event time - WATERMARK_MINUTES) has passed its
end, i.e. when it is final. The sink is idempotent (upsert by station and window), so a
micro-batch delivered twice after a restart does not create a second result.

Runs as the service `stream` of compose.yaml; the checkpoint lives in the volume /data:
    docker compose kill stream && docker compose up -d stream
"""

import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

CHECKPOINT = os.environ.get("STREAM_CHECKPOINT", "/data/checkpoints/stream")
WATERMARK = f"{os.environ.get('WATERMARK_MINUTES', '2')} minutes"
DEDUP = os.environ.get("STREAM_DEDUP", "on") == "on"
RUN = os.environ.get("STREAM_RUN", "main")
DATABASE_URL = os.environ["DATABASE_URL"]
TICK = "tick"  # the service event: moves the watermark, is not a measurement

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("station_id", StringType()),
        StructField("post_id", StringType()),
        StructField("power_kw", DoubleType()),
        StructField("event_time", StringType()),  # ISO 8601 UTC with Z, milliseconds
    ]
)


def log(event: str, **fields: object) -> None:
    line = {"time": datetime.now(UTC).isoformat(timespec="milliseconds"), "instance": "stream", "event": event, **fields}
    sys.stdout.write(json.dumps(line, default=str) + "\n")
    sys.stdout.flush()


def fault(place: str) -> None:
    """Controlled failure: the fault is armed by a flag file and taken (exactly once) by removing it."""
    if os.environ.get("FAULTS") != "on":
        return
    try:
        (Path("/faults") / place).unlink()
    except FileNotFoundError:
        return
    log("fault.hit", place=place)
    os._exit(1)


def write_batch(batch: DataFrame, batch_id: int) -> None:
    """foreachBatch gives at-least-once delivery: after a failure between the write and the commit
    of the checkpoint the same batch_id comes again with the same rows. The upsert by
    (station_id, window_start) makes the repeated write harmless; `writes` counts deliveries."""
    rows = batch.collect()  # final windows of one micro-batch: a few rows
    with psycopg.connect(DATABASE_URL) as conn:
        with conn.transaction():
            for row in rows:
                conn.execute(
                    "INSERT INTO panel_window (station_id, window_start, window_end, avg_kw, minutes, batch_id) "
                    "VALUES (%s, %s, %s, %s, %s, %s) "
                    "ON CONFLICT (station_id, window_start) DO UPDATE SET "
                    "  window_end = EXCLUDED.window_end, avg_kw = EXCLUDED.avg_kw, minutes = EXCLUDED.minutes, "
                    "  writes = panel_window.writes + 1",
                    (row["station_id"], row["window_start"], row["window_end"], row["avg_kw"], row["minutes"], batch_id),
                )
    log("batch.written", batch_id=batch_id, rows=len(rows))
    if rows:
        fault("stream_after_sink_before_commit")


class Progress(StreamingQueryListener):
    """Stores the watermark and the number of dropped rows of every micro-batch (O5.3)."""

    def onQueryStarted(self, event: object) -> None:  # noqa: N802
        pass

    def onQueryIdle(self, event: object) -> None:  # noqa: N802
        pass

    def onQueryTerminated(self, event: object) -> None:  # noqa: N802
        pass

    def onQueryProgress(self, event: object) -> None:  # noqa: N802
        try:
            progress = json.loads(event.progress.json)
            operators = [
                {
                    "operator": op.get("operatorName"),
                    "dropped_by_watermark": op.get("numRowsDroppedByWatermark", 0),
                    "dropped_duplicates": op.get("customMetrics", {}).get("numDroppedDuplicateRows", 0),
                    "state_rows": op.get("numRowsTotal", 0),
                }
                for op in progress.get("stateOperators", [])
            ]
            times = progress.get("eventTime", {})
            # the first aggregation (per-minute sums) is the operator that drops late EVENTS
            late = next((op["dropped_by_watermark"] for op in reversed(operators) if op["operator"] == "stateStoreSave"), 0)
            with psycopg.connect(DATABASE_URL) as conn:
                conn.execute(
                    "INSERT INTO stream_progress (run_id, batch_id, input_rows, watermark, max_event, dropped_late, dropped_dupes, operators) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (run_id, batch_id) DO UPDATE SET "
                    "input_rows = EXCLUDED.input_rows, watermark = EXCLUDED.watermark, max_event = EXCLUDED.max_event, "
                    "dropped_late = EXCLUDED.dropped_late, dropped_dupes = EXCLUDED.dropped_dupes, operators = EXCLUDED.operators",
                    (
                        RUN, progress["batchId"], progress.get("numInputRows", 0), times.get("watermark"), times.get("max"),
                        late, sum(op["dropped_duplicates"] for op in operators), json.dumps(operators),
                    ),
                )  # fmt: skip
        except Exception as exc:  # noqa: BLE001 - progress is evidence, it must not stop the query
            log("progress.error", error=f"{type(exc).__name__}: {exc}")


def main() -> None:
    spark = (
        SparkSession.builder.appName("stream")
        .config("spark.sql.shuffle.partitions", "2")  # state stores per partition; fixed by the checkpoint
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(Progress())

    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", os.environ.get("EVENTS_TOPIC", "charger-telemetry"))
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", os.environ.get("STREAM_MAX_OFFSETS", "2000"))
        .load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .where(F.col("event_time").isNotNull() & F.col("event_id").isNotNull())
        .withWatermark("event_time", WATERMARK)  # by event time; the tick also moves it
    )
    if DEDUP:
        # O5.1: a repeated delivery keeps event_id; the state of seen ids is bounded by the watermark
        events = events.dropDuplicatesWithinWatermark(["event_id"])

    # The tick must move the watermark and must not be measured. A plain filter on station_id would
    # be pushed by the optimizer BELOW the watermark operator (it does not mention event_time), the
    # tick would never be seen there and the last windows would never become final - this happened
    # in the run with STREAM_DEDUP=off. A predicate that mentions event_time stays above it.
    measurement = F.when(F.col("event_time").isNotNull(), F.col("station_id") != TICK).otherwise(F.lit(False))
    per_minute = (
        events.where(measurement)
        .groupBy(F.window("event_time", "1 minute").alias("minute"), "station_id")
        .agg(F.sum("power_kw").alias("station_kw"))
    )
    windows = (
        per_minute.groupBy(F.window(F.window_time("minute"), "5 minutes", "1 minute").alias("w"), "station_id")
        .agg(F.avg("station_kw").alias("avg_kw"), F.count("*").cast("int").alias("minutes"))
        .select("station_id", F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "avg_kw", "minutes")
    )

    log("stream.starting", checkpoint=CHECKPOINT, watermark=WATERMARK, dedup=DEDUP, run=RUN)
    query = (
        windows.writeStream.outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="1 second")
        .foreachBatch(write_batch)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
