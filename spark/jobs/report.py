"""Batch report of the card C19 (lab 4): energy and revenue by station and hour.

The api starts it through spark-runner:
    POST http://spark-runner:8000/jobs
    {"script": "report.py", "args": ["--facts", "/data/datasets/small/history", "--dim",
     "/data/datasets/small/stations", "--out", "/data/reports/small/runs/{run}",
     "--pointer", "/data/reports/small/current.json", "--run", "{run}"]}

Steps: join the history with the reference table of stations (DataFrame API), group by station
and hour, write the result to a NEW folder, then replace the pointer file with one atomic
rename (D4.3). Everything is computed by the executors; the driver collects nothing.
"""

import argparse
import json
import os
import statistics
import time
import urllib.request
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def on(value: str) -> str:
    return "true" if value == "on" else "false"


def session(args: argparse.Namespace) -> SparkSession:
    return (
        SparkSession.builder.appName(f"report-{args.run}")
        .config("spark.sql.adaptive.enabled", on(args.aqe))
        .config("spark.sql.adaptive.skewJoin.enabled", on(args.aqe))
        # one factor at a time (O4.4): AQE may split skewed join partitions, but must not also
        # merge small partitions or switch the join type
        .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
        .config("spark.sql.adaptive.autoBroadcastJoinThreshold", args.broadcast)
        # the skew join is skipped when splitting a partition would cost one more shuffle (here the
        # aggregation reuses the partitioning of the join); this flag allows that extra shuffle
        .config("spark.sql.adaptive.forceOptimizeSkewedJoin", on(args.force_skew))
        .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", args.skew_threshold)
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", args.advisory)
        .config("spark.sql.autoBroadcastJoinThreshold", args.broadcast)
        .config("spark.sql.shuffle.partitions", args.partitions)
        .getOrCreate()
    )


def build(facts: DataFrame, dim: DataFrame) -> DataFrame:
    hour = F.date_format(F.date_trunc("hour", F.col("start")), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    joined = facts.join(dim.select("station_id", "zone", "tariff_minor_per_kwh"), "station_id")
    grouped = joined.groupBy("station_id", "zone", hour.alias("hour")).agg(
        F.count("*").alias("sessions"),
        F.sum("energy_wh").alias("energy_wh"),
        F.sum("amount_minor").alias("amount_minor"),
        F.sum("minutes").alias("minutes"),
    )
    # averages from the total sum and the count, not as a mean of partial means
    return grouped.withColumn("avg_kwh", F.col("energy_wh") / F.col("sessions") / F.lit(1000.0)).withColumn(
        "avg_minutes", F.col("minutes") / F.col("sessions")
    )


def stage_metrics(spark: SparkSession) -> list[dict]:
    """Task metrics of every complete stage from the monitoring REST API of this driver."""
    base = spark.sparkContext.uiWebUrl
    app = spark.sparkContext.applicationId

    def get(path: str) -> list[dict]:
        with urllib.request.urlopen(f"{base}/api/v1/applications/{app}{path}", timeout=20) as reply:
            return json.load(reply)

    result = []
    for stage in sorted(get("/stages?status=complete"), key=lambda s: s["stageId"]):
        tasks, offset = [], 0
        while True:
            page = get(f"/stages/{stage['stageId']}/{stage['attemptId']}/taskList?offset={offset}&length=1000")
            tasks.extend(task for task in page if task.get("status") == "SUCCESS")
            if len(page) < 1000:
                break
            offset += 1000
        if not tasks:
            continue
        durations = [task["duration"] for task in tasks]
        records = [
            task["taskMetrics"]["shuffleReadMetrics"]["recordsRead"] + task["taskMetrics"]["inputMetrics"]["recordsRead"]
            for task in tasks
        ]
        result.append(
            {
                "stage": stage["stageId"],
                "attempt": stage["attemptId"],
                "name": stage["name"][:60],
                "tasks": len(tasks),
                "failed_tasks": stage.get("numFailedTasks", 0),
                "duration_ms_max": max(durations),
                "duration_ms_median": statistics.median(durations),
                "records_max": max(records),
                "records_median": statistics.median(records),
                "records_sorted": sorted(records, reverse=True)[:8],
                "durations_of_largest": [task["duration"] for task in sorted(tasks, key=lambda t: -records[tasks.index(t)])[:4]],
                "shuffle_read_records": sum(task["taskMetrics"]["shuffleReadMetrics"]["recordsRead"] for task in tasks),
                "executors": sorted({task["executorId"] for task in tasks}),
            }
        )
    return result


def final_plan(spark: SparkSession, report: DataFrame) -> str:
    """The physical plan of the query that was really executed (with AQE: the final plan).
    The DataFrame object itself only knows the plan before execution."""
    try:
        base, app = spark.sparkContext.uiWebUrl, spark.sparkContext.applicationId
        with urllib.request.urlopen(f"{base}/api/v1/applications/{app}/sql?details=false&planDescription=true&length=50", timeout=20) as reply:
            executions = json.load(reply)
        written = [e for e in executions if "InsertIntoHadoopFsRelationCommand" in e.get("planDescription", "")]
        if written:
            text = max(written, key=lambda e: e["id"])["planDescription"]
            return text.split("== Physical Plan ==", 1)[-1].strip() + "\n"
    except Exception as exc:  # noqa: BLE001
        print(f"final plan is not available: {exc}")
    return report._jdf.queryExecution().executedPlan().toString()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--facts", required=True)
    parser.add_argument("--dim", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--pointer", required=True)
    parser.add_argument("--run", required=True)
    parser.add_argument("--partitions", default="8")
    parser.add_argument("--aqe", default=os.environ.get("SPARK_AQE", "on"), choices=["on", "off"])
    parser.add_argument("--broadcast", default=os.environ.get("BROADCAST_THRESHOLD", "10m"))
    parser.add_argument("--skew-threshold", default="256m")
    parser.add_argument("--advisory", default="64m")
    parser.add_argument("--force-skew", default="off", choices=["on", "off"])
    parser.add_argument("--publish", default="yes", choices=["yes", "no"])
    args = parser.parse_args()

    started = time.time()
    spark = session(args)
    report = build(spark.read.parquet(args.facts), spark.read.parquet(args.dim))
    report.write.mode("error").parquet(args.out)
    job_seconds = time.time() - started

    out = Path(args.out)
    (out / "_plan.txt").write_text(final_plan(spark, report), encoding="utf-8")
    try:
        stages = stage_metrics(spark)
    except Exception as exc:  # noqa: BLE001 - metrics are evidence, not a part of the result
        stages = [{"error": f"{type(exc).__name__}: {exc}"}]
    meta = {
        "run": args.run,
        "facts": args.facts,
        "dim": args.dim,
        "options": {
            "aqe": args.aqe, "broadcast": args.broadcast, "partitions": args.partitions,
            "skew_threshold": args.skew_threshold, "advisory": args.advisory, "force_skew": args.force_skew,
        },  # fmt: skip
        "application": spark.sparkContext.applicationId,
        "job_seconds": round(job_seconds, 2),
        "stages": stages,
    }
    (out / "_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")

    if args.publish == "yes":
        # atomic publication: readers see either the previous report or the complete new one
        pointer = Path(args.pointer)
        temporary = pointer.with_name(f".{pointer.name}.{args.run}.tmp")
        temporary.write_text(json.dumps({"run": args.run, "path": str(out), "published_at": time.time()}), encoding="utf-8")
        os.replace(temporary, pointer)
    print(f"report written to {out} in {job_seconds:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
