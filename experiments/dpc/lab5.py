"""DPC lab 5: event-time windows, duplicates, allowed lateness, recovery from the checkpoint.

    docker compose --profile stream up -d
    python experiments/dpc/lab5.py base         # О5.2, О5.5: the stream panel = the batch pass
    python experiments/dpc/lab5.py duplicates   # О5.1: repeated deliveries with and without dedup
    python experiments/dpc/lab5.py lateness     # О5.3: allowed lateness 1 and 3 minutes
    python experiments/dpc/lab5.py recovery     # О5.4: kill in the middle; failure before the commit

The source scenarios are made by the kit generator tools/generator/generate_events.py from
tools/generator/telemetry.json (+ telemetry_columns.py) and replayed into Kafka by the kit tool
tools/jsonl_to_kafka.py. Every experiment starts from an isolated state: a new topic, a new
checkpoint, empty result tables. Only `recovery` keeps the checkpoint between the kill and the
restart - that is its point.
"""

import argparse
import json
import subprocess
import time
from datetime import datetime, timedelta
from pathlib import Path

from common import ENV, PYTHON, RESULTS, ROOT, compose, get, psql, save

TOPIC = ENV.get("EVENTS_TOPIC", "charger-telemetry")
BOOTSTRAP = f"localhost:{ENV.get('KAFKA_HOST_PORT', '9095')}"
EVENTS = ROOT / "data" / "events"
FAULT_FLAG = "/faults/stream_after_sink_before_commit"
CHECKPOINT = "/data/checkpoints/stream"
WATERMARK = 2
MINUTE = timedelta(minutes=1)
WINDOW_MINUTES = 5


def moment(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def iso(value: datetime) -> str:
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


# ---- the source ---------------------------------------------------------------------------------


def scenario_file(name: str) -> Path:
    """The delivery order of one scenario; the file is generated again every time (same seed)."""
    EVENTS.mkdir(parents=True, exist_ok=True)
    path = EVENTS / f"{name}.jsonl"
    command = [*PYTHON, "tools/generator/generate_events.py", "tools/generator/telemetry.json", "--scenario", name]
    command += ["--out", str(path), "--extend", "tools/generator/telemetry_columns.py"]
    done = subprocess.run(command, cwd=ROOT, text=True, capture_output=True)
    if done.returncode != 0:
        raise RuntimeError(done.stdout + done.stderr)
    print(done.stdout.strip().replace(str(ROOT) + "/", ""))
    return path


def read(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def send(path: Path, pace_ms: int) -> dict:
    began = time.time()
    command = ["uv", "run", "tools/jsonl_to_kafka.py", str(path), TOPIC, "--key", "station_id"]
    done = subprocess.run(
        [*command, "--pace-ms", str(pace_ms), "--bootstrap", BOOTSTRAP], cwd=ROOT, text=True, capture_output=True
    )
    if done.returncode != 0:
        raise RuntimeError(done.stdout + done.stderr)
    seconds = round(time.time() - began, 1)
    return {"file": path.name, "pace_ms": pace_ms, "seconds": seconds, "result": done.stdout.strip().splitlines()[-1]}


# ---- the streaming job --------------------------------------------------------------------------


def fresh(watermark: int, dedup: str = "on", run: str = "main") -> None:
    """An isolated start: empty topic, no checkpoint, empty result tables, no armed failure."""
    kafka_topics = ["exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092"]
    compose("stop", "stream")
    compose(*kafka_topics, "--delete", "--if-exists", "--topic", TOPIC)
    time.sleep(2)
    compose(*kafka_topics, "--create", "--if-not-exists", "--topic", TOPIC, "--partitions", "1")
    compose("run", "--rm", "--no-deps", "stream", "rm", "-rf", CHECKPOINT)
    compose("exec", "-T", "api", "rm", "-f", FAULT_FLAG)
    psql("TRUNCATE panel_window, stream_progress")
    start_stream(watermark, dedup, run, recreate=True)


def start_stream(watermark: int, dedup: str, run: str, recreate: bool) -> None:
    since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    env = {"WATERMARK_MINUTES": str(watermark), "STREAM_DEDUP": dedup, "STREAM_RUN": run}
    compose("up", "-d", "--no-deps", *(["--force-recreate"] if recreate else []), "stream", env=env)
    deadline = time.time() + 240
    while time.time() < deadline:
        if '"stream.starting"' in compose("logs", "--no-log-prefix", "--since", since, "stream", check=False):
            time.sleep(8)  # the query is planned and the Kafka source is connected
            return
        time.sleep(2)
    raise RuntimeError("the stream job did not start")


def wait_panel(watermark: int, events: list[dict], timeout: float = 300) -> dict:
    """Final when the watermark reached (tick - lateness) and the number of windows stopped changing."""
    target = iso(moment(events[-1]["event_time"]) - watermark * MINUTE)
    deadline = time.time() + timeout
    stable_since, count = 0.0, -1
    while time.time() < deadline:
        panel = get("/v1/panel")
        if (panel.get("progress") or {}).get("watermark") == target:
            if len(panel["windows"]) != count:
                count, stable_since = len(panel["windows"]), time.time()
            elif time.time() - stable_since >= 8:
                return panel
        time.sleep(1)
    raise RuntimeError(f"the panel did not reach the watermark {target}")


def batch(watermark: int, dedup: bool = True) -> dict:
    return get(f"/v1/panel/batch?watermark_minutes={watermark}&dedup={'true' if dedup else 'false'}")


def progress_rows() -> list[dict]:
    names = ("batch_id", "input_rows", "watermark", "max_event", "dropped_late", "dropped_dupes")
    rows = psql(f"SELECT {', '.join(names)} FROM stream_progress ORDER BY batch_id").splitlines()
    return [dict(zip(names, row.split("|"), strict=True)) for row in rows]


# ---- comparison of two sets of windows ----------------------------------------------------------


def keyed(windows: list[dict]) -> dict[tuple[str, str], tuple[float, int]]:
    """By the key (station, window start), never by the order of rows."""
    return {(w["station_id"], w["window_start"]): (w["avg_kw"], w["minutes"]) for w in windows}


def difference(left: list[dict], right: list[dict]) -> dict:
    a, b = keyed(left), keyed(right)
    different = sorted(key for key in a.keys() & b.keys() if a[key] != b[key])
    return {
        "left_windows": len(a),
        "right_windows": len(b),
        "only_left": len(a.keys() - b.keys()),
        "only_right": len(b.keys() - a.keys()),
        "different_values": len(different),
        "examples": [{"key": list(key), "left": a[key], "right": b[key]} for key in different[:3]],
        "equal": a == b,
    }


# ---- О5.2, О5.5 ---------------------------------------------------------------------------------


def base(_: argparse.Namespace | None = None) -> list[dict]:
    path = scenario_file("normal")
    fresh(WATERMARK)
    sent = send(path, pace_ms=20)
    panel = wait_panel(WATERMARK, read(path))
    reference = batch(WATERMARK)
    windows = panel["windows"]
    result = {
        "items": ["О5.2", "О5.5"],
        "parameters": {"window": "sliding 5 min, step 1 min, key station_id", "watermark_minutes": WATERMARK}
        | {"topic": TOPIC, "partitions": 1},
        "sent": sent,
        "progress": panel["progress"],
        "micro_batches": progress_rows(),
        "stream_vs_batch": difference(windows, reference["windows"]),
        "batch_info": {k: reference[k] for k in ("messages_read", "events_counted", "duplicates_ignored", "watermark")},
        "first_windows": windows[:3],
        "last_window_end": max(window["window_end"] for window in windows),
        "rows_written_more_than_once": sum(1 for window in windows if window["writes"] > 1),
    }
    result["ok"] = result["stream_vs_batch"]["equal"] and len(windows) > 0
    (RESULTS / "lab5").mkdir(parents=True, exist_ok=True)
    (RESULTS / "lab5" / "base_panel.json").write_text(json.dumps(windows, indent=1), encoding="utf-8")
    save("lab5/base.json", result)
    print("base", result["progress"], result["stream_vs_batch"], "ok", result["ok"])
    return windows


def base_windows() -> list[dict]:
    """The panel of the run without duplicates, lateness and failures: what the others compare with."""
    path = RESULTS / "lab5" / "base_panel.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else base()


# ---- О5.1 ---------------------------------------------------------------------------------------


def duplicates(_: argparse.Namespace) -> None:
    expected = base_windows()
    path = scenario_file("duplicates")
    events = read(path)
    copies = len(events) - len({event["event_id"] for event in events})
    runs = {}
    for dedup in ("on", "off"):
        fresh(WATERMARK, dedup=dedup)
        sent = send(path, pace_ms=20)
        panel = wait_panel(WATERMARK, events)
        runs[f"dedup_{dedup}"] = {
            "sent": sent,
            "progress": panel["progress"],
            "panel_vs_base_without_duplicates": difference(panel["windows"], expected),
            "panel_vs_batch_same_rule": difference(panel["windows"], batch(WATERMARK, dedup == "on")["windows"]),
        }
        print("duplicates", dedup, panel["progress"], runs[f"dedup_{dedup}"]["panel_vs_base_without_duplicates"])
    parameters = {"watermark_minutes": WATERMARK, "copies_in_scenario": copies}
    parameters["dedup_horizon"] = "the watermark delay (dropDuplicatesWithinWatermark by event_id)"
    on, off = runs["dedup_on"], runs["dedup_off"]
    ok = on["panel_vs_base_without_duplicates"]["equal"] and on["progress"]["dropped_duplicates"] == copies
    ok = ok and not off["panel_vs_base_without_duplicates"]["equal"] and off["panel_vs_batch_same_rule"]["equal"]
    save("lab5/duplicates.json", {"item": "О5.1", "parameters": parameters, "runs": runs, "ok": ok})
    print("ok", ok)


# ---- О5.3 ---------------------------------------------------------------------------------------


def late_events(events: list[dict]) -> list[dict]:
    """Events delivered after a later one: the lateness is counted in minutes of event time."""
    newest = moment(events[0]["event_time"])
    late = []
    for event in events[:-1]:  # the last message is the tick
        at = moment(event["event_time"])
        if at < newest:
            late.append({**event, "late_minutes": round((newest - at) / MINUTE, 2)})
        newest = max(newest, at)
    return late


def counted(event: dict, stream: dict, complete: dict) -> bool:
    """A late event is counted if every window that contains its minute equals the complete one."""
    minute = moment(event["event_time"])
    keys = [(event["station_id"], iso(minute - back * MINUTE)) for back in range(WINDOW_MINUTES)]
    return all(stream.get(key) == complete.get(key) for key in keys)


def lateness_run(watermark: int, path: Path) -> dict:
    """What a late event costs is measured against the complete batch pass, not taken from the
    Spark counter numRowsDroppedByWatermark (stored as dropped_by_watermark_metric for reference)."""
    events = read(path)
    fresh(watermark, run=f"late-wm{watermark}")
    sent = send(path, pace_ms=500)
    panel = wait_panel(watermark, events)
    complete = batch(watermark)["windows"]  # the batch pass sees the whole set: it counts every event
    late = late_events(events)
    visible = [event for event in late if event["power_kw"] > 0]
    lost = [event for event in visible if not counted(event, keyed(panel["windows"]), keyed(complete))]
    delays = result_delays(panel["windows"], watermark)
    return {
        "watermark_minutes": watermark,
        "sent": sent,
        "progress": panel["progress"],
        "micro_batches": len(progress_rows()),
        "late_events_total": len(late),
        "late_events_with_zero_power": len(late) - len(visible),
        "late_events_counted": len(visible) - len(lost),
        "late_events_lost": len(lost),
        "lost_lateness_minutes": sorted(event["late_minutes"] for event in lost),
        "counted_lateness_minutes": sorted(event["late_minutes"] for event in visible if event not in lost),
        "dropped_by_watermark_metric": panel["progress"]["dropped_late"],
        "windows_different_from_complete": difference(panel["windows"], complete)["different_values"],
        "event_time_delay_of_result_min": delays,
    }


def result_delays(windows: list[dict], watermark: int) -> dict:
    """How much later (in event time) a window reaches the panel than it ends."""
    marks = {int(row["batch_id"]): row["watermark"] for row in progress_rows() if row["watermark"]}
    delays = []
    for window in windows:
        mark = marks.get(window["batch_id"])
        if mark:
            emitted = datetime.fromisoformat(mark.replace(" ", "T").replace("+00", "+00:00")) + watermark * MINUTE
            delay = (emitted - moment(window["window_end"])) / MINUTE
            if delay < 20:  # the windows flushed by the tick are not typical
                delays.append(delay)
    if not delays:
        return {"windows": 0}
    mean = round(sum(delays) / len(delays), 2)
    return {"mean": mean, "min": round(min(delays), 2), "max": round(max(delays), 2), "windows": len(delays)}


def lateness(_: argparse.Namespace) -> None:
    path = scenario_file("late")
    runs = [lateness_run(watermark, path) for watermark in (1, 3)]
    for run in runs:
        keep = ("watermark_minutes", "late_events_total", "late_events_counted", "late_events_lost")
        print({key: run[key] for key in (*keep, "dropped_by_watermark_metric", "event_time_delay_of_result_min")})
    short, long = runs
    ok = short["late_events_lost"] > long["late_events_lost"]
    ok = ok and short["windows_different_from_complete"] > long["windows_different_from_complete"]
    ok = ok and short["event_time_delay_of_result_min"]["mean"] < long["event_time_delay_of_result_min"]["mean"]
    spec = json.loads((ROOT / "tools/generator/telemetry.json").read_text(encoding="utf-8"))["scenarios"]["late"]
    parameters = {"file": path.name, "pace_ms": 500, "partitions": 1, "scenario": spec}
    save("lab5/lateness.json", {"item": "О5.3", "parameters": parameters, "runs": runs, "ok": ok})
    print("ok", ok)


# ---- О5.4 ---------------------------------------------------------------------------------------


def panel_facts(panel: dict, expected: list[dict]) -> dict:
    windows = panel["windows"]
    return {
        "panel_vs_run_without_failure": difference(windows, expected),
        "rows": len(windows),
        "distinct_keys": len(keyed(windows)),
        "rows_written_twice": sum(1 for window in windows if window["writes"] == 2),
        "rows_written_more_than_twice": sum(1 for window in windows if window["writes"] > 2),
        "progress": panel["progress"],
    }


def kill_in_the_middle(path: Path, expected: list[dict]) -> dict:
    """The job is killed in the middle of the stream and restarted from the same checkpoint."""
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    parts = []
    for number, chunk in enumerate((lines[: len(lines) // 2], lines[len(lines) // 2 :]), start=1):
        parts.append(EVENTS / f"normal.part{number}.jsonl")
        parts[-1].write_text("".join(chunk), encoding="utf-8")
    fresh(WATERMARK, run="recovery-kill")
    sent_before = send(parts[0], pace_ms=60)
    time.sleep(6)
    before = get("/v1/panel")
    compose("kill", "stream")
    sent_down = send(parts[1], pace_ms=20)  # arrives while the job is down
    start_stream(WATERMARK, "on", "recovery-kill", recreate=False)
    panel = wait_panel(WATERMARK, read(path))
    return {
        "sent_before_kill": sent_before,
        "windows_before_kill": len(before["windows"]),
        "batches_before_kill": (before["progress"] or {}).get("batches"),
        "sent_while_down": sent_down,
        "micro_batches": progress_rows(),
        **panel_facts(panel, expected),
    }


def failure_before_commit(path: Path, expected: list[dict]) -> dict:
    """A controlled failure exactly between the sink write and the checkpoint commit."""
    fresh(WATERMARK, run="recovery-fault")
    compose("exec", "-T", "api", "touch", FAULT_FLAG)
    since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    sent = send(path, pace_ms=60)
    panel = wait_panel(WATERMARK, read(path), timeout=420)
    logs = compose("logs", "--no-log-prefix", "--since", since, "stream", check=False).splitlines()
    marks = ('"fault.hit"', '"stream.starting"')
    events = [json.loads(line) for line in logs if line.startswith("{") and any(mark in line for mark in marks)]
    return {
        "sent": sent,
        "log": events,
        "replayed_batch_ids": sorted({window["batch_id"] for window in panel["windows"] if window["writes"] > 1}),
        **panel_facts(panel, expected),
    }


def recovery(_: argparse.Namespace) -> None:
    expected = base_windows()
    path = scenario_file("normal")
    killed = kill_in_the_middle(path, expected)
    fault = failure_before_commit(path, expected)
    for name, part in (("kill", killed), ("fault", fault)):
        print(name, {key: part[key] for key in ("panel_vs_run_without_failure", "rows", "rows_written_twice")})
    print("fault log", fault["log"], "replayed", fault["replayed_batch_ids"])
    ok = killed["panel_vs_run_without_failure"]["equal"] and fault["panel_vs_run_without_failure"]["equal"]
    ok = ok and any(line["event"] == "fault.hit" for line in fault["log"]) and fault["rows_written_twice"] > 0
    ok = ok and fault["rows"] == fault["distinct_keys"] == len(expected) == killed["rows"]
    parameters = {"watermark_minutes": WATERMARK, "checkpoint": f"{CHECKPOINT} (volume data)"}
    parameters["sink"] = "upsert by (station_id, window_start)"
    result = {"item": "О5.4", "parameters": parameters, "kill_in_the_middle": killed}
    save("lab5/recovery.json", result | {"fault_after_sink_before_commit": fault, "ok": ok})
    print("ok", ok)


def main() -> None:
    commands = {"base": base, "duplicates": duplicates, "lateness": lateness, "recovery": recovery}
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=list(commands))
    commands[parser.parse_args().command](None)


if __name__ == "__main__":
    main()
