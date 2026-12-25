"""DPC lab 4: the Spark report against the independent reference; plan, skew, executor loss.

    docker compose --profile spark up -d
    python experiments/dpc/lab4.py data      # О4.1: generate the datasets small and big, copy to the volume
    python experiments/dpc/lab4.py small     # О4.2, О4.3, Д4.3: report = reference, atomic publication
    python experiments/dpc/lab4.py skew      # О4.4 (Д4.2): join strategies on the skewed dataset big
    python experiments/dpc/lab4.py kill      # О4.5: a Spark worker is killed during the job

The datasets are produced by the kit generator tools/generator/generate_history.py from the
specifications tools/generator/history.{small,big}.json and the columns history_columns.py.
"""

import argparse
import json
import subprocess
import time
import urllib.request

from common import ENV, RESULTS, ROOT, call, compose, get, save

MASTER_UI = f"http://localhost:{ENV.get('SPARK_MASTER_UI_PORT', '8280')}"
GENERATOR = ["uv", "run", "tools/generator/generate_history.py"]
HOT = "st-highway"
VARIANTS = {
    "sort_merge_no_aqe": {"aqe": "off", "broadcast": "-1", "partitions": 8},
    "sort_merge_aqe_skew_join": {"aqe": "on", "broadcast": "-1", "partitions": 8, "skew_threshold": "2m"}
    | {"advisory": "4m"},
    "sort_merge_aqe_skew_join_forced": {"aqe": "on", "broadcast": "-1", "partitions": 8, "skew_threshold": "2m"}
    | {"advisory": "4m", "force_skew": True},
    "broadcast_no_aqe": {"aqe": "off", "broadcast": "10m", "partitions": 8},
}


# ---- О4.1 ---------------------------------------------------------------------------------------


def data(_: argparse.Namespace) -> None:
    """Reproducible Parquet datasets (seed in the specification) -> the volume `data` of the stand."""
    outputs = {}
    for name, jobs in (("small", "1"), ("big", "4")):
        command = [*GENERATOR, f"tools/generator/history.{name}.json", "--out", f"data/datasets/{name}"]
        command += ["--extend", "tools/generator/history_columns.py", "--jobs", jobs]
        done = subprocess.run(command, cwd=ROOT, text=True, capture_output=True)
        if done.returncode != 0:
            raise RuntimeError(done.stdout + done.stderr)
        outputs[name] = done.stdout.strip().splitlines()[-6:]
        print(name, *outputs[name], sep="\n  ")
    compose("exec", "-T", "api", "mkdir", "-p", "/data/datasets")
    compose("cp", "./data/datasets/.", "api:/data/datasets/")
    compose("exec", "-T", "-u", "root", "api", "chmod", "-R", "a+rwX", "/data")
    reference = get("/v1/reports/main/reference?dataset=big")
    total = sum(row["sessions"] for row in reference["rows"])
    hot = sum(row["sessions"] for row in reference["rows"] if row["station_id"] == HOT)
    spec = json.loads((ROOT / "tools/generator/history.big.json").read_text(encoding="utf-8"))
    dataset = {"rows": total, "hot_key": HOT, "hot_rows": hot, "hot_share": round(hot / total, 4)}
    dataset |= {"groups": reference["row_count"], "seed": spec["seed"], "stations": spec["reference"]["rows"]}
    ok = total == spec["facts"]["rows"] and hot / total > 0.3
    save("lab4/data.json", {"item": "О4.1", "big": dataset, "generator_output": outputs, "ok": ok})
    print("big", dataset, "ok", ok)


# ---- the report job through the API -------------------------------------------------------------


def refresh(**options: object) -> str:
    status, body, _, _ = call("POST", "/v1/reports/main/refresh", options)
    if status != 202:
        raise RuntimeError(f"POST /v1/reports/main/refresh -> {status}: {body}")
    return body["job"]["run"]


def wait(dataset: str, timeout: float = 900) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        body = get(f"/v1/reports/main?dataset={dataset}&limit=0")
        if body["job"]["state"] not in ("running", "unknown"):
            return body
        time.sleep(1)
    raise RuntimeError("the report job did not finish")


def published(body: dict) -> str | None:
    return (body.get("report") or {}).get("run")


# ---- О4.2, О4.3, Д4.3 ---------------------------------------------------------------------------


def small(_: argparse.Namespace) -> None:
    """While the job runs, a reader still gets the previous report; then the new one, complete."""
    first = published(get("/v1/reports/main?limit=0"))
    if first is None:  # the first publication: there must be a previous report to keep reading
        refresh(dataset="small")
        first = published(wait("small"))
    run = refresh(dataset="small")
    during = get("/v1/reports/main?limit=0")
    after = wait("small")
    comparison = get("/v1/reports/main/compare")
    result = {
        "items": ["О4.2", "О4.3", "Д4.3"],
        "dataset": "small",
        "run": run,
        "job": after["job"],
        "published_before": first,
        "published_during_job": published(during),
        "job_state_during": during["job"]["state"],
        "rows_during_job": during["row_count"],
        "published_after": published(after),
        "comparison": comparison,
        "first_rows": get("/v1/reports/main?limit=3")["rows"],
    }
    result["ok"] = comparison["equal"] and published(after) == run and published(during) == first != run
    result["ok"] = result["ok"] and during["row_count"] == after["row_count"] > 0
    save("lab4/small.json", result)
    for key in ("run", "job", "published_before", "published_during_job", "published_after"):
        print(key, result[key])
    keep = ("report_groups", "reference_groups", "mismatched_groups", "totals_report", "totals_reference", "equal")
    print("comparison", {key: comparison[key] for key in keep}, "ok", result["ok"])


# ---- О4.4, Д4.2 ---------------------------------------------------------------------------------


def skew_run(name: str, attempt: int) -> dict:
    run = refresh(dataset="big", publish=False, **VARIANTS[name])
    state = wait("big")
    info = get(f"/v1/reports/main/runs/{run}?dataset=big")
    if attempt == 1:
        (RESULTS / "lab4").mkdir(parents=True, exist_ok=True)
        (RESULTS / "lab4" / f"plan_{name}.txt").write_text(info["plan"] + "\n", encoding="utf-8")
    largest = max(info["stages"], key=lambda stage: stage.get("records_max", 0))
    keep = ("stage", "tasks", "duration_ms_max", "duration_ms_median", "records_max", "records_median")
    print(name, attempt, info["job_seconds"], "s equal:", info["comparison"]["equal"], {k: largest[k] for k in keep})
    return {
        "variant": name,
        "attempt": attempt,
        "run": run,
        "state": state["job"]["state"],
        "job_seconds": info["job_seconds"],
        "equal_to_reference": info["comparison"]["equal"],
        "stages": info["stages"],
    }


def skew(args: argparse.Namespace) -> None:
    runs = [skew_run(name, attempt) for attempt in range(1, args.repeats + 1) for name in VARIANTS]
    medians = {}
    for name in VARIANTS:
        seconds = sorted(run["job_seconds"] for run in runs if run["variant"] == name)
        medians[name] = seconds[len(seconds) // 2]
    ok = all(run["state"] == "done" and run["equal_to_reference"] for run in runs)
    result = {"items": ["О4.4", "Д4.2"], "variants": VARIANTS, "median_job_seconds": medians, "runs": runs, "ok": ok}
    save("lab4/skew.json", result)
    print(medians, "ok", ok)


# ---- О4.5 ---------------------------------------------------------------------------------------


def master() -> dict:
    with urllib.request.urlopen(f"{MASTER_UI}/json/", timeout=5) as reply:
        return json.load(reply)


def kill(args: argparse.Namespace) -> None:
    options = {"dataset": "big", "publish": False, "aqe": "off", "broadcast": "-1", "partitions": 16}
    workers_before = [worker["state"] for worker in master()["workers"]]
    run = refresh(**options)
    began = time.time()
    while not master()["activeapps"]:
        time.sleep(0.3)
    time.sleep(args.after)  # the executors are registered and tasks are running
    compose("kill", "spark-worker-1")
    killed_at = time.time() - began
    state = wait("big")
    info = get(f"/v1/reports/main/runs/{run}?dataset=big")
    workers_after = [worker["state"] for worker in master()["workers"]]
    compose("up", "-d", "--no-deps", "spark-worker-1")
    log = compose("logs", "--no-log-prefix", "--since", "5m", "spark-runner").splitlines()
    marks = ("Lost executor", "ExecutorLostFailure", "Resubmit", "FetchFailed")
    result = {
        "item": "О4.5",
        "run": run,
        "options": options,
        "worker_killed_after_s": round(killed_at, 1),
        "killed_after_application_start_s": args.after,
        "job": state["job"],
        "job_seconds": info["job_seconds"],
        "workers_before": workers_before,
        "workers_after_kill": workers_after,
        "executors_by_stage": {str(stage["stage"]): stage["executors"] for stage in info["stages"]},
        "failed_tasks_by_stage": {str(stage["stage"]): stage["failed_tasks"] for stage in info["stages"]},
        "driver_log": [line[:220] for line in log if any(mark in line for mark in marks)][:8],
        "comparison": info["comparison"],
    }
    result["ok"] = state["job"]["state"] == "done" and info["comparison"]["equal"] and "DEAD" in workers_after
    save("lab4/executor_loss.json", result)
    for key in ("worker_killed_after_s", "job", "workers_after_kill", "failed_tasks_by_stage", "driver_log", "ok"):
        print(key, result[key])


def main() -> None:
    commands = {"data": data, "small": small, "skew": skew, "kill": kill}
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=list(commands))
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--after", type=float, default=3.5, help="kill: seconds from the start of the application")
    args = parser.parse_args()
    commands[args.command](args)


if __name__ == "__main__":
    main()
