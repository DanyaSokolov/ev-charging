"""The batch report through the API and its independent reference (DPC lab 4).

`refresh` starts spark/jobs/report.py through spark-runner; the job writes its result to a new
folder and replaces the pointer atomically, so a reader sees either the previous report or the
complete new one. The reference is computed in this process by Apache Arrow from the same
Parquet files. `small` is the reproducible dataset of the correctness check, `big` the one of
the performance experiments.
"""

import asyncio
from typing import Any

import httpx

from ..core import config
from ..core.jsonlog import log
from ..core.problems import Problem
from ..domain import report as rules
from ..models.generated import ReportRefresh
from ..repositories import report_files as files

RUNNER_TIMEOUT_S = 10
LOG_TAIL = 15

_jobs: dict[str, dict[str, Any]] = {}  # dataset -> the last job started by this process
_reference_cache: dict[str, tuple[float, list[dict]]] = {}


def _require_dataset(dataset: str) -> None:
    if files.dataset_paths(dataset) is None:
        raise Problem(404, "no-dataset", "No such dataset", f"Згенеруйте набір і скопіюйте його в том data: {dataset}")


def _spark_args(body: ReportRefresh, dataset: str) -> list[str]:
    """Arguments of report.py; {run} is replaced by spark-runner with the id of the run."""
    facts, dim = files.dataset_paths(dataset)
    args = ["--facts", str(facts), "--dim", str(dim), "--out", str(files.run_folder(dataset, "{run}"))]
    args += ["--pointer", str(files.pointer(dataset)), "--run", "{run}", "--publish", "yes" if body.publish else "no"]
    options = {
        "--aqe": body.aqe,
        "--broadcast": body.broadcast,
        "--partitions": body.partitions,
        "--skew-threshold": body.skew_threshold,
        "--advisory": body.advisory,
        "--force-skew": None if body.force_skew is None else ("on" if body.force_skew else "off"),
    }
    for flag, value in options.items():
        if value is not None:
            args += [flag, str(value)]
    return args


async def _submit(args: list[str]) -> str:
    """Starts the job on spark-runner and returns the id of the run."""
    try:
        async with httpx.AsyncClient(timeout=RUNNER_TIMEOUT_S) as client:
            reply = await client.post(f"{config.RUNNER_URL}/jobs", json={"script": "report.py", "args": args})
    except httpx.HTTPError as error:
        raise Problem(503, "runner-unavailable", "Spark runner is not available", type(error).__name__) from None
    if reply.status_code == 409:
        raise Problem(409, "report-running", "The report is already being refreshed")
    if reply.status_code != 202:
        raise Problem(502, "runner-error", "Spark runner refused the job", reply.text[:300])
    return reply.json()["run"]


async def refresh(body: ReportRefresh | None) -> dict[str, Any]:
    body = body or ReportRefresh()
    dataset = body.dataset or "small"
    _require_dataset(dataset)
    files.pointer(dataset).parent.mkdir(parents=True, exist_ok=True)
    run = await _submit(_spark_args(body, dataset))
    _jobs[dataset] = {"run": run, "options": body.model_dump(exclude_none=True)}
    log("report.started", run=run, dataset=dataset)
    return {"job": {"run": run, "state": "running", "dataset": dataset}}


async def _job_state(dataset: str) -> dict[str, Any]:
    job = _jobs.get(dataset)
    if job is None:
        return {"state": "none", "dataset": dataset}
    try:
        async with httpx.AsyncClient(timeout=RUNNER_TIMEOUT_S) as client:
            reply = await client.get(f"{config.RUNNER_URL}/jobs/{job['run']}")
        info = reply.json() if reply.status_code == 200 else {}
    except httpx.HTTPError:
        info = {}
    state = info.get("state", "unknown")
    view = {"run": job["run"], "dataset": dataset, "state": state, "options": job["options"]}
    view["seconds"] = info.get("seconds")
    if state == "failed":
        view["log"] = info.get("log", [])[-LOG_TAIL:]
    return view


def _published(dataset: str) -> tuple[dict[str, Any], list[dict]] | None:
    """The published report: (its description, rows ordered by the key)."""
    current = files.published_run(dataset)
    if current is None:
        return None
    folder = files.run_folder(dataset, current["run"])
    meta = files.read_meta(folder)
    description = {key: current[key] for key in ("run", "published_at")}
    description |= {"job_seconds": meta["job_seconds"], "options": meta["options"]}
    return description, files.read_rows(folder)


async def get_report(dataset: str, limit: int) -> dict[str, Any]:
    job = await _job_state(dataset)
    published = await asyncio.to_thread(_published, dataset)
    if published is None:
        return {"job": job, "report": None, "row_count": 0, "rows": []}
    description, rows = published
    return {"job": job, "report": description, "row_count": len(rows), "rows": rows[:limit]}


def _reference(dataset: str) -> list[dict]:
    """No Spark here: Arrow reads the same Parquet files and aggregates them in this process."""
    _require_dataset(dataset)
    stamp = files.dataset_stamp(dataset)
    cached = _reference_cache.get(dataset)
    if cached and cached[0] == stamp:
        return cached[1]
    rows = rules.reference_rows(files.history_groups(dataset), files.station_zones(dataset))
    _reference_cache[dataset] = (stamp, rows)
    return rows


async def get_reference(dataset: str, limit: int) -> dict[str, Any]:
    rows = await asyncio.to_thread(_reference, dataset)
    return {"dataset": dataset, "engine": "pyarrow", "row_count": len(rows), "rows": rows[:limit]}


def _compare_published(dataset: str) -> dict[str, Any]:
    published = _published(dataset)
    if published is None:
        raise Problem(404, "no-report", "No published report")
    description, rows = published
    return {"dataset": dataset, "run": description["run"], **rules.compare(rows, _reference(dataset))}


async def compare(dataset: str) -> dict[str, Any]:
    """One request for the check: the published report against the reference."""
    return await asyncio.to_thread(_compare_published, dataset)


def _run_evidence(dataset: str, run: str) -> dict[str, Any]:
    folder = files.run_folder(dataset, run)
    meta = files.read_meta(folder)
    if meta is None:
        raise Problem(404, "not-found", "No such run")
    meta["plan"] = files.read_plan(folder)
    meta["comparison"] = rules.compare(files.read_rows(folder), _reference(dataset))
    return meta


async def get_run(dataset: str, run: str) -> dict[str, Any]:
    """Evidence of one run: options, stage metrics, the physical plan, equality with the reference."""
    return await asyncio.to_thread(_run_evidence, dataset, run)
