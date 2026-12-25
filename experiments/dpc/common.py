"""Shared helpers of the DPC experiments (Python 3.14, standard library only).

The scripts talk to the stand through its HTTP API; `docker compose exec/logs` is used only to
switch a mode, arm a failure or read the final state. Run from the project root:

    uv run --no-project --python 3.14 python experiments/dpc/<name>.py ...

Addresses come from .env (API_PORT, API_TOKEN); results go to results/dpc/.
"""

import csv
import json
import os
import platform
import shutil
import statistics
import subprocess
import time
import urllib.error
import urllib.request
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent.parent
RESULTS = ROOT / "results" / "dpc"
PYTHON = ["uv", "run", "--no-project", "--python", "3.14", "python"]
FINAL_STATES = ("done", "rejected", "failed")


def _dotenv() -> dict[str, str]:
    values: dict[str, str] = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, _, value = line.partition("=")
                values[key.strip()] = value.strip().strip('"')
    return values


ENV = _dotenv()
API_URL = os.environ.get("API_URL") or f"http://localhost:{ENV.get('API_PORT', '8000')}"
API_TOKEN = os.environ.get("API_TOKEN") or ENV.get("API_TOKEN", "dev-token")


def call(
    method: str, path: str, body: Any = None, headers: dict[str, str] | None = None, timeout: float = 600
) -> tuple[int, Any, dict[str, str], float]:
    """-> (status, JSON body or text, headers with Title-Case names, seconds). Status 0: no answer."""
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(API_URL + path, data=data, method=method)
    request.add_header("Authorization", f"Bearer {API_TOKEN}")
    if data is not None:
        request.add_header("Content-Type", "application/json")
    for name, value in (headers or {}).items():
        request.add_header(name, value)
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as reply:
            raw, status, reply_headers = reply.read(), reply.status, reply.headers
    except urllib.error.HTTPError as error:
        raw, status, reply_headers = error.read(), error.code, error.headers
    except OSError:
        return 0, None, {}, time.perf_counter() - started
    elapsed = time.perf_counter() - started
    names = {name.title(): value for name, value in reply_headers.items()}
    try:
        return status, json.loads(raw), names, elapsed
    except ValueError:
        return status, raw.decode(errors="replace"), names, elapsed


def get(path: str) -> Any:
    """The JSON body of a GET that must succeed."""
    status, body, _, _ = call("GET", path)
    if status != 200:
        raise RuntimeError(f"GET {path} -> {status}: {body}")
    return body


def start_session(session_id: str, station_id: str, kw: int, timeout: float = 30) -> int:
    body = {"session_id": session_id, "station_id": station_id, "kw": kw}
    return call("POST", "/v1/session-starts", body, timeout=timeout)[0]


def percentile(values: list[float], q: int) -> float | None:
    if not values:
        return None
    if len(values) == 1:
        return values[0]
    return statistics.quantiles(values, n=100, method="inclusive")[q - 1]


def summary(values: list[float]) -> dict[str, Any]:
    return {"n": len(values), **{f"p{q}": round(percentile(values, q), 1) for q in (50, 95, 99) if values}}


def count_states(final: dict[str, dict]) -> dict[str, int]:
    return dict(Counter(body["state"] for body in final.values()))


def compose(*args: str, check: bool = True, env: dict[str, str] | None = None) -> str:
    result = subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, text=True, capture_output=True, env={**os.environ, **(env or {})}
    )
    if check and result.returncode != 0:
        raise RuntimeError(f"docker compose {' '.join(args)} failed: {result.stderr}")
    return result.stdout or ""


def psql(sql: str) -> str:
    return compose("exec", "-T", "postgres", "psql", "-U", "app", "-d", "app", "-X", "-At", "-c", sql).strip()


def reset_station(station: str) -> None:
    """Test data of one DPC station back to the start: no requests, no effects, 0 kW allocated."""
    requests = f"SELECT id FROM session_start_request WHERE station_id = '{station}'"
    psql(
        f"DELETE FROM session_effect WHERE station_id = '{station}'; "
        f"DELETE FROM session_start_key WHERE request_id IN ({requests}); "
        f"DELETE FROM session_start_request WHERE station_id = '{station}'; "
        f"UPDATE station_power SET allocated_kw = 0 WHERE station_id = '{station}';"
    )


def wait_health(seconds: float = 120) -> None:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if call("GET", "/health", timeout=3)[0] == 200:
            return
        time.sleep(0.5)
    raise RuntimeError("api did not become healthy")


def restart_api(**env: str) -> None:
    """Recreate the api container with other experiment modes (RESOURCE_MODE, EXECUTION, ...)."""
    compose("up", "-d", "--no-deps", "--force-recreate", "api", env=env)
    wait_health()


def wait_final(ids: list[str], timeout: float = 600, poll: float = 0.2) -> dict[str, dict]:
    """Poll the request states until every request is final; the first final GET is its delivery."""
    final: dict[str, dict] = {}
    deadline = time.time() + timeout
    pending = list(ids)
    while pending and time.time() < deadline:
        still = []
        for request_id in pending:
            status, body, _, _ = call("GET", f"/v1/session-starts/{request_id}")
            if status == 200 and body["state"] in FINAL_STATES:
                final[request_id] = body
            else:
                still.append(request_id)
        pending = still
        if pending:
            time.sleep(poll)
    return final


def run_load(out: str, prefix: str, station: str, kw: int, poll: bool, **options: float) -> dict[str, Any]:
    """Session starts by the load tool tools/workload/run.py with the scenario start_scenario.py.

    `options` are its --duration/--runs/--rate/--concurrency. -> its summary.json plus `accepted`,
    the identifiers answered 202 (from requests.csv).
    """
    folder = RESULTS / out
    shutil.rmtree(folder, ignore_errors=True)  # the tool refuses an existing folder
    command = [*PYTHON, "tools/workload/run.py", "experiments/dpc/start_scenario.py", "--base", f"api={API_URL}"]
    command += ["--env", "token=API_TOKEN", "--set", f"prefix={prefix}", "--set", f"station_id={station}"]
    command += ["--set", f"kw={kw}", "--set", f"poll={'yes' if poll else 'no'}", "--out", str(folder)]
    for name, value in options.items():
        command += [f"--{name.replace('_', '-')}", str(value)]
    subprocess.run(command, cwd=ROOT, env={**os.environ, "API_TOKEN": API_TOKEN}, capture_output=True, text=True)
    result = json.loads((folder / "summary.json").read_text(encoding="utf-8"))
    with (folder / "requests.csv").open(encoding="utf-8", newline="") as file:
        rows = [row for row in csv.DictReader(file) if row["label"] == "start"]
    result["accepted"] = [f"{prefix}-{row['scenario']}" for row in rows if row["status"] == "202"]
    result["start_ms"] = {
        status: [float(row["seconds"]) * 1000 for row in rows if row["status"] == status] for status in ("202", "429")
    }
    result["files"] = str(folder.relative_to(ROOT))
    return result


def environment() -> dict[str, Any]:
    info: dict[str, Any] = {
        "host": f"{platform.system()} {platform.machine()}",
        "host_cpus": os.cpu_count(),
        "host_load_avg_1m_5m_15m": [round(x, 2) for x in os.getloadavg()],
    }
    docker = subprocess.run(
        ["docker", "info", "--format", "{{.NCPU}} {{.MemTotal}} {{.ServerVersion}}"], text=True, capture_output=True
    ).stdout.split()
    if len(docker) == 3:
        info.update(docker_cpus=int(docker[0]), docker_mem_gib=round(int(docker[1]) / 2**30, 2), docker=docker[2])
    return info


def save(name: str, data: dict[str, Any]) -> Path:
    path = RESULTS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    header = {"recorded_at": datetime.now(UTC).isoformat(timespec="seconds"), "api_url": API_URL}
    data = {**header, "environment": environment(), **data}
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(f"saved {path.relative_to(ROOT)}")
    return path
