"""Shared helpers of the experiments: addresses from .env, login, SQL through psql, checks.

The scripts talk to the stand only through its external interfaces (HTTP, WebSocket); the
database and the logs are read with `docker compose exec/logs` to verify the final state.
"""

import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent.parent


def _env() -> dict[str, str]:
    values: dict[str, str] = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                name, _, value = line.partition("=")
                values[name.strip()] = value.strip().strip('"')
    values.update(os.environ)
    return values


ENV = _env()
API = f"http://localhost:{ENV.get('NGINX_PORT', '8080')}"
APP_A = f"http://localhost:{ENV.get('APP_A_PORT', '8001')}"
APP_B = f"http://localhost:{ENV.get('APP_B_PORT', '8002')}"
GW_A = f"localhost:{ENV.get('GATEWAY_A_PORT', '8091')}"
GW_B = f"localhost:{ENV.get('GATEWAY_B_PORT', '8092')}"
SIM = f"http://localhost:{ENV.get('SIM_PORT', '8090')}"
DPC = f"http://localhost:{ENV.get('API_PORT', '8000')}"  # the DPC part: it owns the station power
DPC_TOKEN = ENV.get("API_TOKEN", "dev-token")
WS_NGINX = f"ws://localhost:{ENV.get('NGINX_PORT', '8080')}/v1/ws"
ORIGIN = ENV.get("CLIENT_ORIGIN", "http://localhost:8081")
EVIL_ORIGIN = "http://localhost:8082"

USERS = {
    "driver1": "driver1-pass",
    "driver2": "driver2-pass",
    "operator": "operator-pass",
    **{f"peak{i:02d}": "peak-pass" for i in range(1, 11)},
}

_failed: list[str] = []
_passed = 0


def title(text: str) -> None:
    print(f"\n=== {text} ===", flush=True)


def note(text: str) -> None:
    print(f"    {text}", flush=True)


def check(name: str, ok: bool, detail: str = "") -> bool:
    global _passed
    print(f"[{'PASS' if ok else 'FAIL'}] {name}{' — ' + detail if detail else ''}", flush=True)
    if ok:
        _passed += 1
    else:
        _failed.append(name)
    return ok


def finish() -> None:
    print(f"\nПідсумок: пройдено {_passed}, не пройдено {len(_failed)}", flush=True)
    for name in _failed:
        print(f"  FAIL: {name}")
    sys.exit(1 if _failed else 0)


def new_key() -> str:
    return str(uuid.uuid4())


def compose(*args: str, check_rc: bool = True, timeout: int = 180, env: dict[str, str] | None = None) -> str:
    done = subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True, timeout=timeout,
                          env={**os.environ, **(env or {})})
    if check_rc and done.returncode != 0:
        raise RuntimeError(f"docker compose {' '.join(args)}: {done.stderr.strip()}")
    return done.stdout


def sql(statement: str) -> list[list[str]]:
    """Rows of a statement as lists of strings (psql -At, separator |)."""
    out = compose("exec", "-T", "postgres", "psql", "-U", "app", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1",
                  "-c", statement)
    return [line.split("|") for line in out.splitlines() if line]


def sql_one(statement: str) -> str:
    rows = sql(statement)
    return rows[0][0] if rows else ""


def logs(*services: str, since: str = "10m") -> list[dict]:
    """JSON log lines of the services (lines that are not JSON are skipped)."""
    out = compose("logs", "--no-color", "--no-log-prefix", "--since", since, *services)
    lines = []
    for line in out.splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if isinstance(row, dict):
            lines.append(row)
    return lines


def reset_state() -> None:
    """Initial data of an experiment: no sessions, every connector free, no power allocated."""
    sql(
        """TRUNCATE operation, outbox, processed_message, notification, notification_head, idempotency_key,
                    charge_session, session_effect, session_start_request, session_start_key;
           UPDATE station_power SET allocated_kw = 0;
           UPDATE connector SET status = 'available';
           UPDATE feature_flag SET enabled = false WHERE name = 'tod_tariff';"""
    )


def client(base: str = API, token: str | None = None, timeout: float = 30.0) -> httpx.Client:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return httpx.Client(base_url=base, headers=headers, timeout=timeout)


def login(user: str, base: str = API) -> str:
    reply = httpx.post(f"{base}/v1/auth/login", json={"login": user, "password": USERS[user]}, timeout=15)
    reply.raise_for_status()
    return reply.json()["access_token"]


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def idem(token: str, key: str | None = None) -> dict[str, str]:
    return {**auth(token), "Idempotency-Key": key or new_key()}


def short(reply: httpx.Response) -> str:
    body = reply.text
    return f"{reply.status_code} {body[:300]}{'…' if len(body) > 300 else ''}"


def is_problem(reply: httpx.Response) -> bool:
    if not reply.headers.get("content-type", "").startswith("application/problem+json"):
        return False
    body = reply.json()
    return all(name in body for name in ("type", "title", "status")) and body["status"] == reply.status_code


def wait_for(predicate, timeout: float = 60.0, period: float = 0.5, what: str = "condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(period)
    raise TimeoutError(f"timeout while waiting for {what}")


def wait_health(base: str, timeout: float = 60.0) -> None:
    def up() -> bool:
        try:
            return httpx.get(f"{base}/health", timeout=2).status_code == 200
        except httpx.HTTPError:
            return False

    wait_for(up, timeout=timeout, what=f"{base}/health")


def poll_operation(http: httpx.Client, location: str, timeout: float = 120.0) -> tuple[dict, list[str]]:
    """Polls a long operation honouring Retry-After; returns the final state and the states seen."""
    seen: list[str] = []
    deadline = time.monotonic() + timeout
    while True:
        reply = http.get(location)
        reply.raise_for_status()
        body = reply.json()
        if not seen or seen[-1] != body["status"]:
            seen.append(body["status"])
        if body["status"] in ("succeeded", "failed"):
            return body, seen
        if time.monotonic() > deadline:
            raise TimeoutError(f"operation {body['id']} is still {body['status']}")
        time.sleep(float(reply.headers.get("retry-after", "1")))


def station_power(station: str) -> dict:
    """The shared resource as the DPC API shows it: limit_kw, allocated_kw, sessions, invariant_ok."""
    reply = httpx.get(f"{DPC}/v1/station-power/{station}", headers={"Authorization": f"Bearer {DPC_TOKEN}"}, timeout=15)
    reply.raise_for_status()
    return reply.json()


def active_sessions(station: str) -> tuple[int, int]:
    """(active sessions of the station, occupied connectors) from the database."""
    row = sql(f"""SELECT (SELECT count(*) FROM charge_session cs JOIN connector c ON c.id = cs.connector_id
                          WHERE c.station_id = '{station}' AND cs.status IN ('held', 'charging')),
                         (SELECT count(*) FROM connector WHERE station_id = '{station}' AND status = 'occupied')""")[0]
    return int(row[0]), int(row[1])


def start_charging(http: httpx.Client, token: str, session_id: str, timeout: float = 120.0) -> dict:
    """Sends the start command of a held session and waits for the final state of its operation."""
    reply = http.post(f"/v1/sessions/{session_id}/starts", headers=idem(token))
    reply.raise_for_status()
    return poll_operation(http, reply.headers["location"], timeout=timeout)[0]


def charging_session(http: httpx.Client, token: str, body: dict, attempts: int = 6) -> dict:
    """A session in the state `charging`. The controller simulator refuses about 10 % of starts and a
    refused start ends its session, so the scenario simply begins a new session."""
    for _ in range(attempts):
        created = http.post("/v1/sessions", json=body, headers=idem(token))
        created.raise_for_status()
        if start_charging(http, token, created.json()["id"])["status"] == "succeeded":
            return http.get(f"/v1/sessions/{created.json()['id']}").json()
    raise RuntimeError(f"no successful start in {attempts} attempts")


def run(main) -> None:
    result = main()
    if asyncio.iscoroutine(result):
        asyncio.run(result)
    finish()
