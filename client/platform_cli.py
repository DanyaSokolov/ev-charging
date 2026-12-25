"""Console client of the platform API of the DPC part (outside Compose; Python 3.14, standard library).

    python client/platform_cli.py start st-highway 22        # POST /v1/session-starts, wait for the final state
    python client/platform_cli.py start st-city 50 --session-id s-42 --idempotency-key k-42
    python client/platform_cli.py state s-42
    python client/platform_cli.py station st-highway
    python client/platform_cli.py compute --n 5000000 --workers 4
    python client/platform_cli.py report | reference | panel | panel-batch | coordinator | metrics
    python client/platform_cli.py history st-balance

The address and the token come from the environment (API_URL, API_TOKEN) or from .env (API_PORT, API_TOKEN).
"""

import argparse
import json
import os
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

FINAL = ("done", "rejected", "failed")
RETRY_STATUSES = (0, 429, 503)  # no answer, the queue is full, the service is shutting down
GET_ROUTES = {
    "report": "/v1/reports/main",
    "reference": "/v1/reports/main/reference",
    "panel": "/v1/panel",
    "panel-batch": "/v1/panel/batch",
    "coordinator": "/v1/coordinator",
    "metrics": "/metrics",
}


def settings() -> tuple[str, str]:
    """-> (base address, service token)."""
    env: dict[str, str] = {}
    path = Path(__file__).resolve().parent.parent / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                name, _, value = line.partition("=")
                env[name.strip()] = value.strip().strip('"')
    address = os.environ.get("API_URL") or f"http://localhost:{env.get('API_PORT', '8000')}"
    return address, os.environ.get("API_TOKEN") or env.get("API_TOKEN", "dev-token")


API_URL, API_TOKEN = settings()


def call(method: str, path: str, body: object = None, headers: dict[str, str] | None = None) -> tuple[int, object, str]:
    """-> (status, JSON body, Retry-After). Status 0: no answer, the result is unknown."""
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(API_URL + path, data=data, method=method, headers=headers or {})
    request.add_header("Authorization", f"Bearer {API_TOKEN}")
    request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=600) as reply:
            return reply.status, json.loads(reply.read()), ""
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"{}"), error.headers.get("Retry-After", "")
    except OSError as error:
        return 0, {"error": str(error)}, ""


def show(status: int, body: object) -> None:
    print(f"HTTP {status}")
    print(json.dumps(body, ensure_ascii=False, indent=2))


def start(args: argparse.Namespace) -> int:
    """A bounded number of attempts with the pause from Retry-After, then polling of the state.
    The session_id (and the Idempotency-Key) stay the same in every attempt: a repeat after a
    lost answer cannot start a second session."""
    session_id = args.session_id or f"s-{uuid.uuid4().hex[:12]}"
    headers = {"Idempotency-Key": args.idempotency_key} if args.idempotency_key else {}
    body = {"session_id": session_id, "station_id": args.station, "kw": args.kw}
    for attempt in range(1, args.retries + 1):
        status, reply, retry_after = call("POST", "/v1/session-starts", body, headers)
        if status not in RETRY_STATUSES:
            break
        pause = float(retry_after or 1)
        print(f"attempt {attempt}: HTTP {status}, retry in {pause:g} s")
        time.sleep(pause)
    show(status, reply)
    if status != 202:
        return 1
    while True:
        status, reply, _ = call("GET", f"/v1/session-starts/{session_id}")
        if status != 200 or reply["state"] in FINAL:
            break
        time.sleep(0.2)
    show(status, reply)
    return 0 if status == 200 and reply["state"] == "done" else 2


def request_of(args: argparse.Namespace) -> tuple[str, str, object]:
    if args.command == "state":
        return "GET", f"/v1/session-starts/{args.id}", None
    if args.command == "station":
        return "GET", f"/v1/station-power/{args.id}", None
    if args.command == "history":
        return "GET", f"/v1/history?station_id={args.station}&limit=30", None
    if args.command == "compute":
        body = {"a": args.a, "b": args.b, "n": args.n, "workers": args.workers, "method": args.method}
        return "POST", "/v1/compute", body
    return "GET", GET_ROUTES[args.command], None


def parse() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    command = sub.add_parser("start")
    command.add_argument("station")
    command.add_argument("kw", type=int)
    command.add_argument("--session-id")
    command.add_argument("--idempotency-key")
    command.add_argument("--retries", type=int, default=5)
    for name in ("state", "station"):
        sub.add_parser(name).add_argument("id")
    command = sub.add_parser("compute")
    command.add_argument("--a", type=float, default=0)
    command.add_argument("--b", type=float, default=1)
    command.add_argument("--n", type=int, default=5_000_000)
    command.add_argument("--workers", type=int, default=4)
    command.add_argument("--method", default="midpoint")
    for name in GET_ROUTES:
        sub.add_parser(name)
    sub.add_parser("history").add_argument("station", nargs="?", default="st-balance")
    return parser.parse_args()


def main() -> int:
    args = parse()
    if args.command == "start":
        return start(args)
    status, reply, _ = call(*request_of(args))
    show(status, reply)
    return 0 if 200 <= status < 300 else 1


if __name__ == "__main__":
    raise SystemExit(main())
