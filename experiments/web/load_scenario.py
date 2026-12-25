"""Scenario for the kit load tool tools/workload/run.py: the load of the rolling update (Web О6.4).

One run is what a driver does: GET /v1/stations, POST /v1/sessions (main operation, new
Idempotency-Key), POST .../cancel, GET /v1/sessions. Nothing is repeated here, so every lost
answer stays visible in requests.csv: a row with status 0 or 5xx is a technical error, 409 is a
refusal by a domain rule. From the project root (lab6.py runs exactly this):

    uv run --no-project --python 3.14 python tools/workload/run.py experiments/web/load_scenario.py \\
        --base api=http://localhost:8080 --set tokens_file=tokens.txt \\
        --duration 70 --rate 10 --concurrency 6 --out results/web/lab6-load
"""

from pathlib import Path
from uuid import uuid4

_tokens: list[str] = []


def validate(bases, settings):
    if "api" not in bases or not settings.get("tokens_file"):
        raise ValueError("supply --base api=... and --set tokens_file=...")
    _tokens.extend(Path(settings["tokens_file"]).read_text(encoding="utf-8").split())
    if not _tokens:
        raise ValueError("tokens_file must contain at least one access token")


def scenario(ctx):
    auth = {"Authorization": f"Bearer {_tokens[ctx.index % len(_tokens)]}"}
    ctx.request("GET", "/v1/stations", headers=auth, label="stations")
    created = ctx.request(
        "POST",
        "/v1/sessions",
        body={"station_id": ctx.settings.get("station_id", "st-demo"), "kw": 7},
        headers={**auth, "Idempotency-Key": str(uuid4())},
        expected=(201, 409),
        label="create",
    )
    if created.status == 201:
        stopped = ctx.request("POST", f"/v1/sessions/{created.json()['id']}/cancel", headers=auth, label="cancel")
        ctx.check(stopped.json()["status"] == "cancelled", "cancel: the session is not cancelled")
    ctx.request("GET", "/v1/sessions?limit=5", headers=auth, label="list")
