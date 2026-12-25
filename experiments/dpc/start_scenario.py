"""Scenario for the load tool tools/workload/run.py: one accepted request "start the session".

One run is one client: POST /v1/session-starts (202 accepted, 429 the queue is full - then the
answer must carry Retry-After), and with poll=yes GET /v1/session-starts/{id} until the final
state, which is also the moment the result is delivered. The session_id is <prefix>-<run index>.

    uv run --no-project --python 3.14 python tools/workload/run.py experiments/dpc/start_scenario.py \\
        --base api=http://localhost:8000 --env token=API_TOKEN --set prefix=demo --set station_id=st-highway \\
        --set kw=7 --set poll=yes --duration 20 --rate 6 --concurrency 40 --out results/dpc/demo-load
"""

FINAL = ("done", "rejected", "failed")
REQUIRED = ("token", "prefix", "station_id", "kw", "poll")


def validate(bases, settings):
    missing = [name for name in REQUIRED if not settings.get(name)]
    if "api" not in bases or missing:
        raise ValueError(f"supply --base api=... and the settings {', '.join(REQUIRED)}")


def scenario(ctx):
    auth = {"Authorization": f"Bearer {ctx.settings['token']}"}
    session_id = f"{ctx.settings['prefix']}-{ctx.index}"
    body = {"session_id": session_id, "station_id": ctx.settings["station_id"], "kw": int(ctx.settings["kw"])}
    started = ctx.request("POST", "/v1/session-starts", body=body, headers=auth, expected=(202, 429), label="start")
    if started.status == 429:
        ctx.check("retry-after" in started.headers, "429 without Retry-After")
    elif ctx.settings["poll"] == "yes":
        ctx.poll(
            f"/v1/session-starts/{session_id}",
            lambda reply: reply.json()["state"] in FINAL,
            interval=0.05,
            headers=auth,
            label="state",
        )
