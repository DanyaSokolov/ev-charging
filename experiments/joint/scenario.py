"""Joint scenario Web -> DPC -> Web for the kit tool tools/workload/run.py (card C19, section 6).

One run: a driver takes a connector in Web, sends the start command, the Web event worker passes
the start of the session to DPC, DPC allocates the station power, the station controller starts
charging, Web shows `charging`; then the driver stops the session and DPC shows the power returned.
The controller simulator refuses about 10 % of starts: such a run ends with `cancelled` and is
counted by the label `web-cancelled`; the power must be free in both cases.

From the project root (ports are the defaults of .env.example; WEB_TOKEN is an access token of a
driver from POST /v1/auth/login, DPC_TOKEN is API_TOKEN):

    uv run --no-project --python 3.14 python tools/workload/run.py experiments/joint/scenario.py \\
        --base web=http://localhost:8080 --base dpc=http://localhost:8000 \\
        --env web_token=WEB_TOKEN --env dpc_token=DPC_TOKEN --set station_id=st-demo \\
        --runs 5 --scenario-timeout 120 --out results/joint/run
"""

from uuid import uuid4

FINAL = ("succeeded", "failed")


def validate(bases, settings):
    if not {"web", "dpc"}.issubset(bases):
        raise ValueError("supply both web and dpc bases")
    if not all(settings.get(name) for name in ("web_token", "dpc_token", "station_id")):
        raise ValueError("supply station_id, web_token and dpc_token")


def scenario(ctx):
    web = {"Authorization": f"Bearer {ctx.settings['web_token']}"}
    dpc = {"Authorization": f"Bearer {ctx.settings['dpc_token']}"}

    created = ctx.request("POST", "/v1/sessions", service="web", expected=(201,), label="web-create",
                          body={"station_id": ctx.settings["station_id"], "kw": 11},
                          headers={**web, "Idempotency-Key": str(uuid4())})
    session = created.json()["id"]
    ctx.check(created.json()["status"] == "held", "a new session must be held")

    accepted = ctx.request("POST", f"/v1/sessions/{session}/starts", service="web", expected=(202,),
                           label="web-start", headers={**web, "Idempotency-Key": str(uuid4())})
    operation = ctx.poll(accepted.headers["location"], service="web", headers=web, label="web-operation",
                         interval=1.0, done=lambda reply: reply.json()["status"] in FINAL).json()

    # DPC keeps the request under the session id: the shared identifier of both parts
    decision = ctx.request("GET", f"/v1/session-starts/{session}", service="dpc", headers=dpc, label="dpc-decision")
    ctx.check(decision.json()["state"] == "done", "DPC must have allocated the power for this session")

    if operation["status"] == "succeeded":
        state = ctx.request("GET", f"/v1/sessions/{session}", service="web", headers=web, label="web-charging")
        ctx.check(state.json()["status"] == "charging", "the session must be charging")
        stopped = ctx.request("POST", f"/v1/sessions/{session}/cancel", service="web", headers=web, label="web-stop")
        ctx.check(stopped.json()["status"] == "finished", "the session must be finished")
    else:  # the controller refused: Web has already cancelled the session and returned the power
        state = ctx.request("GET", f"/v1/sessions/{session}", service="web", headers=web, label="web-cancelled")
        ctx.check(state.json()["status"] == "cancelled", "a refused start must cancel the session")

    power = ctx.request("GET", f"/v1/station-power/{ctx.settings['station_id']}", service="dpc", headers=dpc,
                        label="dpc-power").json()
    ctx.check(power["invariant_ok"], "the power invariant of the station must hold")
