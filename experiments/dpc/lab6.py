"""DPC lab 6: the role through an etcd lease, fencing on the resource, the paused old owner.

    docker compose --profile coord up -d
    python experiments/dpc/lab6.py transition      # О6.1: how long the role has no owner
    python experiments/dpc/lab6.py pause           # О6.2, О6.3: fencing on, station st-balance
    python experiments/dpc/lab6.py pause-nofence   # О6.3 without protection, the test station

The owner key is also watched by the kit tool tools/etcd_watch.py (results/dpc/lab6/etcd_watch.txt).
"""

import argparse
import re
import subprocess
import time

from common import ENV, PYTHON, RESULTS, ROOT, call, compose, get, percentile, psql, restart_api, save

TTL = int(ENV.get("LEASE_TTL_S", "5"))
ROLE_KEY = ENV.get("ROLE_KEY", "/roles/power-balancer")
ETCD = f"http://localhost:{ENV.get('ETCD_PORT', '2379')}"
COORDINATORS = ("coordinator-a", "coordinator-b")


def coordinator() -> dict:
    return call("GET", "/v1/coordinator", timeout=5)[1] or {}


def registered(state: dict) -> bool:
    """The owner in etcd has registered its generation on the resource."""
    return bool(state.get("owner")) and (state.get("registered") or {}).get("generation") == state.get("generation")


def wait_owner(timeout: float = 60) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        state = coordinator()
        if registered(state):
            return state
        time.sleep(0.1)
    raise RuntimeError("no owner of the role")


# ---- О6.1 ---------------------------------------------------------------------------------------


def transition_trial(trial: int, graceful: bool) -> dict:
    before = wait_owner()
    time.sleep(2.5)  # not right after a renewal: the kill lands at an arbitrary moment of the lease
    sent = time.monotonic()
    compose("stop" if graceful else "kill", before["owner"])
    stopped = time.monotonic()
    owner_at = registered_at = None
    after: dict = {}
    while time.monotonic() - stopped < 30 and registered_at is None:
        after = coordinator()
        now = time.monotonic()
        if owner_at is None and after.get("owner") not in (None, before["owner"]):
            owner_at = now
        if owner_at is not None and registered(after):
            registered_at = now
        time.sleep(0.03)
    compose("up", "-d", "--no-deps", before["owner"])
    time.sleep(2)
    return {
        "trial": trial,
        "how": "docker compose stop (SIGTERM, lease revoked)" if graceful else "docker compose kill (SIGKILL)",
        "old_owner": before["owner"],
        "old_generation": before["generation"],
        "new_owner": after.get("owner"),
        "new_generation": after.get("generation"),
        "command_took_s": round(stopped - sent, 3),
        "new_owner_in_etcd_after_s": round(owner_at - stopped, 3) if owner_at else None,
        "new_generation_registered_after_s": round(registered_at - stopped, 3) if registered_at else None,
    }


def transition(args: argparse.Namespace) -> None:
    """`trials` SIGKILLs of the owner and one graceful stop; etcd_watch.py is an independent witness."""
    compose("up", "-d", "--no-deps", "etcd", *COORDINATORS)
    (RESULTS / "lab6").mkdir(parents=True, exist_ok=True)
    with (RESULTS / "lab6" / "etcd_watch.txt").open("w", encoding="utf-8") as output:
        command = [*PYTHON, "-u", "tools/etcd_watch.py", ROLE_KEY, "--etcd", ETCD, "--every", "0.05"]
        watch = subprocess.Popen(command, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT)
        try:
            runs = [transition_trial(trial, graceful=trial > args.trials) for trial in range(1, args.trials + 2)]
        finally:
            watch.terminate()
            watch.wait()
    for run in runs:
        print(run)
    killed = [run["new_owner_in_etcd_after_s"] for run in runs if "SIGKILL" in run["how"]]
    moved = all(run["new_owner"] not in (None, run["old_owner"]) for run in runs)
    result = {
        "item": "О6.1",
        "parameters": {"lease_ttl_s": TTL, "keepalive_every_s": round(TTL / 3, 2), "candidate_retry_s": 0.2}
        | {"poll_s": 0.03},
        "measured": "from the moment `docker compose kill <owner>` returned (the process is dead) to the first "
        "GET /v1/coordinator that shows the other owner in etcd; then to the registration of its generation",
        "runs": runs,
        "sigkill_transition_s": {"min": min(killed), "median": percentile(killed, 50), "max": max(killed)},
        "generations_grow": all(run["new_generation"] > run["old_generation"] for run in runs),
        "etcd_watch": "results/dpc/lab6/etcd_watch.txt",
    }
    result["ok"] = moved and result["generations_grow"] and max(killed) <= TTL + 1.5
    save("lab6/transition.json", result)
    print(result["sigkill_transition_s"], "generations grow:", result["generations_grow"], "ok", result["ok"])


# ---- О6.2, О6.3 ---------------------------------------------------------------------------------


def history(station: str) -> list[dict]:
    return get(f"/v1/history?station_id={station}&limit=2000")["history"]


def prepare(station: str, fencing: bool) -> dict:
    """Clean history, the wanted FENCING mode of the resource, both coordinators on `station`."""
    compose("stop", *COORDINATORS)
    restart_api(FENCING="on" if fencing else "off")
    psql(
        f"DELETE FROM operation_history WHERE station_id = '{station}' OR kind = 'register'; "
        f"DELETE FROM role_generation; UPDATE post_limit SET limit_kw = 50 WHERE station_id = '{station}';"
    )
    # --no-deps: otherwise compose recreates api as a dependency, with FENCING from .env again
    env = {"BALANCER_STATION": station}
    compose("up", "-d", "--no-deps", "--force-recreate", "etcd", *COORDINATORS, env=env)
    time.sleep(1)
    if get("/v1/coordinator")["fencing"] is not fencing:
        raise RuntimeError("api runs in another FENCING mode than the experiment asks for")
    return wait_owner()


def wait_mid_plan(station: str, owner: str) -> dict:
    """The owner has just decreased a limit of a plan and is waiting to send the increase.

    The plan must not move the priority to p4: the new owner, seeing equal limits, starts with p4,
    and an old increase of the same post would not exceed the limit.
    """
    seen = 0
    deadline = time.time() + 120
    while time.time() < deadline:
        rows = history(station)
        for row in rows[seen:]:
            op = row.get("op_id") or ""
            mine = row["owner"] == owner and row["accepted"] and "-decrease-" in op and "-to-p4-" not in op
            if mine and re.search(r"plan([2-9]|\d\d)-", op):
                return row
        seen = len(rows)
        time.sleep(0.1)
    raise RuntimeError("no suitable plan seen")


def wait_new_owner_wrote(station: str, new: str, since: float) -> dict:
    while time.monotonic() - since < 60:
        state = coordinator()
        wrote = any(row["owner"] == new and row["kind"] == "write" and row["accepted"] for row in history(station))
        if state.get("owner") == new and registered(state) and wrote:
            return state
        time.sleep(0.1)
    raise RuntimeError("the role did not move")


def pause_evidence(station: str, old: str, new: str) -> dict:
    rows = history(station)
    at = next(row["seq"] for row in rows if row["kind"] == "register" and row["owner"] == new and row["accepted"])
    write_keys = ("seq", "op_id", "generation", "accepted", "reason", "current_generation", "station_sum_after")
    around_keys = ("seq", "kind", "owner", "generation", "post_id", "limit_kw", "accepted", "reason")
    late = [row for row in rows if row["owner"] == old and row["kind"] == "write" and row["seq"] > at]
    logs = compose("logs", "--no-log-prefix", "--since", "2m", old).splitlines()
    marks = ("write.rejected", "role.fenced", "role.lost")
    return {
        "old_owner_writes_after_new_registration": [{key: row[key] for key in write_keys} for row in late],
        "history_around": [
            {key: row[key] for key in (*around_keys, "station_sum_after")}
            for row in rows
            if at - 4 <= row["seq"] <= at + 6
        ],
        "history_check": get(f"/v1/history/check?station_id={station}"),
        "posts_after": get(f"/v1/posts/{station}"),
        "old_owner_log": [line[:260] for line in logs if any(mark in line for mark in marks)][-4:],
    }


def pause(station: str, fencing: bool) -> None:
    """The owner is frozen (docker pause) inside a plan for longer than the lease, then resumed."""
    first = prepare(station, fencing)
    old = first["owner"]
    new = next(name for name in COORDINATORS if name != old)
    paused_after = wait_mid_plan(station, old)
    began = time.monotonic()
    compose("pause", old)
    state = wait_new_owner_wrote(station, new, began)
    took_over = time.monotonic() - began
    time.sleep(1.0)
    compose("unpause", old)
    paused_for = time.monotonic() - began
    time.sleep(6)

    evidence = pause_evidence(station, old, new)
    late, check = evidence["old_owner_writes_after_new_registration"], evidence["history_check"]
    result = {
        "items": ["О6.2", "О6.3"] if fencing else ["О6.3"],
        "fencing": fencing,
        "station": station,
        "old_owner": {"name": old, "generation": first["generation"]},
        "new_owner": {"name": new, "generation": state["generation"]},
        "paused_after_write": {key: paused_after[key] for key in ("seq", "op_id", "limit_kw", "station_sum_after")},
        "new_owner_wrote_after_s": round(took_over, 2),
        "paused_for_s": round(paused_for, 2),
        "lease_ttl_s": TTL,
        **evidence,
    }
    if fencing:
        stale = all(not row["accepted"] and row["reason"] == "stale-generation" for row in late)
        result["ok"] = bool(late) and stale and check["ok"] and evidence["posts_after"]["invariant_ok"]
    else:
        result["ok"] = bool(late) and any(row["accepted"] for row in late) and not check["ok"]
        result["note"] = "ok here means: the violation was reproduced on the test station"
    save(f"lab6/pause_{'fencing' if fencing else 'nofence'}.json", result)
    for key in ("old_owner", "new_owner", "paused_after_write", "new_owner_wrote_after_s", "paused_for_s"):
        print(key, result[key])
    print(late, check, result["posts_after"], "ok", result["ok"], sep="\n")
    if not fencing:  # back to the protected mode and the working station
        compose("stop", *COORDINATORS)
        restart_api(FENCING="on")
        compose("up", "-d", "--no-deps", "--force-recreate", *COORDINATORS)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["transition", "pause", "pause-nofence"])
    parser.add_argument("--trials", type=int, default=5)
    args = parser.parse_args()
    if args.command == "transition":
        transition(args)
    else:
        pause("test-nofence" if args.command == "pause-nofence" else "st-balance", args.command == "pause")


if __name__ == "__main__":
    main()
