"""DPC lab 3: Ray tasks, the atomic effect receiver, the failure after the effect, backpressure.

    docker compose --profile ray up -d
    python experiments/dpc/lab3.py fault       # О3.1, О3.3, О3.4
    python experiments/dpc/lab3.py inflight    # О3.2, Д3.4: IN_FLIGHT_LIMIT and a slow receiver
    python experiments/dpc/lab3.py keys        # Д3.3: Idempotency-Key of POST /v1/session-starts

Every command recreates api with EXECUTION=ray (and returns nothing to the local mode: run
`docker compose up -d --force-recreate api` afterwards).
"""

import argparse
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from common import (
    call,
    compose,
    count_states,
    get,
    psql,
    reset_station,
    restart_api,
    run_load,
    save,
    start_session,
    summary,
    wait_final,
)

STATION = "st-city"  # limit 150 kW
RUN = uuid.uuid4().hex[:6]
HITS = "/faults/.hits.log"
FLAG = "/faults/after_effect_before_ack"


def start_ray(**env: str) -> None:
    restart_api(EXECUTION="ray", **env)
    warm = f"warm{uuid.uuid4().hex[:6]}"
    start_session(warm, "st-highway", 7)
    if warm not in wait_final([warm], timeout=180):  # the Ray client is connected
        raise RuntimeError("the Ray cluster did not process the warm-up request")


def station() -> dict:
    return get(f"/v1/station-power/{STATION}")


def deliver(session_id: str, kw: int) -> dict:
    return call("POST", "/v1/effects/session-start", {"session_id": session_id, "station_id": STATION, "kw": kw})[1]


# ---- О3.1, О3.3, О3.4 ---------------------------------------------------------------------------


def batch() -> dict:
    """20 starts of 11 kW on a 150 kW station through Ray: 13 accepted, 7 rejected."""
    reset_station(STATION)
    ids = [f"ray{RUN}-{i}" for i in range(20)]
    began = time.time()
    with ThreadPoolExecutor(max_workers=20) as pool:
        list(pool.map(lambda session_id: start_session(session_id, STATION, 11), ids))
    final = wait_final(ids)
    return {
        "posted": len(ids),
        "final_states": count_states(final),
        "executions": sorted({body["execution"] for body in final.values()}),
        "seconds": round(time.time() - began, 1),
        "station": station(),
    }


def repeated_delivery() -> dict:
    """The same effect straight to the receiver: twice in a row and 8 times at once."""
    reset_station(STATION)
    first = deliver(f"dup{RUN}", 50)
    after_first = station()
    second = deliver(f"dup{RUN}", 50)
    after_second = station()
    with ThreadPoolExecutor(max_workers=8) as pool:
        concurrent = list(pool.map(lambda _: deliver(f"dupc{RUN}", 30), range(8)))
    rows = psql(f"SELECT session_id || ':' || deliveries FROM session_effect WHERE station_id = '{STATION}' ORDER BY 1")
    return {
        "first": first,
        "station_after_first": after_first,
        "second": second,
        "station_after_second": after_second,
        "concurrent_8_deliveries_non_duplicate": sum(1 for reply in concurrent if not reply["duplicate"]),
        "station_after_concurrent": station(),
        "deliveries_rows": rows.splitlines(),
    }


def failure_after_effect() -> dict:
    """The Ray worker dies after the receiver stored the effect; Ray retries, the retry delivers
    the same key."""
    reset_station(STATION)
    hits_before = len(compose("exec", "-T", "api", "sh", "-c", f"cat {HITS} 2>/dev/null || true").splitlines())
    compose("exec", "-T", "api", "touch", FLAG)
    session_id = f"fault{RUN}"
    began = time.time()
    status = start_session(session_id, STATION, 50)
    final = wait_final([session_id], timeout=180)
    seconds = time.time() - began
    hits = compose("exec", "-T", "api", "sh", "-c", f"cat {HITS} 2>/dev/null || true").splitlines()
    logs = compose("logs", "--no-log-prefix", "--since", "3m", "api").splitlines()
    effect = psql(
        f"SELECT count(*), coalesce(max(deliveries), 0) FROM session_effect WHERE session_id = '{session_id}'"
    )
    rows, deliveries = (int(value) for value in effect.split("|"))
    return {
        "post_status": status,
        "final": final.get(session_id),
        "seconds_to_final": round(seconds, 1),
        "fault_hits_before": hits_before,
        "fault_hits_after": len(hits),
        "fault_hit_record": hits[-1] if hits else None,
        "flag_file_left": bool(compose("exec", "-T", "api", "sh", "-c", f"ls {FLAG} 2>/dev/null", check=False).strip()),
        "effect_rows": rows,
        "effect_deliveries": deliveries,
        "receiver_log": [line for line in logs if session_id in line and "effect.received" in line],
        "station": station(),
    }


def fault(_: argparse.Namespace) -> None:
    start_ray()
    first, repeated, failure = batch(), repeated_delivery(), failure_after_effect()
    print("batch", first)
    print("repeated", repeated)
    print("fault", failure)
    ok_batch = first["final_states"] == {"done": 13, "rejected": 7} and first["station"]["invariant_ok"]
    ok_repeat = repeated["second"]["duplicate"] and not repeated["first"]["duplicate"]
    ok_repeat = ok_repeat and repeated["station_after_first"]["allocated_kw"] == 50
    ok_repeat = ok_repeat and repeated["station_after_second"]["allocated_kw"] == 50
    ok_repeat = ok_repeat and repeated["concurrent_8_deliveries_non_duplicate"] == 1
    ok_repeat = ok_repeat and repeated["station_after_concurrent"]["allocated_kw"] == 80
    after = failure["station"]
    ok_fault = failure["final"] is not None and failure["final"]["state"] == "done"
    ok_fault = ok_fault and failure["fault_hits_after"] == failure["fault_hits_before"] + 1
    ok_fault = ok_fault and (failure["effect_rows"], failure["effect_deliveries"]) == (1, 2)
    ok_fault = ok_fault and not failure["flag_file_left"]
    ok_fault = ok_fault and (after["allocated_kw"], after["sessions"], after["invariant_ok"]) == (50, 1, True)
    ok = ok_batch and first["executions"] == ["ray"] and ok_repeat and ok_fault
    result = {"items": ["О3.1", "О3.3", "О3.4"], "batch": first, "repeated_delivery": repeated, "fault": failure}
    save("lab3/fault.json", result | {"ok": ok})
    print("ok", ok)


# ---- О3.2, Д3.4 ---------------------------------------------------------------------------------


class Watch:
    """Samples ray_in_flight and queue_length from GET /metrics every 100 ms."""

    def __init__(self) -> None:
        import threading

        self.stop = threading.Event()
        self.in_flight: list[int] = []
        self.queue: list[int] = []
        self.thread = threading.Thread(target=self._run)

    def _run(self) -> None:
        while not self.stop.is_set():
            status, body, _, _ = call("GET", "/metrics", timeout=5)
            if status == 200:
                self.in_flight.append(body["ray_in_flight"])
                self.queue.append(body["queue_length"])
            time.sleep(0.1)

    def __enter__(self) -> Watch:
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop.set()
        self.thread.join()


def inflight_run(delay_ms: int, args: argparse.Namespace) -> dict:
    """The same offered load with a receiver that answers after `delay_ms`."""
    start_ray(RECEIVER_DELAY_MS=str(delay_ms), IN_FLIGHT_LIMIT=str(args.limit), QUEUE_CAPACITY=str(args.capacity))
    prefix = f"if{RUN}d{delay_ms}"
    with Watch() as watch:
        load = run_load(
            f"lab3/inflight-load-{delay_ms}ms", prefix, "st-highway", 7, poll=False,
            duration=args.seconds, rate=args.rate, concurrency=32,
        )  # fmt: skip
        offered_s = load["elapsed_seconds"]
        final = wait_final(load["accepted"], timeout=600)
    metrics = get("/metrics")
    offered = len(load["start_ms"]["202"]) + len(load["start_ms"]["429"])
    in_window = psql(
        "SELECT count(*) FROM session_start_request r, "
        f"(SELECT min(arrived_at) AS first FROM session_start_request WHERE id LIKE '{prefix}-%') t "
        f"WHERE r.id LIKE '{prefix}-%' AND r.finished_at <= t.first + interval '{offered_s:.3f} s'"
    )
    full_ms = [row["timing"]["queue_ms"] + row["timing"]["process_ms"] for row in final.values()]
    return {
        "receiver_delay_ms": delay_ms,
        "offered": offered,
        "skipped_starts": load["skipped_starts"],
        "post_statuses": load["http_statuses"],
        "share_429": round(len(load["start_ms"]["429"]) / offered, 3),
        "accepted": len(load["accepted"]),
        "final_states": count_states(final),
        "throughput_per_s_during_load": round(int(in_window) / offered_s, 2),
        "accept_to_final_ms": summary(full_ms),
        "ray_in_flight_max_sampled": max(watch.in_flight),
        "ray_in_flight_max_server": metrics["ray_in_flight_max"],
        "ray_in_flight_mean": round(sum(watch.in_flight) / len(watch.in_flight), 2),
        "queue_length_max": max(watch.queue),
        "queue_length_mean": round(sum(watch.queue) / len(watch.queue), 1),
        "ray_submitted": metrics["ray_submitted"],
        "load_files": load["files"],
    }


def inflight(args: argparse.Namespace) -> None:
    runs = [inflight_run(delay, args) for delay in args.delays]
    for run in runs:
        print(run)
    bounded = all(
        run["ray_in_flight_max_server"] <= args.limit
        and run["queue_length_max"] <= args.capacity
        and sum(run["final_states"].values()) == run["accepted"]
        for run in runs
    )
    parameters = {"in_flight_limit": args.limit, "queue_capacity": args.capacity, "rate_per_s": args.rate}
    parameters |= {"seconds": args.seconds, "ray": "head 1 CPU + 2 workers x 2 CPU, task num_cpus=0.25"}
    save("lab3/inflight.json", {"items": ["О3.2", "Д3.4"], "parameters": parameters, "runs": runs, "ok": bounded})
    print("ok", bounded)


# ---- Д3.3 ---------------------------------------------------------------------------------------


def post_with_key(key: str, session_id: str, kw: int) -> tuple[int, dict, str | None]:
    body = {"session_id": session_id, "station_id": STATION, "kw": kw}
    status, reply, headers, _ = call("POST", "/v1/session-starts", body, {"Idempotency-Key": key})
    return status, reply, headers.get("Idempotent-Replayed")


def keys(_: argparse.Namespace) -> None:
    """One key: the same request again, another body, and 8 concurrent duplicates."""
    start_ray()
    reset_station(STATION)
    session_id, key = f"key{RUN}", f"k-{RUN}"
    first = post_with_key(key, session_id, 50)
    final = wait_final([session_id], timeout=180)
    repeat = post_with_key(key, session_id, 50)
    other_body = post_with_key(key, session_id, 60)
    with ThreadPoolExecutor(max_workers=8) as pool:
        burst = list(pool.map(lambda _: post_with_key(f"kc-{RUN}", f"keyc{RUN}", 30), range(8)))
    wait_final([f"keyc{RUN}"], timeout=180)
    state = station()
    requests = int(psql(f"SELECT count(*) FROM session_start_request WHERE id IN ('{session_id}', 'keyc{RUN}')"))
    result = {
        "item": "Д3.3",
        "first": first,
        "final_state": final.get(session_id, {}).get("state"),
        "repeat_same_key_same_body": repeat,
        "same_key_other_body": other_body,
        "concurrent_8_statuses": sorted(status for status, _, _ in burst),
        "concurrent_8_new_acceptances": sum(1 for status, _, replayed in burst if status == 202 and not replayed),
        "stored_requests": requests,
        "station": state,
    }
    result["ok"] = (
        first[0] == 202 and first[2] is None
        and repeat[0] == 202 and repeat[2] == "true" and repeat[1]["id"] == first[1]["id"]
        and other_body[0] == 409
        and result["concurrent_8_new_acceptances"] == 1
        and requests == 2
        and (state["allocated_kw"], state["sessions"], state["invariant_ok"]) == (80, 2, True)
    )  # fmt: skip
    save("lab3/keys.json", result)
    for name in ("first", "repeat_same_key_same_body", "same_key_other_body", "concurrent_8_statuses", "station", "ok"):
        print(name, result[name])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["fault", "inflight", "keys"])
    parser.add_argument("--delays", type=int, nargs="+", default=[0, 300])
    parser.add_argument("--rate", type=float, default=25)
    parser.add_argument("--seconds", type=float, default=30)
    parser.add_argument("--limit", type=int, default=8)
    parser.add_argument("--capacity", type=int, default=50)
    args = parser.parse_args()
    {"fault": fault, "inflight": inflight, "keys": keys}[args.command](args)


if __name__ == "__main__":
    main()
