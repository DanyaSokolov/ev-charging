"""DPC lab 1: the bounded queue, the worker pool and the shared resource station_power.

    python experiments/dpc/lab1.py invariant     # О1.4: without synchronisation and with the critical section
    python experiments/dpc/lab1.py queue-full    # О1.2, О1.3: 429 + Retry-After at once, /health stays fast
    python experiments/dpc/lab1.py timing        # О1.5 (and Д1.2): time marks, percentiles, Little's law
    python experiments/dpc/lab1.py shutdown      # Д1.4: SIGTERM with a full queue

The load is produced by the kit tool tools/workload/run.py with the scenario start_scenario.py.
"""

import argparse
import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from common import (
    call,
    compose,
    count_states,
    get,
    percentile,
    psql,
    reset_station,
    restart_api,
    run_load,
    save,
    start_session,
    summary,
    wait_final,
    wait_health,
)

RUN = uuid.uuid4().hex[:6]
HEALTH_P95_LIMIT_MS = 100


# ---- О1.4 ---------------------------------------------------------------------------------------


def invariant_scenario(station: str, requests: int, kw: int) -> dict:
    """The station is reset to 0 kW; `requests` starts of `kw` kW are posted at once."""
    reset_station(station)
    ids = [f"inv{uuid.uuid4().hex[:6]}-{i}" for i in range(requests)]
    with ThreadPoolExecutor(max_workers=requests) as pool:
        statuses = list(pool.map(lambda session_id: start_session(session_id, station, kw), ids))
    accepted = [session_id for session_id, status in zip(ids, statuses, strict=True) if status == 202]
    final = wait_final(accepted)
    state = get(f"/v1/station-power/{station}")
    return {
        "posted": len(ids),
        "accepted_into_queue": len(accepted),
        "final_states": count_states(final),
        "station": state,
        "max_sessions_allowed": state["limit_kw"] // kw,
        "lost_kw": state["sessions_kw"] - state["allocated_kw"],
        "over_limit_kw": max(0, state["sessions_kw"] - state["limit_kw"]),
        "invariant_ok": state["invariant_ok"],
    }


def invariant_mode(mode: str, station: str, args: argparse.Namespace) -> dict:
    restart_api(RESOURCE_MODE=mode)
    metrics = get("/metrics")
    runs = [invariant_scenario(station, args.requests, args.kw) for _ in range(args.repeats)]
    for run in runs:
        print(mode, station, run["final_states"], run["station"])
    result = {
        "item": "О1.4",
        "parameters": {"resource_mode": mode, "station": station, "requests": args.requests, "kw": args.kw}
        | {name: metrics[name] for name in ("workers", "queue_capacity")},
        "runs": runs,
        "violations": sum(1 for run in runs if not run["invariant_ok"]),
    }
    save(f"lab1/invariant_{mode}.json", result)
    return result


def invariant(args: argparse.Namespace) -> None:
    """The same scenario in both modes; the unprotected one works only with the test station."""
    unprotected = invariant_mode("unprotected", "test-unprotected", args)
    locked = invariant_mode("locked", "st-city", args)
    print("ok", unprotected["violations"] > 0 and locked["violations"] == 0)


# ---- О1.2, О1.3 ---------------------------------------------------------------------------------


class Sampler:
    """Reads GET /health every 50 ms and GET /metrics every 100 ms while the load runs."""

    def __init__(self) -> None:
        self.stop = threading.Event()
        self.health_ms: list[float] = []
        self.health_failed = 0
        self.metrics: list[dict] = []
        self.threads = [threading.Thread(target=self._health), threading.Thread(target=self._metrics)]

    def __enter__(self) -> Sampler:
        for thread in self.threads:
            thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop.set()
        for thread in self.threads:
            thread.join()

    def _health(self) -> None:
        while not self.stop.is_set():
            status, _, _, seconds = call("GET", "/health", timeout=5)
            if status == 200:
                self.health_ms.append(seconds * 1000)
            else:
                self.health_failed += 1
            time.sleep(0.05)

    def _metrics(self) -> None:
        while not self.stop.is_set():
            status, body, _, _ = call("GET", "/metrics", timeout=5)
            if status == 200:
                self.metrics.append(body)
            time.sleep(0.1)

    def seen(self, name: str) -> list[int]:
        return [sample[name] for sample in self.metrics if name in sample]

    def health(self) -> dict:
        values = self.health_ms
        return {
            "samples": len(values),
            "failed": self.health_failed,
            **{f"p{q}_ms": round(percentile(values, q), 2) for q in (50, 95, 99)},
            "max_ms": round(max(values), 2),
            "p95_limit_ms": HEALTH_P95_LIMIT_MS,
        }


def queue_full(args: argparse.Namespace) -> None:
    before = get("/metrics")
    with Sampler() as sampler:
        load = run_load(
            "lab1/queue_full-load", f"q{RUN}", args.station, args.kw, poll=False,
            duration=args.seconds, rate=args.rate, concurrency=args.clients,
        )  # fmt: skip
    final = wait_final(load["accepted"])
    after = get("/metrics")
    capacity, workers = after["queue_capacity"], after["workers"]
    queue = sampler.seen("queue_length")
    result = {
        "items": ["О1.2", "О1.3"],
        "parameters": {"queue_capacity": capacity, "workers": workers, "clients": args.clients}
        | {"offered_rate_per_s": args.rate, "duration_s": args.seconds, "station": args.station},
        "load": {name: load[name] for name in ("http_statuses", "scenarios", "skipped_starts", "files")},
        "accepted": len(load["accepted"]),
        "refused_429": len(load["start_ms"]["429"]),
        "refusals_without_retry_after": load["scenarios"].get("failed", 0),
        "post_429_ms": summary(load["start_ms"]["429"]),
        "post_202_ms": summary(load["start_ms"]["202"]),
        "queue_length_max_seen": max(queue),
        "share_of_samples_queue_full": round(sum(1 for length in queue if length >= capacity) / len(queue), 3),
        "processing_max_seen": max(sampler.seen("processing")),
        "health": sampler.health(),
        "final_states_of_accepted": count_states(final),
        "accepted_without_final_state": len(load["accepted"]) - len(final),
        "server_rejected_counter_delta": after["rejected"] - before["rejected"],
    }
    result["ok"] = (
        result["health"]["p95_ms"] <= HEALTH_P95_LIMIT_MS
        and result["refused_429"] > 0
        and result["refusals_without_retry_after"] == 0
        and result["queue_length_max_seen"] <= capacity
        and result["processing_max_seen"] <= workers
        and result["accepted_without_final_state"] == 0
        and result["server_rejected_counter_delta"] == result["refused_429"]
    )
    save("lab1/queue_full.json", result)
    for key in ("parameters", "accepted", "refused_429", "queue_length_max_seen", "processing_max_seen", "health"):
        print(key, result[key])
    print("ok", result["ok"])


# ---- О1.5, Д1.2 ---------------------------------------------------------------------------------


def littles_law(rows: list[dict], arrival_window_s: float, in_system: list[int]) -> dict:
    """L = lambda * W for the system "queue + processing", on the same run."""
    arrival_rate = len(rows) / arrival_window_s
    mean_time_s = sum(row["timing"]["queue_ms"] + row["timing"]["process_ms"] for row in rows) / len(rows) / 1000
    return {
        "arrival_rate_per_s": round(arrival_rate, 3),
        "mean_time_in_system_s": round(mean_time_s, 3),
        "lambda_times_w": round(arrival_rate * mean_time_s, 3),
        "mean_number_in_system_sampled": round(sum(in_system) / len(in_system), 3),
        "samples": len(in_system),
    }


def timing(args: argparse.Namespace) -> None:
    """Every client posts a start and polls it: the first final GET is the delivery mark.
    The api is restarted first: the percentiles of /metrics then describe only this run."""
    restart_api()
    with Sampler() as sampler:
        load = run_load(
            "lab1/timing-load", f"t{RUN}", args.station, 7, poll=True,
            runs=args.requests, rate=args.rate, concurrency=args.requests, scenario_timeout=120,
        )  # fmt: skip
        window_s = load["elapsed_seconds"]
    rows = list(wait_final(load["accepted"]).values())
    metrics = get("/metrics")
    timings = [row["timing"] for row in rows]
    in_system = [sample["queue_length"] + sample["processing"] for sample in sampler.metrics]
    server = ("queue_length", "processing", "rejected", "accepted", "finished", "order_violations", "domain_ms")
    result = {
        "items": ["О1.5", "Д1.2"],
        "parameters": {"requests": args.requests, "rate_per_s": args.rate}
        | {name: metrics[name] for name in ("workers", "queue_capacity")},
        "load": {name: load[name] for name in ("http_statuses", "scenarios", "elapsed_seconds", "files")},
        "http_answer_of_post_ms": summary(load["start_ms"]["202"]),
        "queue_wait_ms": summary([timing["queue_ms"] for timing in timings]),
        "processing_ms": summary([timing["process_ms"] for timing in timings]),
        "accept_to_final_ms": summary([timing["queue_ms"] + timing["process_ms"] for timing in timings]),
        "delivery_wait_ms": summary([timing["deliver_ms"] for timing in timings if timing["deliver_ms"] is not None]),
        "order_ok_all": all(timing.get("order_ok") for timing in timings),
        "server_metrics": {name: metrics[name] for name in server} | {"http_latency_ms": metrics["latency_ms"]},
        "littles_law": littles_law(rows, window_s, in_system),
    }
    result["ok"] = len(rows) == args.requests and result["order_ok_all"] and metrics["order_violations"] == 0
    save("lab1/timing.json", result)
    for key in ("http_answer_of_post_ms", "queue_wait_ms", "processing_ms", "accept_to_final_ms", "delivery_wait_ms"):
        print(key, result[key])
    print("littles_law", result["littles_law"], "ok", result["ok"])


# ---- Д1.4 ---------------------------------------------------------------------------------------


def fill_queue(target: int) -> tuple[list[str], dict[int, int]]:
    accepted: list[str] = []
    statuses: dict[int, int] = {}
    for i in range(target * 8):
        if len(accepted) >= target:
            break
        session_id = f"sd{RUN}-{i}"
        status = start_session(session_id, "st-highway", 7)
        statuses[status] = statuses.get(status, 0) + 1
        if status == 202:
            accepted.append(session_id)
    return accepted, statuses


def stop_under_load() -> tuple[dict[str, int], float]:
    """`docker compose stop api` sends SIGTERM; meanwhile a client keeps posting new starts."""
    during: dict[str, int] = {}
    stopped = threading.Event()

    def keep_posting() -> None:
        n = 0
        while not stopped.is_set():
            status = str(start_session(f"sdlate{RUN}-{n}", "st-highway", 7, timeout=3))
            during[status] = during.get(status, 0) + 1
            n += 1
            time.sleep(0.1)

    began = time.time()
    stopper = threading.Thread(target=lambda: compose("stop", "api"))
    stopper.start()
    time.sleep(0.3)
    poster = threading.Thread(target=keep_posting)
    poster.start()
    stopper.join()
    seconds = time.time() - began
    stopped.set()
    poster.join()
    return during, seconds


def shutdown(_: argparse.Namespace) -> None:
    metrics = get("/metrics")
    accepted, before = fill_queue(metrics["workers"] + metrics["queue_capacity"])
    at_signal = get("/metrics")
    during, stop_seconds = stop_under_load()
    logs = compose("logs", "--no-log-prefix", "--since", "5m", "api").splitlines()
    marks = ('"shutdown.', '"api.stopped"')
    events = [json.loads(line) for line in logs if line.startswith("{") and any(mark in line for mark in marks)]

    compose("start", "api")
    wait_health()
    ids = ",".join(f"'{session_id}'" for session_id in accepted)
    counts = psql(f"SELECT state, count(*) FROM session_start_request WHERE id IN ({ids}) GROUP BY state")
    states = {state: int(count) for state, count in (line.split("|") for line in counts.splitlines())}
    late = int(psql(f"SELECT count(*) FROM session_start_request WHERE id LIKE 'sdlate{RUN}-%'"))
    result = {
        "item": "Д1.4",
        "accepted_before_signal": len(accepted),
        "post_statuses_before_signal": before,
        "queue_length_at_signal": at_signal["queue_length"],
        "processing_at_signal": at_signal["processing"],
        "post_statuses_during_shutdown": during,
        "status_0_means": "no answer: the listener is already closed after the drain",
        "requests_accepted_during_shutdown": late,
        "stop_took_s": round(stop_seconds, 1),
        "final_states_of_accepted": states,
        "log": events[-3:],
    }
    result["ok"] = set(states) <= {"done", "rejected"} and sum(states.values()) == len(accepted) and late == 0
    result["ok"] = result["ok"] and "503" in during
    save("lab1/shutdown.json", result)
    for key in ("accepted_before_signal", "queue_length_at_signal", "post_statuses_during_shutdown", "stop_took_s"):
        print(key, result[key])
    print(result["final_states_of_accepted"], result["log"], "ok", result["ok"])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["invariant", "queue-full", "timing", "shutdown"])
    parser.add_argument("--station", default="st-highway")
    parser.add_argument("--requests", type=int, help="invariant: starts per run (40); timing: requests (120)")
    parser.add_argument("--kw", type=int, default=11)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--clients", type=int, default=16)
    parser.add_argument("--seconds", type=float, default=20)
    parser.add_argument("--rate", type=float, help="starts per second: queue-full 200, timing 6")
    args = parser.parse_args()
    defaults = {"invariant": (40, None), "queue-full": (None, 200), "timing": (120, 6), "shutdown": (None, None)}
    args.requests = args.requests or defaults[args.command][0]
    args.rate = args.rate or defaults[args.command][1]
    {"invariant": invariant, "queue-full": queue_full, "timing": timing, "shutdown": shutdown}[args.command](args)


if __name__ == "__main__":
    main()
