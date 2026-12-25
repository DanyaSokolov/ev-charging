"""DPC lab 2: the parallel integral of the card function, accuracy, speed-up, the shared sum.

    python experiments/dpc/lab2.py correct     # О2.1: every method with 1, 2, 4 processes
    python experiments/dpc/lab2.py accuracy    # О2.2: convergence, error bounds, summation order
    python experiments/dpc/lab2.py speedup [--start-method fork] [--out NAME]   # О2.3
    python experiments/dpc/lab2.py profile     # О2.3: py-spy on a 4-process run
    python experiments/dpc/lab2.py modes       # О2.4: one shared accumulator, with and without a lock
    python experiments/dpc/lab2.py extras      # Д2.5 histogram, Д2.6 cancellation

Model: P(t) = 150 / (1 + t / 0.5) kW on [0, 1] h; the reference is 150 * 0.5 * ln(3) kWh.
The table of О2.3 is built by the kit tool tools/bench_table.py from the CSV of the runs.
"""

import argparse
import csv
import math
import statistics
import subprocess
import sys
import time

from common import PYTHON, RESULTS, ROOT, call, compose, get, save

A, B, P_MAX, TAU = 0.0, 1.0, 150.0, 0.5
REFERENCE = P_MAX * TAU * math.log(1 + B / TAU)
BENCH_N = 20_000_000
METHODS = ("midpoint", "trapezoid", "simpson")
WORKERS = (1, 2, 4)
SECOND = 2 * P_MAX / TAU**2  # max |P''| on [0, 1], reached at t = 0
FOURTH = 24 * P_MAX / TAU**4  # max |P''''|
BOUNDS = {
    "midpoint": lambda n: (B - A) ** 3 / (24 * n**2) * SECOND,
    "trapezoid": lambda n: (B - A) ** 3 / (12 * n**2) * SECOND,
    "simpson": lambda n: (B - A) ** 5 / (180 * n**4) * FOURTH,
}


def compute(**body: object) -> dict:
    status, reply, _, _ = call("POST", "/v1/compute", {"a": A, "b": B, **body}, timeout=1800)
    if status != 200:
        raise RuntimeError(f"POST /v1/compute -> {status}: {reply}")
    return reply["result"]


# ---- О2.1 ---------------------------------------------------------------------------------------


def correct(_: argparse.Namespace) -> None:
    keep = ("method", "workers", "n", "value", "reference", "error", "relative_error", "within_tolerance", "wall_s")
    rows = []
    for method in METHODS:
        for workers in WORKERS:
            result = compute(n=BENCH_N, workers=workers, method=method)
            rows.append({name: result[name] for name in (*keep, "ranges")})
            print(method, workers, result["value"], f"{result['error']:.3e}", result["within_tolerance"])
    spread = {}
    for method in METHODS:
        values = [row["value"] for row in rows if row["method"] == method]
        spread[method] = max(values) - min(values)
    parameters = {"a": A, "b": B, "p_max": P_MAX, "tau": TAU, "n": BENCH_N, "tolerance_relative": 1e-6}
    ok = all(row["within_tolerance"] for row in rows)
    save(
        "lab2/correct.json",
        {
            "item": "О2.1",
            "parameters": parameters,
            "rows": rows,
            "max_difference_between_worker_counts": spread,
            "ok": ok,
        },
    )
    print("ok", ok)


# ---- О2.2 ---------------------------------------------------------------------------------------


def convergence() -> list[dict]:
    """The error at n and 2n: the ratio shows the order of the method (4 or 16)."""
    table = []
    for method in METHODS:
        previous = None
        for n in (100, 200, 400, 800, 1600, 3200):
            error = compute(n=n, workers=1, method=method)["error"]
            ratio = previous / error if previous else None
            order = math.log2(ratio) if ratio else None
            row = {"method": method, "n": n, "error": error, "bound": BOUNDS[method](n)}
            table.append(row | {"error_n_over_error_2n": ratio, "observed_order": order})
            previous = error
            print(method, n, f"{error:.3e}", f"bound {row['bound']:.3e}", f"ratio {ratio:.2f}" if ratio else "")
    return table


def summation_orders() -> list[dict]:
    """At a large n the error of the method is below the rounding error: the order of adding shows."""
    rows = []
    for order in ("forward", "reverse", "kahan"):
        for n in (BENCH_N, 2 * BENCH_N):
            result = compute(n=n, workers=1, method="midpoint", order=order)
            bound = BOUNDS["midpoint"](n)
            rows.append(
                {"order": order, "n": n, "error": result["error"], "method_bound": bound, "value": result["value"]}
            )
            print(order, n, f"{result['error']:.3e}", f"method bound {bound:.3e}")
    return rows


def accuracy(_: argparse.Namespace) -> None:
    table = convergence()
    epsilon = sys.float_info.epsilon
    rounding = {
        "epsilon": epsilon,
        "n": BENCH_N,
        "naive_bound_n_eps_sum": BENCH_N * epsilon * REFERENCE,
        "typical_sqrt_n_eps_sum": math.sqrt(BENCH_N) * epsilon * REFERENCE,
    }
    result = {
        "item": "О2.2",
        "reference": REFERENCE,
        "max_abs_second_derivative": SECOND,
        "max_abs_fourth_derivative": FOURTH,
        "convergence": table,
        "summation_order_at_large_n": summation_orders(),
        "rounding_estimate": rounding,
        "ok": all(row["error"] <= row["bound"] for row in table),
    }
    save("lab2/accuracy.json", result)
    print("ok", result["ok"])


# ---- О2.3 ---------------------------------------------------------------------------------------


def speedup_runs(start_method: str | None, repeats: int, n: int) -> list[dict]:
    keep = ("timing", "error", "within_tolerance", "start_method")
    runs = []
    for attempt in range(1, repeats + 1):
        for workers in WORKERS:
            body = {"n": n, "workers": workers} | ({"start_method": start_method} if start_method else {})
            result = compute(**body)
            run = {"workers": workers, "attempt": attempt, "seconds": result["wall_s"]}
            runs.append(run | {name: result[name] for name in keep})
            print(attempt, workers, result["wall_s"], result["timing"]["compute_s"])
    return runs


def bench_table(runs: list[dict], out: str) -> str:
    """workers,seconds as CSV -> the Markdown table of the kit tool (median, speed-up, efficiency)."""
    (RESULTS / "lab2").mkdir(parents=True, exist_ok=True)
    path = RESULTS / "lab2" / f"{out}.csv"
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["workers", "seconds"])
        writer.writerows([run["workers"], run["seconds"]] for run in runs)
    table = subprocess.run([*PYTHON, "tools/bench_table.py", str(path)], cwd=ROOT, text=True, capture_output=True)
    return table.stdout


def speedup_summary(runs: list[dict]) -> list[dict]:
    """What the wall time consists of, per number of processes (medians of the repeats)."""
    median = statistics.median
    base = median(run["seconds"] for run in runs if run["workers"] == 1)
    rows = []
    for workers in WORKERS:
        mine = [run for run in runs if run["workers"] == workers]
        seconds = [run["seconds"] for run in mine]
        timings = [run["timing"] for run in mine]
        rows.append(
            {
                "workers": workers,
                "runs": len(seconds),
                "median_s": round(median(seconds), 4),
                "min_s": round(min(seconds), 4),
                "max_s": round(max(seconds), 4),
                "speedup": round(base / median(seconds), 3),
                "efficiency": round(base / median(seconds) / workers, 3),
                "median_startup_s": round(median(timing["last_begin_s"] for timing in timings), 4),
                "median_longest_part_s": round(median(max(timing["compute_s"]) for timing in timings), 4),
                "median_sum_of_parts_s": round(median(sum(timing["compute_s"]) for timing in timings), 4),
                "median_collect_s": round(median(timing["collect_s"] for timing in timings), 4),
            }
        )
    return rows


def speedup(args: argparse.Namespace) -> None:
    cpus = int(compose("exec", "-T", "api", "nproc").strip())
    runs = speedup_runs(args.start_method, args.repeats, args.n)
    table = bench_table(runs, args.out)
    print(table)
    parameters = {"a": A, "b": B, "n": args.n, "method": "midpoint", "repeats": args.repeats}
    parameters |= {"start_method": runs[0]["start_method"], "cpus_visible_in_container": cpus}
    result = {
        "item": "О2.3",
        "parameters": parameters,
        "measured_time": "wall_s of the service: from creating the processes to the combined result "
        "(process start + pickling of arguments + computation + collecting through pipes)",
        "summary": speedup_summary(runs),
        "bench_table_md": table,
        "runs": runs,
        "ok": all(run["within_tolerance"] for run in runs),
    }
    save(f"lab2/{args.out}.json", result)


PROFILE_S = 12
PROFILE_FILE = "/data/profile.txt"
LOOP, START, IDLE, OTHER = "integration loop (integrate._points)", "process start (spawn, imports)", "idle", "other"
IDLE_FRAMES = ("select", "wait", "accept", "poll", "recv", "_worker", "run_forever", "join")


def sample_group(stack: str) -> str:
    if "_points" in stack:
        return LOOP
    if "spawn_main" in stack or "_find_and_load" in stack:
        return START
    return IDLE if any(word in stack.rsplit(";", 1)[-1] for word in IDLE_FRAMES) else OTHER


def profile(_: argparse.Namespace) -> None:
    """py-spy samples api (pid 1) and its child processes while 4-process computations run."""
    record = f"py-spy record --pid 1 --subprocesses --format raw --rate 100 --duration {PROFILE_S}"
    compose("exec", "-T", "api", "rm", "-f", PROFILE_FILE)
    command = ["docker", "compose", "exec", "-T", "api", *record.split(), "--output", PROFILE_FILE]
    sampler = subprocess.Popen(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    time.sleep(2.0)
    results = [compute(n=BENCH_N, workers=4) for _ in range(2)]
    output, _ = sampler.communicate(timeout=120)
    raw = compose("exec", "-T", "api", "cat", PROFILE_FILE, check=False)
    (RESULTS / "lab2").mkdir(parents=True, exist_ok=True)
    (RESULTS / "lab2" / "profile_raw.txt").write_text(raw, encoding="utf-8")

    groups = dict.fromkeys((LOOP, START, IDLE, OTHER), 0)
    leaf: dict[str, int] = {}
    for line in raw.splitlines():
        stack, _, count = line.rpartition(" ")
        if count.isdigit():
            groups[sample_group(stack)] += int(count)
            frame = stack.rsplit(";", 1)[-1]
            leaf[frame] = leaf.get(frame, 0) + int(count)
    result = {
        "item": "О2.3",
        "tool": record,
        "py_spy_output": output.strip().splitlines()[-4:],
        "runs_during_profile": [{"wall_s": run["wall_s"], "timing": run["timing"]} for run in results],
        "samples_total": sum(groups.values()),
        "samples_by_group": groups,
        "top_leaf_frames": sorted(leaf.items(), key=lambda item: -item[1])[:12],
        "ok": groups[LOOP] > 0,
    }
    save("lab2/profile.json", result)
    print("samples", result["samples_total"], groups)


# ---- О2.4 ---------------------------------------------------------------------------------------


def modes(_: argparse.Namespace) -> None:
    n, workers = 400_000, 4
    keep = ("value", "reference", "error", "relative_error", "within_tolerance", "wall_s")
    rows = []
    for attempt in range(1, 4):
        for mode in ("none", "lock", "local"):
            result = compute(n=n, workers=workers, mode=mode, sync_every=1)
            row = {"mode": mode, "attempt": attempt, "workers": workers} | {name: result[name] for name in keep}
            rows.append(row | {"lost_share": max(0.0, 1 - result["value"] / result["reference"])})
            print(
                mode, attempt, result["value"], f"{result['error']:.3e}", result["within_tolerance"], result["wall_s"]
            )
    single = compute(n=n, workers=1, mode="none", sync_every=1)
    safe = all(row["within_tolerance"] for row in rows if row["mode"] != "none")
    lost = all(not row["within_tolerance"] for row in rows if row["mode"] == "none")
    parameters = {"n": n, "workers": workers, "method": "midpoint", "sync_every": 1}
    parameters["shared"] = "multiprocessing RawValue('d') in shared memory; lock: multiprocessing.Lock"
    result = {
        "item": "О2.4",
        "parameters": parameters,
        "rows": rows,
        "one_process_without_sync": {name: single[name] for name in ("value", "error", "within_tolerance")},
        "ok": safe and lost and single["within_tolerance"],
    }
    save("lab2/modes.json", result)
    print("ok", result["ok"])


# ---- Д2.5, Д2.6 ---------------------------------------------------------------------------------


def histogram_check(sessions: int = 400_000) -> dict:
    one = get(f"/v1/histogram?sessions={sessions}&workers=1")
    four = get(f"/v1/histogram?sessions={sessions}&workers=4")
    return {
        "sessions": sessions,
        "bins": len(one["histogram"]),
        "equal_1_vs_4_processes": one["histogram"] == four["histogram"],
        "total": four["total"],
        "wall_s": {"1": one["wall_s"], "4": four["wall_s"]},
        "first_bins": dict(list(one["histogram"].items())[:6]),
    }


def cancel_check(n: int = 400_000_000) -> dict:
    """A long computation is cancelled through the API; how soon does every process stop?"""
    status, job, _, _ = call("POST", "/v1/compute", {"a": A, "b": B, "n": n, "workers": 4, "async": True})
    if status != 202:
        raise RuntimeError(f"POST /v1/compute -> {status}: {job}")
    time.sleep(2.0)
    before = get(f"/v1/compute/{job['id']}")
    sent = time.monotonic()
    call("DELETE", f"/v1/compute/{job['id']}")
    samples = []
    while time.monotonic() - sent < 10:
        state = get(f"/v1/compute/{job['id']}")
        samples.append((round(time.monotonic() - sent, 3), state["active_parts"], state["state"]))
        if state["active_parts"] == 0 and state["state"] != "running":
            break
        time.sleep(0.02)
    return {
        "n": n,
        "workers": 4,
        "active_parts_before_cancel": before["active_parts"],
        "zero_active_parts_after_s": samples[-1][0],
        "server_stopped_after_s": state.get("stopped_after_s"),
        "final_state": state["state"],
        "result": state["result"],
        "samples": samples if len(samples) <= 5 else samples[:3] + samples[-2:],
    }


def extras(_: argparse.Namespace) -> None:
    histogram, cancel = histogram_check(), cancel_check()
    print("histogram", histogram)
    print("cancel", cancel)
    ok = histogram["equal_1_vs_4_processes"] and cancel["final_state"] == "cancelled" and cancel["result"] is None
    ok = ok and cancel["active_parts_before_cancel"] == 4 and cancel["zero_active_parts_after_s"] <= 1.0
    save("lab2/extras.json", {"items": ["Д2.5", "Д2.6"], "histogram": histogram, "cancel": cancel, "ok": ok})
    print("ok", ok)


def main() -> None:
    commands = {"correct": correct, "accuracy": accuracy, "speedup": speedup, "profile": profile}
    commands |= {"modes": modes, "extras": extras}
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=list(commands))
    parser.add_argument("--start-method", choices=["spawn", "fork", "forkserver"])
    parser.add_argument("--out", default="speedup")
    parser.add_argument("--n", type=int, default=BENCH_N)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    commands[args.command](args)


if __name__ == "__main__":
    main()
