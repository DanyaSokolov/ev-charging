"""One command that checks the implemented DPC items through the public API of the running stand.

    uv run --no-project --python 3.14 python experiments/dpc/check_all.py [--out check_all-spark.txt]

Fast functional checks (about a minute); the output is also saved to results/dpc/<--out>.
Measurements and failure experiments are the separate scripts lab1.py ... lab6.py. A check whose
service is not running (Ray, Spark, the stream, the coordinators) is reported as SKIP: the whole
stand does not fit into the memory of one laptop, so run the command once per started profile.
"""

import argparse
import time
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

from common import RESULTS, call, get, wait_final

RUN = uuid.uuid4().hex[:8]
STATION = "st-highway"
CHECKS: list[tuple[str, str, Callable[[], str]]] = []


class Skip(Exception):
    """The service of the item is not running."""


def check(item: str, title: str) -> Callable:
    def register(function: Callable[[], str]) -> Callable[[], str]:
        CHECKS.append((item, title, function))
        return function

    return register


def post_start(session_id: str, kw: int = 7, key: str | None = None) -> tuple[int, dict, dict]:
    body = {"session_id": session_id, "station_id": STATION, "kw": kw}
    status, reply, headers, _ = call("POST", "/v1/session-starts", body, {"Idempotency-Key": key} if key else None)
    return status, reply, headers


def compute(**body: object) -> dict:
    status, reply, _, _ = call("POST", "/v1/compute", {"a": 0, "b": 1, **body})
    assert status == 200, (status, reply)
    return reply["result"]


@check("О1.1", "запит приймається з 202 і доходить до кінцевого стану")
def accepted_request() -> str:
    status, body, headers = post_start(f"chk{RUN}")
    assert status == 202 and body["state"] == "queued" and headers.get("Location"), (status, body)
    final = wait_final([f"chk{RUN}"], timeout=120)[f"chk{RUN}"]
    assert final["state"] == "done", final
    return f"execution={final['execution']}"


@check("О1.2", "заповнена черга відповідає 429 з Retry-After, /health лишається швидким")
def full_queue() -> str:
    ids = [f"chkq{RUN}-{i}" for i in range(140)]
    with ThreadPoolExecutor(max_workers=70) as pool:
        replies = list(pool.map(post_start, ids))
        health = sorted(call("GET", "/health")[3] * 1000 for _ in range(40))
    refused = [headers for status, _, headers in replies if status == 429]
    accepted = [session_id for session_id, reply in zip(ids, replies, strict=True) if reply[0] == 202]
    assert refused and all("Retry-After" in headers for headers in refused), "no 429 or no Retry-After"
    assert len(wait_final(accepted, timeout=300)) == len(accepted), "an accepted request has no final state"
    return f"202: {len(accepted)}, 429: {len(refused)}, /health p95 {health[37]:.0f} мс"


@check("О1.4", "інваріант ресурсу st-highway")
def invariant() -> str:
    body = get(f"/v1/station-power/{STATION}")
    assert body["invariant_ok"], body
    return f"allocated {body['allocated_kw']} = sessions {body['sessions_kw']} <= {body['limit_kw']}"


@check("О1.5", "метрики черги й позначки часу")
def metrics_and_marks() -> str:
    body = get("/metrics")
    assert all(name in body for name in ("queue_length", "processing", "rejected", "domain_ms")), list(body)
    state = get(f"/v1/session-starts/chk{RUN}")
    assert state["timing"]["order_ok"] is True, state
    return f"order_violations={body['order_violations']}"


@check("О2.1", "інтеграл для 1, 2 і 4 процесів у межах допуску")
def integral() -> str:
    results = [compute(n=400_000, workers=workers) for workers in (1, 2, 4)]
    assert all(result["within_tolerance"] for result in results), results
    values = [result["value"] for result in results]
    return f"value {values[0]:.9f}, розбіжність між p: {max(values) - min(values):.1e}"


@check("О2.2", "порядок методів: відношення похибок за n і 2n")
def accuracy() -> str:
    ratios = {}
    for method in ("midpoint", "simpson"):
        errors = [compute(n=n, workers=1, method=method)["error"] for n in (200, 400)]
        ratios[method] = errors[0] / errors[1]
    assert 3.5 < ratios["midpoint"] < 4.5 and 14 < ratios["simpson"] < 18, ratios
    return f"середні прямокутники {ratios['midpoint']:.2f}, Сімпсон {ratios['simpson']:.2f}"


@check("О2.4", "спільна сума: lock і local відповідають еталону")
def shared_sum() -> str:
    ok = {mode: compute(n=200_000, workers=4, mode=mode)["within_tolerance"] for mode in ("none", "lock", "local")}
    assert ok["lock"] and ok["local"], ok
    return f"none у межах допуску: {ok['none']}"


@check("Д2.5", "гістограма однакова для 1 і 4 процесів")
def histogram() -> str:
    one = get("/v1/histogram?sessions=100000&workers=1")["histogram"]
    four = get("/v1/histogram?sessions=100000&workers=4")["histogram"]
    assert one == four
    return f"{len(one)} інтервалів"


@check("Д2.6", "скасування асинхронного розрахунку")
def cancellation() -> str:
    status, job, _, _ = call("POST", "/v1/compute", {"a": 0, "b": 1, "n": 300_000_000, "workers": 2, "async": True})
    assert status == 202, (status, job)
    time.sleep(1.5)
    call("DELETE", f"/v1/compute/{job['id']}")
    time.sleep(1.0)
    state = get(f"/v1/compute/{job['id']}")
    assert state["state"] == "cancelled" and state["active_parts"] == 0 and state["result"] is None, state
    return f"зупинено за {state['stopped_after_s']} с"


@check("О3.2", "обмеження незавершених задач Ray")
def in_flight() -> str:
    body = get("/metrics")
    if body["workers"] != 0:
        raise Skip("api працює з EXECUTION=local; дослід - lab3.py inflight")
    assert body["ray_in_flight_max"] <= 8, body
    return f"максимум одночасно {body['ray_in_flight_max']}, подано {body['ray_submitted']}"


@check("О3.3", "повторна доставка ефекту повертає збережене рішення")
def repeated_effect() -> str:
    effect = {"session_id": f"chke{RUN}", "station_id": STATION, "kw": 7}
    before = get(f"/v1/station-power/{STATION}")["allocated_kw"]
    first = call("POST", "/v1/effects/session-start", effect)[1]
    second = call("POST", "/v1/effects/session-start", effect)[1]
    after = get(f"/v1/station-power/{STATION}")
    assert not first["duplicate"] and second["duplicate"] and second["decision"] == first["decision"], (first, second)
    assert after["invariant_ok"] and after["allocated_kw"] - before >= 7
    return f"рішення {first['decision']}, друга доставка duplicate=true"


@check("Д3.3", "Idempotency-Key: той самий ідентифікатор, інше тіло - 409")
def idempotency_key() -> str:
    key = f"key-{RUN}"
    with ThreadPoolExecutor(max_workers=6) as pool:
        replies = list(pool.map(lambda _: post_start(f"chki{RUN}", key=key), range(6)))
    statuses = [status for status, _, _ in replies]
    assert set(statuses) <= {202, 409}, statuses
    assert {body["id"] for status, body, _ in replies if status == 202} == {f"chki{RUN}"}
    assert sum(1 for status, _, headers in replies if status == 202 and "Idempotent-Replayed" not in headers) == 1
    assert post_start(f"chki{RUN}", kw=8, key=key)[0] == 409
    wait_final([f"chki{RUN}"], timeout=120)
    return f"6 одночасних запитів: {sorted(statuses)}"


@check("О4.3", "звіт Spark дорівнює еталону")
def report() -> str:
    status, body, _, _ = call("POST", "/v1/reports/main/refresh", {"dataset": "small"})
    if status in (503, 404):
        raise Skip(body.get("title", ""))
    assert status in (202, 409), (status, body)
    for _ in range(180):
        state = get("/v1/reports/main?limit=0")["job"]["state"]
        if state not in ("running", "unknown"):
            break
        time.sleep(1)
    assert state == "done", state
    compared = get("/v1/reports/main/compare")
    assert compared["equal"], compared
    return f"{compared['report_groups']} груп, суми збігаються точно"


@check("О5.5", "панель потоку дорівнює пакетному розрахунку")
def panel() -> str:
    status, batch, _, _ = call("GET", "/v1/panel/batch")
    if status != 200:
        raise Skip(batch.get("title", ""))
    stream = get("/v1/panel")
    if not stream["windows"]:
        raise Skip("потокова задача ще не записала вікон")
    left = {(w["station_id"], w["window_start"]): (w["avg_kw"], w["minutes"]) for w in stream["windows"]}
    right = {(w["station_id"], w["window_start"]): (w["avg_kw"], w["minutes"]) for w in batch["windows"]}
    assert left == right, f"{len(left)} vs {len(right)} windows"
    return f"{len(left)} вікон"


@check("О6.1", "власник ролі й зареєстроване покоління")
def owner() -> str:
    body = get("/v1/coordinator")
    if body.get("owner") is None:
        raise Skip("координатори не запущені")
    assert body["registered"] and body["registered"]["generation"] == body["generation"], body
    return f"{body['owner']}, покоління {body['generation']}"


@check("О6.3", "історія: інваріант і відсутність записів старого покоління")
def history() -> str:
    body = get("/v1/history/check?station_id=st-balance")
    assert body["ok"], body
    return f"{body['accepted_writes']} прийнятих, {body['rejected_writes']} відхилених записів"


def run_check(function: Callable[[], str]) -> tuple[str, str]:
    try:
        return "PASS", function()
    except Skip as skip:
        return "SKIP", str(skip)
    except AssertionError as error:
        return "FAIL", str(error)[:160]
    except Exception as error:
        return "FAIL", f"{type(error).__name__}: {error}"[:160]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", default="check_all.txt")
    args = parser.parse_args()
    lines, counts = [], {"PASS": 0, "FAIL": 0, "SKIP": 0}
    for item, title, function in CHECKS:
        status, note = run_check(function)
        counts[status] += 1
        lines.append(f"{status:4}  {item:5} {title}{' - ' + note if note else ''}")
        print(lines[-1])
    lines.append(f"\n{counts['PASS']} PASS, {counts['FAIL']} FAIL, {counts['SKIP']} SKIP")
    print(lines[-1])
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / args.out).write_text("\n".join(lines) + "\n", encoding="utf-8")
    return 1 if counts["FAIL"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
