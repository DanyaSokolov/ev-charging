"""ЛР2: конкуренція та повторення запитів (О2.1-О2.3, Д2.3, Д2.4, Д2.5). О2.4 — lab2_client.py."""

import asyncio
import collections
import json
import time

import httpx

from common import (API, APP_A, APP_B, active_sessions, auth, charging_session, check, client, compose, idem,
                    is_problem, login, logs, new_key, note, reset_state, run, short, sql, sql_one, station_power,
                    title, wait_health)

ROUNDS = 3


async def race(requests: list[tuple[str, dict, dict]]) -> list[httpx.Response]:
    """Sends all requests at the same moment: the connections are opened first, then a barrier is released."""
    barrier = asyncio.Event()
    async with httpx.AsyncClient(timeout=30) as http:
        await asyncio.gather(*(http.get(f"{base}/health") for base in (APP_A, APP_B)))

        async def one(url: str, headers: dict, body: dict) -> httpx.Response:
            await barrier.wait()
            return await http.post(url, headers=headers, json=body)

        tasks = [asyncio.create_task(one(url, headers, body)) for url, headers, body in requests]
        await asyncio.sleep(0.05)
        barrier.set()
        return await asyncio.gather(*tasks)


def held_sessions(tokens: list[str]) -> list[str]:
    """Every driver takes its own free connector of st-peak at the same moment (30 kW each)."""
    requests = [
        (f"{(APP_A, APP_B)[index % 2]}/v1/sessions", idem(token), {"connector_id": f"c-peak-{index + 1:02d}", "kw": 30})
        for index, token in enumerate(tokens)
    ]
    replies = asyncio.run(race(requests))
    statuses = collections.Counter(r.status_code for r in replies)
    note(f"10 одночасних POST /v1/sessions на 10 різних постів: {dict(statuses)}; "
         f"потужність станції після цього: allocated_kw={station_power('st-peak')['allocated_kw']}")
    return [r.json()["id"] for r in replies if r.status_code == 201]


def start_all(tokens: list[str], sessions: list[str]) -> list[dict]:
    """Ten start commands at the same moment; returns the final states of the ten operations."""
    requests = [(f"{(APP_A, APP_B)[index % 2]}/v1/sessions/{session}/starts", idem(tokens[index]), {})
                for index, session in enumerate(sessions)]
    accepted = asyncio.run(race(requests))
    peak = 0
    done: list[dict] = []
    clients = [client(token=token) for token in tokens]
    pending = {index: reply.headers["location"] for index, reply in enumerate(accepted) if reply.status_code == 202}
    deadline = time.monotonic() + 240
    while pending and time.monotonic() < deadline:
        peak = max(peak, station_power("st-peak")["allocated_kw"])
        for index, location in list(pending.items()):
            body = clients[index].get(location).json()
            if body["status"] in ("succeeded", "failed"):
                done.append(body)
                del pending[index]
        time.sleep(0.5)
    note(f"найбільше значення allocated_kw під час запусків: {peak} кВт (ліміт 150)")
    check("під час запусків виділена потужність жодного разу не перевищила ліміт", peak <= 150 and not pending)
    return done


def main() -> None:
    reset_state()
    tokens = [login(f"peak{i:02d}", (APP_A, APP_B)[i % 2]) for i in range(1, 11)]
    token = login("driver1")
    other = login("driver2")
    http = client(token=token)

    title("О2.1, Д2.3. Дослід картки у спільному проєкті: 10 водіїв, 10 вільних постів, ліміт станції 150 кВт, "
          "сесії по 30 кВт. Web займає пости, потужність виділяє DPC за командою запуску")
    for round_no in range(1, ROUNDS + 1):
        reset_state()
        sessions = held_sessions(tokens)
        check(f"коло {round_no}: Web зайняв усі 10 постів і не зарезервував потужність",
              len(sessions) == 10 and active_sessions("st-peak") == (10, 10) and station_power("st-peak")["allocated_kw"] == 0)
        done = start_all(tokens, sessions)
        stages = collections.Counter(op["result"].get("stage", "started") for op in done)
        power = station_power("st-peak")
        charging = int(sql_one("SELECT count(*) FROM charge_session WHERE status = 'charging'"))
        note(f"коло {round_no}: підсумки операцій {dict(stages)}; DPC: allocated_kw={power['allocated_kw']}, "
             f"limit_kw={power['limit_kw']}, invariant_ok={power['invariant_ok']}; сесій у стані charging: {charging}")
        check(f"коло {round_no}: заряджаються не більше п'яти сесій, решті відмовлено",
              len(done) == 10 and charging == stages["started"] <= 5 and stages["power"] + stages["controller"] == 10 - charging)
        if stages["controller"] == 0:  # контролер нікому не відмовив: розподіл точний
            check(f"коло {round_no}: рівно 5 запусків прийнято і 5 відхилено через ліміт потужності",
                  stages == {"started": 5, "power": 5})
        check(f"коло {round_no}: виділена потужність дорівнює сумі потужностей сесій, що заряджаються, і не більша за ліміт",
              power["allocated_kw"] == 30 * charging <= 150 and power["invariant_ok"])
        check(f"коло {round_no}: відхилені сесії завершено, їхні пости вільні",
              active_sessions("st-peak") == (charging, charging))
    double = sql_one("SELECT count(*) FROM (SELECT connector_id FROM charge_session WHERE status IN ('held','charging') "
                     "GROUP BY connector_id HAVING count(*) > 1) AS d")
    check("жоден пост не має двох активних сесій", double == "0")

    title("О2.1. Гонка за один пост: 20 запитів двох водіїв на c-one через обидва екземпляри")
    reset_state()
    requests = [(f"{(APP_A, APP_B)[i % 2]}/v1/sessions", idem((token, other)[i % 2]), {"connector_id": "c-one", "kw": 22})
                for i in range(20)]
    replies = asyncio.run(race(requests))
    statuses = collections.Counter(r.status_code for r in replies)
    note(f"статуси: {dict(statuses)}; активних сесій і зайнятих постів на st-one: {active_sessions('st-one')}")
    check("одна сесія, решта 409", statuses == {201: 1, 409: 19} and active_sessions("st-one") == (1, 1))

    title("О2.2. Механізм ідемпотентності")
    reset_state()
    body = {"connector_id": "c-night-1", "kw": 30}
    reply = http.post("/v1/sessions", json=body, headers=auth(token))
    note(f"без Idempotency-Key: {short(reply)}")
    check("немає ключа -> 400", reply.status_code == 400 and is_problem(reply))

    key = new_key()
    first = httpx.post(f"{APP_A}/v1/sessions", json=body, headers=idem(token, key))
    again = httpx.post(f"{APP_B}/v1/sessions", content=b'{ "kw":30,   "connector_id":"c-night-1" }',
                       headers={**idem(token, key), "Content-Type": "application/json"})
    note(f"перший запит ({first.headers['x-instance']}): {first.status_code} id={first.json()['id']}")
    note(f"повтор ({again.headers['x-instance']}, інший порядок полів і пробіли): {again.status_code} "
         f"id={again.json()['id']} Idempotency-Replayed={again.headers.get('idempotency-replayed')}")
    check("повтор із тим самим тілом -> та сама відповідь", first.status_code == again.status_code == 201
          and first.json() == again.json() and again.headers.get("location") == first.headers.get("location"))
    check("повтор позначено як відтворений і він прийшов з іншого екземпляра",
          again.headers.get("idempotency-replayed") == "true" and first.headers["x-instance"] != again.headers["x-instance"])
    check("предметна зміна одна: одна сесія, один зайнятий пост", active_sessions("st-night") == (1, 1))
    record = sql(f"""SELECT user_id, operation, state, response_status, length(fingerprint),
                            expires_at > now() + interval '23 hours' FROM idempotency_key WHERE key = '{key}'""")
    note(f"запис ключа: {record}")
    check("збережено користувача, операцію, відбиток, стан, відповідь і строк",
          record == [["u-driver1", "sessions.create", "succeeded", "201", "64", "t"]])

    reply = http.post("/v1/sessions", json={"connector_id": "c-night-2", "kw": 30}, headers=idem(token, key))
    note(f"той самий ключ, інше тіло: {short(reply)}")
    check("той самий ключ з іншим тілом -> 422", reply.status_code == 422 and is_problem(reply)
          and reply.json()["type"].endswith("idempotency-key-reused"))
    reply = httpx.post(f"{API}/v1/sessions", json=body, headers=idem(other, key))
    check("ключ належить користувачу: той самий ключ іншого водія — окремий запит (409: пост зайнятий)",
          reply.status_code == 409 and reply.json()["type"].endswith("connector-unavailable"), short(reply))

    key = new_key()
    rejected = http.post("/v1/sessions", json=body, headers=idem(token, key))
    http.post(f"/v1/sessions/{first.json()['id']}/cancel")  # пост звільнився
    replay = http.post("/v1/sessions", json=body, headers=idem(token, key))
    check("збережена відмова 409 теж повторюється без нового виконання",
          rejected.status_code == replay.status_code == 409 and replay.headers.get("idempotency-replayed") == "true"
          and active_sessions("st-night") == (0, 0), f"{rejected.status_code} -> {replay.status_code}")

    key = new_key()
    requests = [(f"{(APP_A, APP_B)[i % 2]}/v1/sessions", idem(token, key), {"connector_id": "c-night-2", "kw": 30})
                for i in range(30)]
    replies = asyncio.run(race(requests))
    statuses = collections.Counter(r.status_code for r in replies)
    created_ids = {r.json()["id"] for r in replies if r.status_code == 201}
    in_progress = [r for r in replies if r.status_code == 409]
    note(f"30 одночасних запитів з одним ключем: {dict(statuses)}; різних id у відповідях 201: {len(created_ids)}")
    check("одночасні запити з одним ключем: одна сесія, 201 — та сама відповідь, 409 — «ключ ще обробляється»",
          set(statuses) <= {201, 409} and len(created_ids) == 1 and active_sessions("st-night") == (1, 1)
          and all(r.json()["type"].endswith("idempotency-key-in-progress") and r.headers.get("retry-after") for r in in_progress))

    title("О2.2. Прострочені ключі прибираються порціями")
    sql("""INSERT INTO idempotency_key (user_id, operation, key, fingerprint, state, response_status, response_body, expires_at)
           SELECT 'u-driver2', 'sessions.create', 'expired-' || i, 'x', 'succeeded', 201, '{}', now() - interval '1 hour'
           FROM generate_series(1, 1200) AS i""")
    counts = []
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        left = int(sql_one("SELECT count(*) FROM idempotency_key WHERE expires_at <= now()"))
        if not counts or counts[-1] != left:
            counts.append(left)
        if left == 0:
            break
        time.sleep(0.5)
    note(f"кількість прострочених ключів у часі: {counts}")
    batches = [row["keys_deleted"] for row in logs("app-a", "app-b", since="1m")
               if row.get("event") == "housekeeping" and row.get("keys_deleted")]
    note(f"порції видалення в журналі (CLEANUP_BATCH=500): {batches}")
    check("прострочені ключі видалено порціями не більше 500", counts[-1] == 0 and batches and max(batches) <= 500
          and sum(batches) >= 1200)
    check("чинні ключі не зачеплено", int(sql_one("SELECT count(*) FROM idempotency_key")) >= 3)

    title("О2.3. Керована відмова after_commit_before_response і повтор через інший екземпляр")
    reset_state()
    key = new_key()
    body = {"connector_id": "c-night-1", "kw": 30}
    compose("exec", "-T", "app-a", "touch", "/faults/after_commit_before_response")
    try:
        lost = httpx.post(f"{APP_A}/v1/sessions", json=body, headers=idem(token, key), timeout=10)
        outcome = f"HTTP {lost.status_code}"
    except httpx.HTTPError as exc:
        outcome = f"відповіді немає ({type(exc).__name__})"
    note(f"запит до app-a з увімкненою відмовою: {outcome}")
    check("клієнт не отримав відповіді", outcome.startswith("відповіді немає"))
    hit = [row for row in logs("app-a", since="1m") if row.get("event") == "fault.hit"]
    note(f"журнал app-a: {hit[-1] if hit else None}")
    check("у журналі є fault.hit у названому місці", bool(hit) and hit[-1]["place"] == "after_commit_before_response")
    check("транзакцію зафіксовано до аварії: сесія в базі є", active_sessions("st-night") == (1, 1))
    retry = httpx.post(f"{APP_B}/v1/sessions", json=body, headers=idem(token, key))
    note(f"повтор із тим самим ключем через {retry.headers['x-instance']}: {retry.status_code} id={retry.json().get('id')} "
         f"Idempotency-Replayed={retry.headers.get('idempotency-replayed')}")
    saved = sql_one(f"SELECT response_body->>'id' FROM idempotency_key WHERE key = '{key}'")
    check("повтор повертає збережений результат", retry.status_code == 201 and retry.json()["id"] == saved
          and retry.headers.get("idempotency-replayed") == "true")
    check("предметна зміна виконана один раз", active_sessions("st-night") == (1, 1)
          and sql_one("SELECT count(*) FROM charge_session") == "1")
    wait_health(APP_A)
    check("прапорець відмови одноразовий: app-a перезапустився й працює",
          httpx.post(f"{APP_A}/v1/sessions", json={"connector_id": "c-night-2", "kw": 30}, headers=idem(token)).status_code == 201)

    title("Д2.4. Умовна зміна PATCH /v1/sessions/{id} з If-Match")
    session = retry.json()
    path = f"/v1/sessions/{session['id']}"
    etag = http.get(path).headers["etag"]
    reply = http.patch(path, json={"target_percent": 80})
    check("без If-Match -> 428", reply.status_code == 428 and is_problem(reply), short(reply))
    reply = http.patch(path, json={"target_percent": 80}, headers={"If-Match": etag})
    check("поточний ETag -> 200, версія зросла", reply.status_code == 200 and reply.json()["target_percent"] == 80
          and reply.json()["version"] == session["version"] + 1 and reply.headers["etag"] != etag,
          f"ETag {etag} -> {reply.headers.get('etag')}")
    reply = http.patch(path, json={"target_percent": 90}, headers={"If-Match": etag})
    check("застарілий ETag -> 412, значення не змінено", reply.status_code == 412 and is_problem(reply)
          and http.get(path).json()["target_percent"] == 80, short(reply))
    fresh = http.get(path).headers["etag"]

    async def two_writers() -> list[httpx.Response]:
        async with httpx.AsyncClient(timeout=30, headers={**auth(token), "If-Match": fresh}) as pair:
            return await asyncio.gather(pair.patch(f"{APP_A}{path}", json={"target_percent": 60}),
                                        pair.patch(f"{APP_B}{path}", json={"target_percent": 70}))

    statuses = sorted(r.status_code for r in asyncio.run(two_writers()))
    check("дві одночасні зміни з одним ETag: одна 200, друга 412 (перевірка версії й запис — одна інструкція)",
          statuses == [200, 412], str(statuses))

    title("Д2.5. Повторна зупинка не звільняє ресурс удруге")
    first_cancel = http.post(f"{path}/cancel")
    second_cancel = http.post(f"{path}/cancel")
    note(f"утримувана сесія: відповіді {first_cancel.status_code}/{second_cancel.status_code}, "
         f"стан {second_cancel.json()['status']}; активних сесій і зайнятих постів: {active_sessions('st-night')}")
    check("обидві відповіді 200 з тим самим зафіксованим станом",
          first_cancel.status_code == second_cancel.status_code == 200 and first_cancel.json() == second_cancel.json()
          and second_cancel.json()["status"] == "cancelled")
    check("пост звільнено один раз: лишилась одна активна сесія (c-night-2)", active_sessions("st-night") == (1, 1))

    reset_state()
    keep = charging_session(http, token, {"connector_id": "c-night-1", "kw": 30})
    target = charging_session(http, token, {"connector_id": "c-night-3", "kw": 100})
    before = station_power("st-night")
    note(f"дві сесії заряджаються (30 і 100 кВт): DPC allocated_kw={before['allocated_kw']}")

    async def many_stops() -> list[int]:
        async with httpx.AsyncClient(timeout=30, headers=auth(token)) as pair:
            replies = await asyncio.gather(*(pair.post(f"{(APP_A, APP_B)[i % 2]}/v1/sessions/{target['id']}/cancel")
                                             for i in range(10)))
        return [r.status_code for r in replies]

    statuses = asyncio.run(many_stops())
    after = station_power("st-night")
    note(f"10 одночасних зупинок сесії на 100 кВт: статуси {sorted(set(statuses))}; allocated_kw {before['allocated_kw']} -> "
         f"{after['allocated_kw']}, invariant_ok={after['invariant_ok']}")
    check("10 одночасних зупинок однієї сесії: усі 200, потужність повернуто рівно один раз (130 -> 30)",
          set(statuses) == {200} and before["allocated_kw"] == 130 and after["allocated_kw"] == 30 and after["invariant_ok"]
          and active_sessions("st-night") == (1, 1))
    again = http.post(f"/v1/sessions/{target['id']}/cancel")
    check("ще одна зупинка завершеної сесії нічого не змінює", again.status_code == 200 and again.json()["status"] == "finished"
          and station_power("st-night")["allocated_kw"] == 30)
    http.post(f"/v1/sessions/{keep['id']}/cancel")
    check("після зупинки другої сесії потужність станції вільна", station_power("st-night")["allocated_kw"] == 0)


if __name__ == "__main__":
    run(main)
