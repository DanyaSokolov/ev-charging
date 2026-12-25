"""ЛР4: довгі операції, події й зовнішня система (О4.1-О4.4, Д4.1, Д4.3)."""

import json
import time
import uuid

import httpx

from common import (APP_A, APP_B, DPC, DPC_TOKEN, SIM, charging_session, check, client, compose, idem, login, logs,
                    new_key, note, poll_operation, reset_state, run, short, sql, sql_one, station_power, title, wait_for)


def effects(key: str) -> dict:
    return httpx.get(f"{SIM}/effects", params={"key": key}).json()["effects"][key]


def power_request(session_id: str) -> dict:
    """The decision of the DPC part about the start of this session (its request id is the session id)."""
    reply = httpx.get(f"{DPC}/v1/session-starts/{session_id}", headers={"Authorization": f"Bearer {DPC_TOKEN}"}, timeout=15)
    return reply.json() if reply.status_code == 200 else {"state": f"HTTP {reply.status_code}"}


def notifications_for(operation_id: str) -> list[list[str]]:
    return sql(f"SELECT kind, position FROM notification WHERE payload->>'operation_id' = '{operation_id}'")


def new_session(http: httpx.Client, token: str) -> dict:
    reply = http.post("/v1/sessions", json={"station_id": "st-demo", "kw": 11}, headers=idem(token))
    reply.raise_for_status()
    return reply.json()


def start(http: httpx.Client, token: str, session_id: str, key: str | None = None, **extra) -> httpx.Response:
    return http.post(f"/v1/sessions/{session_id}/starts", headers={**idem(token, key), **extra})


def main() -> None:
    reset_state()
    httpx.post(f"{SIM}/admin/reset")
    driver1, driver2 = login("driver1"), login("driver2")
    http, stranger = client(token=driver1), client(token=driver2)

    title("О4.1. Асинхронна операція: POST /v1/sessions/{id}/starts -> 202")
    session = new_session(http, driver1)
    key = new_key()
    trace = uuid.uuid4().hex
    accepted = start(http, driver1, session["id"], key, traceparent=f"00-{trace}-00f067aa0ba902b7-01")
    operation = accepted.json()
    note(f"{accepted.status_code}; Location={accepted.headers.get('location')}; Retry-After={accepted.headers.get('retry-after')}")
    note(f"тіло: {accepted.text}")
    check("202, Location: /v1/operations/{op}, Retry-After", accepted.status_code == 202
          and accepted.headers.get("location") == f"/v1/operations/{operation['id']}" and accepted.headers.get("retry-after") == "2")
    check("операція створена у стані pending, версія 1", operation["status"] == "pending" and operation["version"] == 1)
    repeat = httpx.post(f"{APP_B}/v1/sessions/{session['id']}/starts", headers=idem(driver1, key))
    again = httpx.post(f"{APP_A}/v1/sessions/{session['id']}/starts", headers=idem(driver1, key))
    check("повтор із тим самим ключем (через обидва екземпляри) повертає ту саму операцію",
          repeat.status_code == again.status_code == 202 and repeat.json()["id"] == again.json()["id"] == operation["id"]
          and sql_one(f"SELECT count(*) FROM operation WHERE session_id = '{session['id']}'") == "1")
    second = start(http, driver1, session["id"])
    check("інший ключ, поки запуск триває -> 409, другої операції немає", second.status_code == 409
          and second.json()["type"].endswith("start-in-progress"), short(second))
    foreign = stranger.get(accepted.headers["location"])
    absent = stranger.get("/v1/operations/00000000-0000-0000-0000-000000000000")
    check("стан операції доступний лише власнику: чужа й відсутня -> 404",
          foreign.status_code == absent.status_code == 404 and foreign.json()["title"] == absent.json()["title"])
    check("без ключа -> 400", http.post(f"/v1/sessions/{session['id']}/starts").status_code == 400)

    final, seen = poll_operation(http, accepted.headers["location"])
    note(f"стани, які бачив клієнт під час опитування: {' -> '.join(seen)}; результат: {final['result']}")
    check("операція дійшла до кінцевого стану, версія зростала", final["status"] in ("succeeded", "failed") and final["version"] >= 3)
    check("кінцева відповідь без Retry-After", "retry-after" not in http.get(accepted.headers["location"]).headers)

    title("О4.2. Таблиця вихідних подій і публікатор (Д4.1: конверт CloudEvents 1.0)")
    wait_for(lambda: sql_one("SELECT count(*) FROM outbox WHERE published_at IS NULL") == "0", what="публікацію подій")
    rows = sql(f"""SELECT type, topic, msg_key, entity_id, entity_version, published_at IS NOT NULL, id
                   FROM outbox WHERE entity_id = '{session['id']}' ORDER BY seq""")
    for row in rows:
        note(" | ".join(row))
    types = [row[0].removeprefix("ua.nure.evcharging.") for row in rows]
    check("події сесії записані в таблицю вихідних подій і опубліковані",
          types[:2] == ["session.created.v1", "charging.requested.v1"] and all(row[5] == "t" for row in rows), str(types))
    check("ключ повідомлення — ідентифікатор сутності", all(row[2] == session["id"] for row in rows))
    requested = sql(f"SELECT payload::text, headers::text FROM outbox WHERE entity_id = '{session['id']}' AND type LIKE '%charging.requested%'")[0]
    envelope = json.loads(requested[0])
    note(f"конверт події: {json.dumps(envelope, ensure_ascii=False)}")
    check("подія має стабільний id, тип, ідентифікатор і версію сутності та час (CloudEvents 1.0)",
          envelope["specversion"] == "1.0" and uuid.UUID(envelope["id"]) and envelope["subject"] == session["id"]
          and isinstance(envelope["entityversion"], int) and "time" in envelope and envelope["source"]
          and envelope["data"]["operation_id"] == operation["id"])
    kafka = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "kafka:9092",
                    "--topic", "domain-events", "--from-beginning", "--timeout-ms", "6000", "--property", "print.key=true",
                    "--property", "print.headers=true", check_rc=False, timeout=60)
    in_kafka = [line for line in kafka.splitlines() if envelope["id"] in line]
    note(f"повідомлення в Kafka (тема domain-events): {in_kafka[0][:330] if in_kafka else None}…")
    check("у брокері подія має той самий id і ключ сутності", len(in_kafka) == 1 and f"\t{session['id']}\t" in in_kafka[0])
    sent = [row for row in logs("app-a", "app-b", since="5m") if row.get("event") == "outbox.sent"]
    check("запит не надсилає подію в брокер: outbox.sent пише лише publisher", sent == []
          and any(row.get("event") == "outbox.sent" for row in logs("publisher", since="5m")))

    title("Д4.3. Наскрізна траса однієї операції: HTTP -> брокер -> обробник -> DPC -> симулятор")
    time.sleep(1)
    hops = [(row["instance"], row["event"]) for row in logs("app-a", "app-b", "publisher", "worker", "api", since="5m")
            if row.get("trace_id") == trace]
    note(f"рядки журналу з trace_id={trace}: {hops}")
    check("той самий trace_id є в журналах Web API, публікатора, обробника й DPC API",
          {name for name, _ in hops} >= {"publisher", "worker", "api"} and any(name.startswith("app-") for name, _ in hops))

    title("О4.3. Обробник: успіх, відхилення за предметним правилом, тимчасова недоступність")
    outcomes: dict[str, tuple[dict, dict]] = {final["status"]: (session, final)}
    rounds = 0
    while len(outcomes) < 2 and rounds < 6:
        rounds += 1
        batch = []
        for _ in range(8):
            item = new_session(http, driver1)
            batch.append((item, start(http, driver1, item["id"]).headers["location"]))
        for item, location in batch:
            done, _ = poll_operation(http, location, timeout=240)
            outcomes.setdefault(done["status"], (item, done))
    stats = sql("SELECT status, count(*) FROM operation GROUP BY status ORDER BY status")
    note(f"операції за станами: {stats}")
    check("у досліді трапилися і успішна, і відхилена операція", set(outcomes) == {"succeeded", "failed"}, str(stats))

    ok_session, ok = outcomes["succeeded"]
    state = sql(f"SELECT status, started_at IS NOT NULL FROM charge_session WHERE id = '{ok_session['id']}'")
    note(f"успішна: операція {ok['id']} результат {ok['result']}; сесія {state}; ефекти симулятора {effects(ok['id'])}; "
         f"сповіщення {notifications_for(ok['id'])}")
    check("успіх: сесія charging, один зовнішній ефект за ключем операції, одне сповіщення",
          state == [["charging", "t"]] and effects(ok["id"])["effects"] == 1
          and [n[0] for n in notifications_for(ok["id"])] == ["charging.started"])
    granted = power_request(ok_session["id"])
    note(f"рішення DPC для цієї сесії: {granted}")
    check("спільний сценарій: потужність для сесії виділив DPC (запит із ключем session_id у стані done)",
          granted["state"] == "done")

    bad_session, bad = outcomes["failed"]
    state = sql(f"SELECT status, started_at IS NULL FROM charge_session WHERE id = '{bad_session['id']}'")
    note(f"відхилена: операція {bad['id']} результат {bad['result']}; сесія {state}; ефекти симулятора {effects(bad['id'])}; "
         f"сповіщення {notifications_for(bad['id'])}")
    check("відхилення контролером: операція failed з причиною, сесію завершено (cancelled), зовнішнього ефекту немає, "
          "сповіщення одне", bad["result"]["reason"] == "пост не відповідає" and state == [["cancelled", "t"]]
          and effects(bad["id"])["effects"] == 0 and [n[0] for n in notifications_for(bad["id"])] == ["charging.rejected"])
    check("відхилення контролером: виділену DPC потужність повернуто, пост вільний",
          bad["result"].get("power_released") is True
          and sql_one(f"SELECT released_at IS NOT NULL FROM session_effect WHERE session_id = '{bad_session['id']}'") == "t"
          and sql_one(f"SELECT status FROM connector WHERE id = '{bad_session['connector_id']}'") == "available")
    marks = sql_one(f"""SELECT count(*) FROM processed_message p JOIN outbox o ON o.id = p.event_id
                        WHERE p.handler = 'worker' AND o.payload->'data'->>'operation_id' IN ('{ok['id']}', '{bad['id']}')""")
    check("позначка «обробник — подія» записана для кожної обробленої події", marks == "2")
    retry = start(http, driver1, bad_session["id"])
    check("відхилений запуск остаточний для сесії: повторна команда -> 409, водій починає нову сесію",
          retry.status_code == 409 and retry.json()["type"].endswith("session-not-startable"), short(retry))
    demo = station_power("st-demo")
    charging = sql_one("SELECT coalesce(sum(kw), 0) FROM charge_session cs JOIN connector c ON c.id = cs.connector_id "
                       "WHERE c.station_id = 'st-demo' AND cs.status = 'charging'")
    note(f"DPC, станція st-demo: {demo}; сума kw сесій у стані charging: {charging}")
    check("потужність, яку показує DPC, дорівнює сумі потужностей сесій, що заряджаються",
          demo["allocated_kw"] == int(charging) and demo["invariant_ok"])

    title("О4.3. Спільний сценарій: DPC відмовляє через ліміт потужності станції (st-night, 300 кВт)")
    for connector in ("c-night-1", "c-night-2"):
        charging_session(http, driver1, {"connector_id": connector, "kw": 150})
    third = http.post("/v1/sessions", json={"connector_id": "c-night-3", "kw": 150}, headers=idem(driver1)).json()
    refused, _ = poll_operation(http, start(http, driver1, third["id"]).headers["location"], timeout=240)
    state = sql(f"SELECT cs.status, c.status FROM charge_session cs JOIN connector c ON c.id = cs.connector_id "
                f"WHERE cs.id = '{third['id']}'")
    night = station_power("st-night")
    note(f"третя сесія 150 кВт: операція {refused['status']} {refused['result']}; рішення DPC: {power_request(third['id'])}; "
         f"сесія і пост: {state}; станція: {night}")
    check("операція failed на кроці power, контролер не викликався, сесію завершено, пост вільний",
          refused["status"] == "failed" and refused["result"]["stage"] == "power" and effects(refused["id"])["effects"] == 0
          and state == [["cancelled", "available"]] and power_request(third["id"])["state"] == "rejected")
    check("ліміт станції не перевищено: виділено рівно 300 кВт", night["allocated_kw"] == 300 and night["invariant_ok"])

    httpx.post(f"{SIM}/admin/unavailable", params={"seconds": 9})
    item = new_session(http, driver1)
    accepted = start(http, driver1, item["id"])
    time.sleep(5)
    middle = http.get(accepted.headers["location"]).json()
    note(f"симулятор недоступний 9 с; через 5 с операція: {middle['status']}")
    done, _ = poll_operation(http, accepted.headers["location"], timeout=240)
    waits = [row for row in logs("worker", since="2m") if row.get("event") == "external.temporary_failure"
             and row.get("key") == done["id"]]
    note(f"спроби обробника під час недоступності: {[(w['attempt'], w['reason'], w['pause_s']) for w in waits]}")
    check("тимчасова недоступність не є остаточним результатом: операція лишалась running, потім завершилась",
          middle["status"] == "running" and done["status"] in ("succeeded", "failed") and len(waits) >= 2
          and effects(done["id"])["effects"] <= 1)

    title("О4.4. Керована відмова publisher_before_send")
    item = new_session(http, driver1)
    wait_for(lambda: sql_one("SELECT count(*) FROM outbox WHERE published_at IS NULL") == "0", what="порожню чергу подій")
    compose("exec", "-T", "app-a", "touch", "/faults/publisher_before_send")
    accepted = start(http, driver1, item["id"])
    event_id = sql_one(f"SELECT id FROM outbox WHERE payload->'data'->>'operation_id' = '{accepted.json()['id']}'")
    hit = wait_for(lambda: [row for row in logs("publisher", since="1m") if row.get("event") == "fault.hit"], what="fault.hit")
    note(f"журнал publisher: {hit[-1]}")
    done, _ = poll_operation(http, accepted.headers["location"], timeout=240)
    row = sql(f"SELECT count(*), bool_and(published_at IS NOT NULL) FROM outbox WHERE id = '{event_id}'")
    restarts = [r["event"] for r in logs("publisher", since="2m") if r.get("event") in ("fault.hit", "process.started", "publisher.connected")]
    note(f"після перезапуску: події publisher {restarts[-3:]}; рядок outbox {row}; операція {done['status']}")
    journal = logs("publisher", since="2m")
    sends = [r["time"] for r in journal if r.get("event") == "outbox.sent" and r.get("event_id") == event_id]
    note(f"fault.hit о {hit[-1]['time']}; outbox.sent для події {event_id}: {sends}")
    check("до аварії подію не надіслано; після перезапуску її надіслано один раз, уже після fault.hit",
          len(sends) == 1 and sends[0] > hit[-1]["time"])
    check("подія збереглась у таблиці, опублікована після перезапуску з тим самим id і оброблена",
          row == [["1", "t"]] and done["status"] in ("succeeded", "failed"))
    check("ефект один, сповіщення одне", effects(done["id"])["effects"] == (1 if done["status"] == "succeeded" else 0)
          and len(notifications_for(done["id"])) == 1)

    title("О4.4. Керована відмова after_external_before_commit")
    for attempt in range(1, 5):
        item = new_session(http, driver1)
        compose("exec", "-T", "app-a", "touch", "/faults/after_external_before_commit")
        accepted = start(http, driver1, item["id"])
        op = accepted.json()["id"]
        hit = wait_for(lambda: [row for row in logs("worker", since="1m") if row.get("event") == "fault.hit"], timeout=120, what="fault.hit")
        after_crash = sql(f"SELECT status FROM operation WHERE id = '{op}'")
        note(f"спроба {attempt}: журнал worker: {hit[-1]}; операція після аварії: {after_crash}; ефекти симулятора: {effects(op)}")
        done, _ = poll_operation(http, accepted.headers["location"], timeout=240)
        sim_log = [json.loads(line) for line in compose("logs", "--no-color", "--no-log-prefix", "--since", "3m", "external-sim").splitlines()
                   if line.startswith("{") and op in line]
        note(f"журнал симулятора за ключем операції: {[(r['event'], r.get('status')) for r in sim_log]}")
        check(f"спроба {attempt}: після аварії результат не був зафіксований (операція running)", after_crash == [["running"]])
        check(f"спроба {attempt}: повторний виклик симулятора з тим самим ключем повернув збережений результат",
              [r["event"] for r in sim_log if r["event"] != "temporary_error"] == ["final", "repeat"])  # a random 503 may precede
        if done["status"] == "succeeded":
            check("успішна операція: один зовнішній ефект за GET /effects і одне сповіщення",
                  effects(op)["effects"] == 1 and len(effects(op)["ids"]) == 1
                  and [n[0] for n in notifications_for(op)] == ["charging.started"]
                  and sql_one(f"SELECT status FROM charge_session WHERE id = '{item['id']}'") == "charging")
            break
        check("відхилена операція: успішного ефекту немає, кінцевий стан узгоджений",
              effects(op)["effects"] == 0 and [n[0] for n in notifications_for(op)] == ["charging.rejected"]
              and sql_one(f"SELECT status FROM charge_session WHERE id = '{item['id']}'") == "cancelled")
    total = httpx.get(f"{SIM}/effects").json()
    succeeded = int(sql_one("SELECT count(*) FROM operation WHERE status = 'succeeded'"))
    note(f"усього за дослід: ефектів у симуляторі {total['total_effects']}, успішних операцій {succeeded}, "
         f"ключів із дублями {total['keys_with_duplicates']}")
    check("на кожен ключ не більше одного ефекту; ефектів стільки ж, скільки успішних операцій",
          total["keys_with_duplicates"] == [] and total["total_effects"] == succeeded)
    dup = sql_one("SELECT count(*) FROM (SELECT payload->>'operation_id' FROM notification GROUP BY 1 HAVING count(*) > 1) d")
    check("жодна операція не має двох сповіщень", dup == "0")
    check("незавершених операцій і неопублікованих подій не лишилось",
          sql_one("SELECT count(*) FROM operation WHERE status IN ('pending','running')") == "0"
          and wait_for(lambda: sql_one("SELECT count(*) FROM outbox WHERE published_at IS NULL") == "0", what="публікацію"))


if __name__ == "__main__":
    run(main)
