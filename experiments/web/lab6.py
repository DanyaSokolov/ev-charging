"""ЛР6: зміна системи та поступове оновлення (О6.1-О6.4).

Потрібні образи ev-charging-joint:v1 (попередня версія, єдина ціна) та ev-charging-joint:v2 (тариф за
годинами доби) — як їх зібрати, описано в README, розділ 5. Дослід починає з версії 1 і
закінчує версією 2 з вимкненим прапорцем (початковий стан стенда).
"""

import collections
import csv
import json
import shutil
import subprocess
import tempfile
import threading
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from decimal import ROUND_HALF_UP, Decimal
from zoneinfo import ZoneInfo

import httpx

from common import (API, APP_A, APP_B, ENV, ROOT, SIM, auth, check, client, compose, idem, login, logs, note,
                    poll_operation, reset_state, run, short, sql, sql_one, title, wait_for, wait_health)
from compat import replay
from lab5 import Feed, charging_session

V1, V2 = {"APP_TAG": "v1"}, {"APP_TAG": "v2"}
BACKEND = ("app-a", "app-b", "worker")


def versions() -> dict[str, str]:
    return {name: httpx.get(f"{base}/health").json()["version"] for name, base in (("app-a", APP_A), ("app-b", APP_B))}


def deploy(env: dict[str, str], *services: str) -> None:
    compose("up", "-d", "--no-deps", "--no-build", "--force-recreate", *services, env=env)
    for base in (APP_A, APP_B):
        wait_for(lambda: _ready(base), timeout=90, what=f"{base}/ready")
    # Both instances were replaced AT ONCE here (preparing the stand, not a rolling update), so
    # nginx may still hold the old addresses for a moment: wait for ten good answers in a row.
    good = 0
    while good < 10:
        good = good + 1 if _ready(API) else 0
        time.sleep(0.3)


def _ready(base: str) -> bool:
    try:
        return httpx.get(f"{base}/ready", timeout=2).status_code == 200
    except httpx.HTTPError:
        return False


def shell(*command: str, env: dict[str, str] | None = None) -> str:
    done = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, env={**ENV, **(env or {})}, timeout=600)
    if done.returncode != 0:
        raise RuntimeError(f"{' '.join(command)}: {done.stdout}{done.stderr}")
    return done.stdout


def finish_session(http: httpx.Client, token: str, connector: str | None = None, backdate: str | None = None) -> dict:
    """Creates a session, starts charging, optionally moves started_at back (test data) and stops it."""
    body = {"connector_id": connector, "kw": 30} if connector else {"station_id": "st-demo", "kw": 30}
    for _ in range(6):
        session = http.post("/v1/sessions", json=body, headers=idem(token)).json()
        accepted = http.post(f"/v1/sessions/{session['id']}/starts", headers=idem(token))
        if poll_operation(http, accepted.headers["location"], timeout=240)[0]["status"] == "succeeded":
            break
        http.post(f"/v1/sessions/{session['id']}/cancel")
    else:
        raise RuntimeError("the simulator rejected six starts in a row")
    if backdate:
        sql(f"UPDATE charge_session SET started_at = {backdate} WHERE id = '{session['id']}'")
    time.sleep(1.2)
    reply = http.post(f"/v1/sessions/{session['id']}/cancel")
    reply.raise_for_status()
    return reply.json()


def event_of(session_id: str) -> dict:
    wait_for(lambda: sql_one(f"SELECT count(*) FROM outbox WHERE entity_id = '{session_id}' AND type LIKE '%charging.finished%'") == "1",
             what="подію charging.finished")
    return json.loads(sql_one(f"SELECT payload::text FROM outbox WHERE entity_id = '{session_id}' AND type LIKE '%charging.finished%'"))


def finished_notification(session_id: str) -> dict:
    wait_for(lambda: sql_one(f"SELECT count(*) FROM notification WHERE kind = 'session.finished' AND payload->>'session_id' = '{session_id}'") == "1",
             what="сповіщення session.finished")
    return json.loads(sql_one(f"SELECT payload::text FROM notification WHERE kind = 'session.finished' AND payload->>'session_id' = '{session_id}'"))


def publish_fixture(event_type: str, extra: dict | None = None) -> str:
    """Puts a saved event into the outbox, as its publisher version would; returns the event id."""
    event = json.loads((ROOT / "docs" / "events" / "charging.finished.v1.json").read_text(encoding="utf-8"))
    event["id"] = str(uuid.uuid4())
    event["type"] = event_type
    event["subject"] = event["data"]["session_id"] = f"fixture-{event['id'][:8]}"
    event["data"].update(extra or {})
    payload = json.dumps(event, ensure_ascii=False).replace("'", "''")
    sql(f"""INSERT INTO outbox (id, topic, msg_key, type, entity_id, entity_version, payload)
            VALUES ('{event['id']}', 'domain-events', '{event['subject']}', '{event_type}', '{event['subject']}', 3, '{payload}')""")
    return event["id"]


class Load:
    """The kit load tool in the background plus a sampler of the versions that answer through nginx."""

    OUT = ROOT / "results" / "web" / "lab6-load"

    def __init__(self, seconds: int, tokens: list[str]) -> None:
        shutil.rmtree(self.OUT, ignore_errors=True)  # the tool refuses to overwrite earlier results
        self.tokens = Path(tempfile.mkdtemp()) / "tokens.txt"
        self.tokens.write_text("\n".join(tokens), encoding="utf-8")
        self.versions: collections.Counter = collections.Counter()
        self.process = subprocess.Popen(
            ["uv", "run", "--no-project", "--python", "3.14", "python", "tools/workload/run.py",
             "experiments/web/load_scenario.py", "--base", f"api={API}", "--set", f"tokens_file={self.tokens}",
             "--duration", str(seconds), "--rate", "10", "--concurrency", "6", "--out", str(self.OUT)],
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.sampler = threading.Thread(target=self._sample, daemon=True)
        self.sampler.start()

    def _sample(self) -> None:
        while self.process.poll() is None:
            try:
                self.versions[httpx.get(f"{API}/health", timeout=2).json()["version"]] += 1
            except (httpx.HTTPError, ValueError, KeyError):
                self.versions["немає відповіді"] += 1
            time.sleep(0.25)

    def result(self) -> dict:
        """Counting rule of О6.4: a technical error is a row without a full answer (status 0) or with 5xx."""
        self.process.communicate(timeout=240)
        self.sampler.join(timeout=5)
        self.tokens.unlink()
        with (self.OUT / "requests.csv").open(encoding="utf-8") as file:
            rows = list(csv.DictReader(file))
        summary = json.loads((self.OUT / "summary.json").read_text(encoding="utf-8"))
        technical = [row for row in rows if int(row["status"]) == 0 or int(row["status"]) >= 500]
        return {
            "requests": len(rows),
            "by_status": summary["http_statuses"],
            "scenarios": summary["scenarios"],
            "skipped_starts": summary["skipped_starts"],
            "latency_s": summary["request_latency_seconds"],
            "health_by_version": dict(sorted(self.versions.items())),
            "technical_errors": len(technical),
            "technical_error_share_percent": round(100 * len(technical) / len(rows), 3) if rows else None,
            "domain_refusals": sum(1 for row in rows if 400 <= int(row["status"]) < 500),
        }


def main() -> None:
    reset_state()
    sql("DELETE FROM tariff_period")
    httpx.post(f"{SIM}/admin/reset")

    title("Початковий стан: попередня версія (образ ev-charging-joint:v1) на вже розширеній схемі")
    deploy(V1, *BACKEND)
    driver1, driver2, operator = login("driver1"), login("driver2"), login("operator")
    http, staff = client(token=driver1), client(token=operator)
    note(f"версії екземплярів: {versions()}; міграції: {[r[0] for r in sql('SELECT version FROM schema_migrations ORDER BY 1')]}")
    check("обидва екземпляри — версія 1, міграцію розширення 008 уже застосовано", set(versions().values()) == {"1"}
          and sql_one("SELECT count(*) FROM schema_migrations WHERE version = '008'") == "1")
    old = finish_session(http, driver1)
    note(f"сесія, завершена версією 1: energy_kwh={old['energy_kwh']}, cost={old['cost']}, поля pricing у відповіді немає: {'pricing' not in old}")
    check("версія 1 працює на розширеній схемі: вартість за єдиною ціною, нових полів не пише",
          old["status"] == "finished" and "pricing" not in old
          and sql(f"SELECT pricing IS NULL, cost_breakdown IS NULL FROM charge_session WHERE id = '{old['id']}'") == [["t", "t"]])
    check("клієнт v1 проти сервера v1 (еталон)", replay(http, "сервер v1"))

    title("О6.1. Заповнення нових даних порціями, поки працює версія 1")
    stations = int(sql_one("SELECT count(*) FROM station"))
    out = shell("sh", "tools/backfill_tariffs.sh", "2")
    for line in out.strip().splitlines():
        note(line)
    rows = sql("SELECT s.id, t.start_hour, t.end_hour, t.price_minor_per_kwh = s.price_minor_per_kwh FROM station s "
               "JOIN tariff_period t ON t.station_id = s.id ORDER BY 1")
    check("кожна станція отримала період 0–24 зі своєю єдиною ціною; порції по 2 станції",
          len(rows) == stations and all(row[1:] == ["0", "24", "t"] for row in rows)
          and out.count("batch:") == (stations + 1) // 2)
    check("повторний запуск нічого не змінює (ідемпотентний)", "backfilled 0 station" in shell("sh", "tools/backfill_tariffs.sh", "2"))

    title("О6.4. Поступове оновлення v1 -> v2 під навантаженням")
    charging = [charging_session(http, driver1) for _ in range(4)]
    before = int(sql_one("SELECT last_position FROM notification_head WHERE user_id = 'u-driver1'"))
    feed = Feed(seconds=75)
    feed.wait("live")
    load = Load(seconds=70, tokens=[driver1, driver2])
    time.sleep(6)
    note(shell("sh", "tools/rolling-update.sh", "app-a", "app-b", env=V2).strip().replace("\n", " | "))
    mixed = versions()
    http.post(f"/v1/sessions/{charging[0]}/cancel").raise_for_status()
    stops = threading.Thread(target=lambda: [(time.sleep(4), http.post(f"/v1/sessions/{s}/cancel")) for s in charging[1:]])
    stops.start()
    note(shell("sh", "tools/rolling-update.sh", "worker", "gateway-a", "gateway-b", env=V2).strip().replace("\n", " | "))
    stops.join()
    result = load.result()
    note(f"навантаження (tools/workload/run.py, сценарій load_scenario.py): {json.dumps(result, ensure_ascii=False)}")
    check("під час оновлення відповідали обидві версії, запитів без відповіді не було",
          set(result["health_by_version"]) == {"1", "2"}, str(result["health_by_version"]))
    check("частка технічних помилок не перевищує 0,5 %", result["technical_error_share_percent"] <= 0.5,
          f"{result['technical_errors']} з {result['requests']} запитів = {result['technical_error_share_percent']} %; "
          f"відмов за предметними правилами {result['domain_refusals']}")
    check("після оновлення обидва екземпляри — версія 2", set(mixed.values()) == {"2"} and set(versions().values()) == {"2"}, str(versions()))
    fed = feed.result()
    closes = [s["code"] for s in feed.states("closed")]
    expected = list(range(1, before + 5))
    note(f"клієнт сповіщень під час оновлення шлюзів: закриття з кодами {closes}, перепідключень {fed['reconnects']}, застосовано {fed['applied']}")
    check("шлюзи закривали з'єднання кодом 1012; клієнт відновив сповіщення без пропусків і дублів",
          1012 in closes and fed["applied"] == expected and not fed["gaps"], f"очікувалось {expected}")

    title("О6.1. Нова версія з вимкненим прапорцем поводиться як попередня (перехідний режим)")
    flags = http.get("/v1/flags").json()["items"]
    plain = finish_session(http, driver1)
    event = event_of(plain["id"])
    note(f"прапорці: {flags}; сесія: pricing={plain['pricing']}, cost={plain['cost']}; подія: {event['type']}")
    check("прапорець tod_tariff вимкнено: єдина ціна, подія схеми v1",
          flags[0]["enabled"] is False and plain["pricing"] == "flat" and event["type"].endswith("charging.finished.v1"))

    title("О6.1. Увімкнення нової поведінки прапорцем після перевірки даних")
    zone = ZoneInfo("Europe/Kyiv")
    hour = datetime.now(zone).hour
    cheap = (hour - 1) % 24  # the previous local hour is cheap, every other hour has the day price
    periods = [p for p in ({"start_hour": 0, "end_hour": cheap, "price_minor_per_kwh": 950},
                           {"start_hour": cheap, "end_hour": cheap + 1, "price_minor_per_kwh": 400},
                           {"start_hour": cheap + 1, "end_hour": 24, "price_minor_per_kwh": 950}) if p["start_hour"] < p["end_hour"]]
    reply = staff.put("/v1/stations/st-night/tariff", json={"periods": periods})
    note(f"оператор задає тариф st-night: {reply.status_code} {reply.json()['periods']}")
    check("тариф прийнято (покриває 0–24)", reply.status_code == 200)
    gap = staff.put("/v1/stations/st-night/tariff", json={"periods": [{"start_hour": 0, "end_hour": 7, "price_minor_per_kwh": 400},
                                                                    {"start_hour": 8, "end_hour": 24, "price_minor_per_kwh": 950}]})
    check("тариф із проміжком відхилено (422), попередній тариф не зачеплено", gap.status_code == 422
          and sql_one("SELECT count(*) FROM tariff_period WHERE station_id = 'st-night'") == str(len(periods)), short(gap))
    bad = sql_one("SELECT count(*) FROM station s WHERE (SELECT coalesce(sum(end_hour - start_hour), 0) FROM tariff_period t "
                  "WHERE t.station_id = s.id) <> 24")
    check("перевірка даних перед увімкненням: станцій без повного тарифу немає", bad == "0")
    check("водій перемкнути прапорець не може (403)", http.put("/v1/flags/tod_tariff", json={"enabled": True}).status_code == 403)
    on = staff.put("/v1/flags/tod_tariff", json={"enabled": True})
    check("оператор вмикає прапорець tod_tariff", on.status_code == 200 and on.json()["enabled"] is True, short(on))

    split = finish_session(http, driver1, connector="c-night-1", backdate="date_trunc('hour', now()) - interval '30 minutes'")
    note(f"сесія через межу тарифу (started_at зсунуто назад на тестових даних): energy_kwh={split['energy_kwh']}, "
         f"cost={split['cost']}, pricing={split['pricing']}")
    for part in split["cost_breakdown"]:
        note(f"  частина: {part}")
    parts = split["cost_breakdown"]

    def expect(part: dict) -> int:
        seconds = Decimal(str((datetime.fromisoformat(part["to"]) - datetime.fromisoformat(part["from"])).total_seconds()))
        exact = Decimal(30) * seconds / Decimal(3600) * part["price_minor_per_kwh"]
        return int(exact.quantize(Decimal(1), rounding=ROUND_HALF_UP))

    boundary = datetime.now(zone).replace(minute=0, second=0, microsecond=0)
    check("сесію поділено на дві частини рівно на межі тарифу; інтервали [початок, кінець) стикуються",
          len(parts) == 2 and [p["price_minor_per_kwh"] for p in parts] == [400, 950]
          and datetime.fromisoformat(parts[0]["to"]) == datetime.fromisoformat(parts[1]["from"]) == boundary)
    check("перша частина: 30 хв × 30 кВт = 15.000 кВт·год за нічною ціною = 6000 коп.",
          parts[0]["energy_kwh"] == "15.000" and parts[0]["amount_minor"] == 6000)
    check("кожна частина округлена до копійки, сума дорівнює сумі частин (незалежний перерахунок у досліді)",
          [p["amount_minor"] for p in parts] == [expect(p) for p in parts] and split["cost"]["amount_minor"] == sum(p["amount_minor"] for p in parts))
    check("моменти подано в ISO 8601 у зоні станції", parts[0]["from"].endswith(datetime.now(zone).strftime("%z")[:3] + ":00"))
    event = event_of(split["id"])
    note(f"подія: {event['type']}, data.pricing={event['data'].get('pricing')}, частин у події: {len(event['data'].get('cost_breakdown', []))}")
    payload = finished_notification(split["id"])
    check("нова поведінка публікує подію схеми v2, обробник v2 додає розбивку до сповіщення",
          event["type"].endswith("charging.finished.v2") and payload["pricing"] == "tod" and len(payload["cost_breakdown"]) == 2)
    same = finish_session(http, driver1)
    check("станція з тарифом 0–24 після заповнення: вартість та сама, що за єдиною ціною",
          same["pricing"] == "tod" and len(same["cost_breakdown"]) == 1 and same["cost_breakdown"][0]["price_minor_per_kwh"] == 950)

    title("О6.2. Сумісність: клієнт попередньої версії та подія попередньої схеми")
    check("клієнт v1 проти сервера v2 з увімкненим прапорцем", replay(client(token=driver2), "сервер v2, tod_tariff=on"))
    fixture = publish_fixture("ua.nure.evcharging.charging.finished.v1")
    wait_for(lambda: sql_one(f"SELECT count(*) FROM processed_message WHERE event_id = '{fixture}'") == "1", what="оброблення події v1")
    got = json.loads(sql_one("SELECT payload::text FROM notification WHERE user_id = 'u-driver2' ORDER BY position DESC LIMIT 1"))
    note(f"подія v1 з файла docs/events/charging.finished.v1.json -> сповіщення: {got}")
    check("подію схеми v1 оброблено новим обробником: сповіщення без розбивки",
          got["energy_kwh"] == "12.500" and got["cost"]["amount_minor"] == 11875 and "cost_breakdown" not in got)

    title("О6.1. Повернення попередньої поведінки й попередньої версії до межі (до міграції скорочення)")
    off = staff.put("/v1/flags/tod_tariff", json={"enabled": False})
    back = finish_session(http, driver1, connector="c-night-1", backdate="date_trunc('hour', now()) - interval '30 minutes'")
    note(f"прапорець вимкнено: pricing={back['pricing']}, частин {len(back['cost_breakdown'])}, cost={back['cost']}")
    check("крок 1 повернення — прапорець: знову єдина ціна, подія v1",
          off.json()["enabled"] is False and back["pricing"] == "flat" and back["cost_breakdown"][0]["price_minor_per_kwh"] == 950
          and event_of(back["id"])["type"].endswith("charging.finished.v1"))
    deploy(V1, *BACKEND)
    note(f"крок 2 повернення — образ v1: версії {versions()}")
    seen = {s["id"]: s for s in http.get("/v1/sessions", params={"limit": 50}).json()["items"]}
    check("версія 1 читає дані, записані версією 2: сесія з тарифом за годинами зберегла свою вартість",
          set(versions().values()) == {"1"} and seen[split["id"]]["cost"] == split["cost"] and seen[split["id"]]["status"] == "finished")
    check("клієнт v1 проти сервера v1 після повернення", replay(http, "сервер v1 після повернення"))
    again = finish_session(http, driver1)
    check("версія 1 після повернення завершує сесії за єдиною ціною", again["status"] == "finished" and again["cost"] is not None)
    newer = publish_fixture("ua.nure.evcharging.charging.finished.v2", {"pricing": "tod", "cost_breakdown": []})
    time.sleep(4)
    check("подію схеми v2 обробник v1 пропускає без сповіщення (тому прапорець вимикають ДО повернення образу)",
          sql_one(f"SELECT count(*) FROM processed_message WHERE event_id = '{newer}'") == "0"
          and sql_one("SELECT count(*) FROM operation WHERE status IN ('pending', 'running')") == "0")
    kept = sql("SELECT (SELECT count(*) FROM tariff_period), (SELECT count(*) FROM charge_session WHERE pricing = 'tod'), "
               "(SELECT count(*) FROM information_schema.columns WHERE table_name = 'station' AND column_name = 'price_minor_per_kwh')")
    note(f"стан даних після повернення: періодів тарифу {kept[0][0]}, сесій із pricing='tod' {kept[0][1]}, "
         f"стовпець station.price_minor_per_kwh на місці: {kept[0][2] == '1'}")
    check("повернення нічого не знищило: нові таблиці й записи лишились, старий стовпець ціни на місці",
          int(kept[0][0]) >= 5 and int(kept[0][1]) >= 2 and kept[0][2] == "1")
    deploy(V2, *BACKEND)
    check("стенд повернуто до версії 2 (прапорець вимкнено)", set(versions().values()) == {"2"})

    title("О6.3. Готовність і коректне завершення екземпляра API")
    locker = threading.Thread(target=sql, args=("BEGIN; SELECT id FROM connector WHERE id = 'c-night-2' FOR UPDATE; SELECT pg_sleep(4.6); COMMIT;",))
    slow: dict = {}

    def slow_request() -> None:
        began = time.monotonic()
        reply = httpx.post(f"{APP_A}/v1/sessions", json={"connector_id": "c-night-2", "kw": 30}, headers=idem(driver1), timeout=30)
        slow.update(status=reply.status_code, instance=reply.headers.get("x-instance"), seconds=round(time.monotonic() - began, 1))

    locker.start()
    time.sleep(0.4)
    in_flight = threading.Thread(target=slow_request)
    in_flight.start()
    time.sleep(0.6)
    t0 = time.monotonic()
    stopper = threading.Thread(target=compose, args=("stop", "app-a"))
    stopper.start()
    timeline: list[tuple[float, str]] = []
    through_nginx: list[int | str] = []
    while stopper.is_alive() or in_flight.is_alive():
        try:
            state = str(httpx.get(f"{APP_A}/ready", timeout=1).status_code)
        except httpx.HTTPError:
            state = "з'єднання відхилено"
        if not timeline or timeline[-1][1] != state:
            timeline.append((round(time.monotonic() - t0, 1), state))
        try:
            through_nginx.append(httpx.post(f"{API}/v1/sessions", json={"station_id": "st-demo", "kw": 7}, headers=idem(driver2), timeout=5).status_code)
        except httpx.HTTPError as exc:
            through_nginx.append(type(exc).__name__)
        time.sleep(0.15)
    locker.join()
    note(f"GET app-a/ready після SIGTERM (секунди від сигналу): {timeline}")
    note(f"запит, що вже виконувався в app-a (чекав блокування рядка): {slow}")
    events = [(row["time"][11:23], row["event"], row.get("status", "")) for row in logs("app-a", since="1m")
              if row.get("event") in ("shutdown.signal", "shutdown.listener_closed", "app.stopped")
              or (row.get("event") == "http.request" and row.get("duration_ms", 0) > 2000)]
    note(f"журнал app-a: {events}")
    check("/ready після сигналу повертає 503, потім процес перестає приймати з'єднання",
          [state for _, state in timeline][:3] == ["200", "503", "з'єднання відхилено"] or [state for _, state in timeline][:2] == ["503", "з'єднання відхилено"])
    check("розпочатий запит завершився успішно (201 від app-a) уже ПІСЛЯ закриття слухача",
          slow.get("status") == 201 and slow.get("instance") == "app-a" and slow["seconds"] >= 4
          and [name for _, name, _ in events] == ["shutdown.signal", "shutdown.listener_closed", "http.request", "app.stopped"])
    check("нові запити через nginx під час завершення app-a обслужив app-b без помилок",
          set(through_nginx) == {201}, f"{len(through_nginx)} запитів, статуси {sorted(set(map(str, through_nginx)))}")
    compose("start", "app-a")
    wait_for(lambda: _ready(APP_A), timeout=60, what="app-a/ready")

    title("О6.3. Обробник підтверджує лише зафіксовані результати")
    session = http.post("/v1/sessions", json={"station_id": "st-demo", "kw": 11}, headers=idem(driver1)).json()
    httpx.post(f"{SIM}/admin/unavailable", params={"seconds": 14})
    accepted = http.post(f"/v1/sessions/{session['id']}/starts", headers=idem(driver1))
    op = accepted.json()["id"]
    time.sleep(3)
    compose("stop", "worker")
    stopped = [row for row in logs("worker", since="1m") if row.get("event") in ("worker.stopping", "process.stopped")]
    note(f"журнал worker після SIGTERM: {[(r['event'], r.get('note', '')) for r in stopped]}")
    check("обробник зупинився, не підтвердивши незавершене повідомлення; операція лишилась running",
          [r["event"] for r in stopped] == ["worker.stopping", "process.stopped"]
          and sql_one(f"SELECT status FROM operation WHERE id = '{op}'") == "running")
    compose("start", "worker")
    done, _ = poll_operation(http, accepted.headers["location"], timeout=240)
    effect = httpx.get(f"{SIM}/effects", params={"key": op}).json()["effects"][op]
    check("після запуску повідомлення доставлено знову й оброблено: один ефект, одне сповіщення",
          done["status"] in ("succeeded", "failed") and effect["effects"] == (1 if done["status"] == "succeeded" else 0)
          and sql_one(f"SELECT count(*) FROM notification WHERE payload->>'operation_id' = '{op}'") == "1",
          f"операція {done['status']}, ефектів {effect['effects']}")
    reset_state()
    sql("DELETE FROM tariff_period")


if __name__ == "__main__":
    run(main)
