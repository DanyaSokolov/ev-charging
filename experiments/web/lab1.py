"""ЛР1: контракт, модель і перша операція (О1.4-О1.7, Д1.3, Д1.4)."""

import time
import uuid

import httpx

from common import (API, APP_A, APP_B, auth, check, client, idem, is_problem, login, logs, note, reset_state, run,
                    short, sql, sql_one, title)


def main() -> None:
    reset_state()
    token = login("driver1")
    http = client(token=token)

    title("О1.6. GET /health на кожному екземплярі та через nginx")
    for name, base in (("nginx", API), ("app-a", APP_A), ("app-b", APP_B)):
        reply = httpx.get(f"{base}/health")
        note(f"{name}: {reply.status_code} {reply.text} X-Instance={reply.headers.get('x-instance')}")
        check(f"/health через {name} -> 200", reply.status_code == 200 and reply.json()["status"] == "ok")
    seen = {httpx.get(f"{API}/health").headers["x-instance"] for _ in range(20)}
    check("nginx розподіляє запити між app-a і app-b", seen == {"app-a", "app-b"}, f"відповіли: {sorted(seen)}")

    title("О1.4. Головна операція POST /v1/sessions")
    reply = http.post("/v1/sessions", json={"connector_id": "c-night-1", "kw": 30}, headers=idem(token))
    note(f"POST /v1/sessions -> {short(reply)}")
    created = reply.json()
    check("створення -> 201", reply.status_code == 201)
    check("Location вказує на створений ресурс", reply.headers.get("location") == f"/v1/sessions/{created['id']}",
          reply.headers.get("location", ""))
    check("ідентифікатор у JSON — рядок", isinstance(created["id"], str) and isinstance(created["connector_id"], str))
    check("стан held, версія 1", created["status"] == "held" and created["version"] == 1)
    row = sql(f"SELECT status, kw, user_id FROM charge_session WHERE id = '{created['id']}'")
    check("після відповіді 201 запис уже зафіксовано в базі", row == [["held", "30", "u-driver1"]], str(row))
    state = sql("SELECT c.status, p.allocated_kw FROM connector c JOIN station_power p ON p.station_id = c.station_id "
                "WHERE c.id = 'c-night-1'")
    check("пост зайнято в тій самій транзакції; потужність Web не резервує (її виділяє DPC під час запуску)",
          state == [["occupied", "0"]], str(state))
    got = http.get(reply.headers["location"])
    check("Д1.3 (RFC 9110, 15.3.2): GET за Location повертає створений об'єкт",
          got.status_code == 200 and got.json()["id"] == created["id"])

    title("О1.4. Коди помилок у форматі Problem Details")
    problems = []

    def expect(name: str, status: int, **kwargs) -> httpx.Response:
        answer = http.post("/v1/sessions", headers={**idem(token), **kwargs.pop("headers", {})}, **kwargs)
        note(f"{name}: {short(answer)}")
        check(f"{name} -> {status}", answer.status_code == status and is_problem(answer),
              f"Content-Type: {answer.headers.get('content-type')}")
        problems.append(answer)
        return answer

    expect("пошкоджений JSON", 400, content=b'{"connector_id": "c-night-2", "kw": ', headers={"Content-Type": "application/json"})
    expect("kw не число", 422, json={"connector_id": "c-night-2", "kw": "тридцять"})
    expect("kw = 0", 422, json={"connector_id": "c-night-2", "kw": 0})
    expect("kw більше можливостей поста", 422, json={"connector_id": "c-service-demo", "kw": 120})
    expect("невідоме поле user_id у тілі (власника визначає сервер)", 422,
           json={"connector_id": "c-night-2", "kw": 30, "user_id": "u-driver2"})
    expect("немає ні connector_id, ні station_id", 422, json={"kw": 30})
    expect("поста не існує", 404, json={"connector_id": "no-such-connector", "kw": 30})
    expect("пост уже зайнятий", 409, json={"connector_id": "c-night-1", "kw": 30})
    expect("на станції немає вільного поста такої потужності", 409, json={"station_id": "st-one", "kw": 60})
    left = sql_one("SELECT count(*) FROM charge_session")
    check("після відмов у базі лишилася одна сесія (зміни відкочено)", left == "1", left)
    check("Д1.3 (RFC 9457, 3.1): поле status у тілі дорівнює коду відповіді для всіх помилок",
          all(p.json()["status"] == p.status_code for p in problems), f"перевірено {len(problems)} відповідей")

    title("О1.5. Список із курсором")
    for _ in range(6):
        http.post("/v1/sessions", json={"station_id": "st-demo", "kw": 11}, headers=idem(token)).raise_for_status()
    # п'ять рядків з однаковим created_at: порядок визначає пара (час, ідентифікатор)
    same = "2026-09-28T10:00:00+00:00"
    for index in range(5):
        sql(f"""INSERT INTO charge_session (id, user_id, connector_id, kw, currency, status, created_at, expires_at)
                VALUES ('{uuid.UUID(int=index + 1)}', 'u-driver1', 'c-demo-{200 + index}', 7, 'UAH', 'cancelled',
                        '{same}', '{same}'::timestamptz + interval '15 minutes')""")
    sql("""INSERT INTO charge_session (id, user_id, connector_id, kw, currency, status, expires_at)
           VALUES ('foreign-session', 'u-driver2', 'c-demo-300', 7, 'UAH', 'cancelled', now() + interval '15 minutes')""")
    total = int(sql_one("SELECT count(*) FROM charge_session WHERE user_id = 'u-driver1'"))
    ids, pages, cursor = [], 0, None
    while True:
        page = http.get("/v1/sessions", params={"limit": 3, **({"cursor": cursor} if cursor else {})}).json()
        pages += 1
        ids += [item["id"] for item in page["items"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    note(f"сторінок: {pages}, записів: {len(ids)}, у базі в користувача: {total}")
    check("усі сторінки разом містять кожен запис рівно один раз", len(ids) == total == len(set(ids)))
    expected = [r[0] for r in sql("SELECT id FROM charge_session WHERE user_id = 'u-driver1' "
                                  "ORDER BY created_at DESC, id DESC")]
    check("порядок: від найновіших, за парою (created_at, id)", ids == expected)
    check("чужих записів у списку немає", "foreign-session" not in ids)
    for limit, status in ((0, 422), (51, 422), (50, 200), (1, 200)):
        reply = http.get("/v1/sessions", params={"limit": limit})
        check(f"limit={limit} -> {status}", reply.status_code == status)
    reply = http.get("/v1/sessions", params={"cursor": "not-a-cursor"})
    note(f"пошкоджений курсор: {short(reply)}")
    check("пошкоджений курсор -> 400", reply.status_code == 400 and is_problem(reply))
    check("курсор непрозорий: номера сторінки в ньому немає",
          not http.get("/v1/sessions", params={"limit": 3}).json()["next_cursor"].isdigit())

    title("О1.6, Д1.4. X-Request-ID і журнал JSON")
    request_id = f"lab1-{uuid.uuid4().hex[:12]}"
    trace = uuid.uuid4().hex
    reply = http.get(f"/v1/sessions/{created['id']}",
                     headers={"X-Request-ID": request_id, "traceparent": f"00-{trace}-00f067aa0ba902b7-01"})
    check("відповідь містить X-Request-ID із запиту", reply.headers.get("x-request-id") == request_id)
    check("відповідь без заданого ідентифікатора теж має X-Request-ID", bool(http.get("/v1/stations").headers.get("x-request-id")))
    time.sleep(1)
    journal = logs("app-a", "app-b", since="2m")
    line = next((row for row in journal if row.get("request_id") == request_id), None)
    note(f"рядок журналу: {line}")
    check("рядок журналу має час, екземпляр, шаблон маршруту, статус і тривалість",
          line is not None and line["route"] == "/v1/sessions/{session_id}" and line["status"] == 200
          and line["instance"] in ("app-a", "app-b") and "time" in line and isinstance(line["duration_ms"], (int, float)))
    check("Д1.4: перевірений traceparent записано як trace_id", line is not None and line.get("trace_id") == trace)
    bad = f"lab1-{uuid.uuid4().hex[:12]}"
    http.get("/v1/stations", headers={"X-Request-ID": bad, "traceparent": "00-zzzz-bad-01"})
    time.sleep(1)
    line = next((row for row in logs("app-a", "app-b", since="1m") if row.get("request_id") == bad), None)
    check("Д1.4: некоректний traceparent у журнал не потрапляє", line is not None and "trace_id" not in line)
    raw = "\n".join(str(row) for row in journal)
    check("токенів і паролів у журналі немає", token not in raw and "driver1-pass" not in raw)


if __name__ == "__main__":
    run(main)
