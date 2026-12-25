"""ЛР3: вхід і доступ (О3.1-О3.3). Сценарії клієнта О3.4 — lab_client.py."""

import time

import httpx

from common import (API, APP_A, APP_B, EVIL_ORIGIN, ORIGIN, auth, check, client, idem, is_problem, login, logs, note,
                    reset_state, run, short, sql, sql_one, title)


def main() -> None:
    reset_state()

    title("О3.1. Вхід, вихід, строк дії; робота через обидва екземпляри")
    reply = httpx.post(f"{APP_A}/v1/auth/login", json={"login": "driver1", "password": "driver1-pass"})
    token = reply.json()["access_token"]
    note(f"POST /v1/auth/login через {reply.headers['x-instance']}: {reply.status_code}, token_type={reply.json()['token_type']}, "
         f"expires_at={reply.json()['expires_at']}")
    check("вхід -> 200 і токен зі строком дії", reply.status_code == 200 and len(token) >= 32 and "expires_at" in reply.json())
    me = httpx.get(f"{APP_B}/v1/me", headers=auth(token))
    note(f"GET /v1/me через {me.headers['x-instance']}: {short(me)}")
    check("токен, виданий app-a, діє на app-b; /v1/me повертає особу й роль",
          me.status_code == 200 and me.json()["id"] == "u-driver1" and me.json()["role"] == "user")
    stored = sql("SELECT length(token_hash), token_hash FROM auth_session ORDER BY created_at DESC LIMIT 1")[0]
    check("у базі зберігається лише SHA-256 токена, не сам токен", stored[0] == "64" and stored[1] != token)
    hashes = sql("SELECT left(password_hash, 4) FROM app_user WHERE login = 'driver1'")
    check("пароль зберігається як хеш bcrypt", hashes == [["$2a$"]], str(hashes))

    wrong = httpx.post(f"{API}/v1/auth/login", json={"login": "driver1", "password": "wrong"})
    check("неправильний пароль -> 401", wrong.status_code == 401 and is_problem(wrong), short(wrong))
    unknown = httpx.post(f"{API}/v1/auth/login", json={"login": "nobody", "password": "wrong"})
    check("невідомий логін дає таку саму відповідь, як і неправильний пароль",
          unknown.status_code == 401 and unknown.json()["title"] == wrong.json()["title"])
    anonymous = httpx.get(f"{API}/v1/sessions")
    check("без токена -> 401 з WWW-Authenticate", anonymous.status_code == 401 and is_problem(anonymous)
          and anonymous.headers.get("www-authenticate") == "Bearer", short(anonymous))
    legacy = httpx.get(f"{API}/v1/sessions", headers={"X-User-Id": "u-driver1"})
    check("заголовок X-User-Id більше не приймається", legacy.status_code == 401)
    legacy = httpx.post(f"{API}/v1/sessions", json={"station_id": "st-demo", "kw": 11},
                        headers={"X-User-Id": "u-driver1", "Idempotency-Key": "legacy-key-0001"})
    check("головна операція з X-User-Id без токена -> 401, сесію не створено",
          legacy.status_code == 401 and sql_one("SELECT count(*) FROM charge_session") == "0")

    out = httpx.post(f"{APP_B}/v1/auth/logout", headers=auth(token))
    after = httpx.get(f"{APP_A}/v1/me", headers=auth(token))
    note(f"POST /v1/auth/logout через {out.headers['x-instance']}: {out.status_code}; потім GET /v1/me через "
         f"{after.headers['x-instance']}: {after.status_code}")
    check("вихід -> 204 і знищує запис на сервері; старий токен -> 401 на іншому екземплярі",
          out.status_code == 204 and after.status_code == 401
          and sql_one(f"SELECT count(*) FROM auth_session WHERE token_hash = '{stored[1]}'") == "0")

    token = login("driver1")
    sql("UPDATE auth_session SET expires_at = now() - interval '1 second' WHERE id = "
        "(SELECT id FROM auth_session ORDER BY created_at DESC LIMIT 1)")
    expired = httpx.get(f"{API}/v1/me", headers=auth(token))
    check("токен після завершення строку дії -> 401", expired.status_code == 401, short(expired))

    title("О3.2. Доступ до об'єктів: чужий і відсутній об'єкт — однаковий 404")
    driver1, driver2, operator = login("driver1"), login("driver2"), login("operator")
    owner, stranger, staff = client(token=driver1), client(token=driver2), client(token=operator)
    session = owner.post("/v1/sessions", json={"connector_id": "c-night-1", "kw": 30}, headers=idem(driver1)).json()
    path = f"/v1/sessions/{session['id']}"
    missing = "/v1/sessions/00000000-0000-0000-0000-000000000000"
    foreign, absent = stranger.get(path), stranger.get(missing)
    note(f"чужа сесія:    {short(foreign)}")
    note(f"відсутня сесія: {short(absent)}")

    def same(a: httpx.Response, b: httpx.Response) -> bool:
        strip = lambda r: {k: v for k, v in r.json().items() if k != "instance"}  # noqa: E731
        return a.status_code == b.status_code == 404 and strip(a) == strip(b)

    check("GET чужої та відсутньої сесії: однаковий 404 (різниться лише instance)", same(foreign, absent))
    etag = owner.get(path).headers["etag"]
    for name, call in (
        ("PATCH", lambda p: stranger.patch(p, json={"target_percent": 50}, headers={"If-Match": etag})),
        ("cancel", lambda p: stranger.post(f"{p}/cancel")),
        ("starts", lambda p: stranger.post(f"{p}/starts", headers=idem(driver2))),
    ):
        check(f"{name} чужої сесії -> такий самий 404, як для відсутньої", same(call(path), call(missing)))
    check("чужу сесію не змінено", owner.get(path).json() == {**session})
    listed = [item["id"] for item in stranger.get("/v1/sessions").json()["items"]]
    check("у списку іншого водія чужих сесій немає", session["id"] not in listed, f"у списку driver2: {listed}")
    check("персонал теж не читає чужі сесії через маршрути водія", staff.get(path).status_code == 404)

    title("О3.2. Недозволена зміна полів власника, стану та версії -> 422")
    for body in ({"status": "charging"}, {"user_id": "u-driver2"}, {"version": 10},
                 {"target_percent": 80, "status": "finished"}, {"connector_id": "c-night-2"}, {"cost_minor": 0}):
        reply = owner.patch(path, json=body, headers={"If-Match": etag})
        check(f"PATCH {body} -> 422", reply.status_code == 422 and is_problem(reply))
    row = sql(f"SELECT user_id, status, version, target_percent FROM charge_session WHERE id = '{session['id']}'")
    check("об'єкт після заборонених змін не змінився", row == [["u-driver1", "held", "1", ""]], str(row))

    title("О3.2. Функція персоналу: вивести пост на обслуговування")
    service = "/v1/connectors/c-service-demo/service"
    reply = owner.post(service)
    note(f"водій: {short(reply)}")
    check("роль user -> 403", reply.status_code == 403 and is_problem(reply)
          and sql_one("SELECT status FROM connector WHERE id = 'c-service-demo'") == "available")
    check("без токена -> 401", httpx.post(f"{API}{service}").status_code == 401)
    reply = staff.post(service)
    note(f"оператор: {short(reply)}")
    check("роль staff -> 200, пост у стані service", reply.status_code == 200 and reply.json()["status"] == "service")
    blocked = owner.post("/v1/sessions", json={"connector_id": "c-service-demo", "kw": 22}, headers=idem(driver1))
    check("на виведеному посту нову сесію почати не можна (409)", blocked.status_code == 409, short(blocked))
    busy = staff.post("/v1/connectors/c-night-1/service")
    check("зайнятий пост вивести не можна (409)", busy.status_code == 409, short(busy))
    check("оператор повертає пост у роботу", staff.post(service, json={"state": "available"}).json()["status"] == "available")
    check("невідомий пост -> 404", staff.post("/v1/connectors/no-such/service").status_code == 404)
    flag = owner.put("/v1/flags/tod_tariff", json={"enabled": True})
    check("перемикання прапорця функції (ЛР6) теж лише для staff: 403", flag.status_code == 403)

    title("О3.3. CORS і запити зі стороннього походження")
    preflight = {"Access-Control-Request-Method": "POST",
                 "Access-Control-Request-Headers": "authorization,content-type,idempotency-key"}
    allowed = httpx.options(f"{API}/v1/sessions", headers={"Origin": ORIGIN, **preflight})
    note(f"preflight з {ORIGIN}: {allowed.status_code}, ACAO={allowed.headers.get('access-control-allow-origin')}, "
         f"methods={allowed.headers.get('access-control-allow-methods')}, headers={allowed.headers.get('access-control-allow-headers')}")
    check("preflight із походження клієнта -> 204, дозволено саме це походження (не *)",
          allowed.status_code == 204 and allowed.headers.get("access-control-allow-origin") == ORIGIN
          and "Idempotency-Key" in allowed.headers.get("access-control-allow-headers", ""))
    check("облікові дані через cookie не дозволяються (токен лише в заголовку)",
          "access-control-allow-credentials" not in allowed.headers)
    denied = httpx.options(f"{API}/v1/sessions", headers={"Origin": EVIL_ORIGIN, **preflight})
    note(f"preflight з {EVIL_ORIGIN}: {short(denied)}; ACAO={denied.headers.get('access-control-allow-origin')}")
    check("preflight зі стороннього походження -> 403 без Access-Control-Allow-Origin",
          denied.status_code == 403 and "access-control-allow-origin" not in denied.headers)

    count = sql_one("SELECT count(*) FROM charge_session")
    good = httpx.post(f"{API}/v1/sessions", json={"station_id": "st-demo", "kw": 11},
                      headers={**idem(driver1), "Origin": ORIGIN, "Sec-Fetch-Site": "same-site"})
    check("дозволений сценарій: POST із походження клієнта -> 201 з ACAO",
          good.status_code == 201 and good.headers.get("access-control-allow-origin") == ORIGIN
          and "Location" in good.headers.get("access-control-expose-headers", ""))
    count_after_good = sql_one("SELECT count(*) FROM charge_session")
    evil = httpx.post(f"{API}/v1/sessions", json={"station_id": "st-demo", "kw": 11},
                      headers={**idem(driver1), "Origin": EVIL_ORIGIN, "Sec-Fetch-Site": "cross-site"})
    note(f"POST зі стороннього походження з чинним токеном: {short(evil)}")
    check("заборонений сценарій: POST зі стороннього походження -> 403 ДО виконання дії",
          evil.status_code == 403 and "access-control-allow-origin" not in evil.headers
          and sql_one("SELECT count(*) FROM charge_session") == count_after_good == str(int(count) + 1))
    no_origin = httpx.post(f"{API}/v1/sessions", json={"station_id": "st-demo", "kw": 11},
                           headers={**idem(driver1), "Sec-Fetch-Site": "cross-site"})
    check("Sec-Fetch-Site: cross-site без дозволеного Origin -> 403", no_origin.status_code == 403)
    reflected = httpx.get(f"{API}/v1/stations", headers={**auth(driver1), "Origin": EVIL_ORIGIN})
    check("GET зі стороннього походження: Origin не віддзеркалюється, браузер не дасть прочитати відповідь",
          "access-control-allow-origin" not in reflected.headers and reflected.headers.get("vary") == "Origin")
    plain = httpx.post(f"{API}/v1/sessions", json={"station_id": "st-demo", "kw": 11}, headers=idem(driver1))
    check("запит не з браузера (без Origin) працює: CORS — це правило для браузерів, а не автентифікація",
          plain.status_code == 201)

    title("Журнал не містить паролів і токенів")
    time.sleep(1)
    raw = "\n".join(str(row) for row in logs("app-a", "app-b", "nginx", since="3m"))
    check("токенів і паролів у журналах app-a, app-b, nginx немає",
          all(secret not in raw for secret in (driver1, driver2, operator, "driver1-pass", "operator-pass")))
    refused = [row for row in logs("app-a", "app-b", since="3m") if row.get("status") == 403 and row.get("route") == "unmatched"]
    note(f"рядок журналу про відхилений сторонній запит: {refused[-1] if refused else None}")


if __name__ == "__main__":
    run(main)
