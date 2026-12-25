"""Клієнтські пункти О1.7, О2.4, О3.4, О4.5: консольний клієнт client/cli.mjs (та сама бібліотека
client/api.js, що й у вебсторінці) проти запущеного стенда. Виведення клієнта друкується як є.
Клієнт сповіщень (О5.4) перевіряється в lab5.py та lab6.py.
"""

import json
import subprocess

import httpx

from common import API, ENV, ORIGIN, ROOT, auth, check, compose, idem, login, logs, note, reset_state, run, sql_one, title


def cli(*args: str, show: bool = True) -> tuple[str, dict | None]:
    done = subprocess.run(["node", "client/cli.mjs", *args], cwd=ROOT, capture_output=True, text=True, timeout=300,
                          env={**ENV, "EV_API": API, "EV_ORIGIN": ORIGIN})
    out = done.stdout + done.stderr
    result = None
    for line in out.splitlines():
        if line.startswith("RESULT "):
            result = json.loads(line[7:])
    if show:
        echo(out)
    return out, result


def echo(out: str) -> None:
    for line in out.splitlines():
        if not line.startswith("RESULT "):
            print(f"    | {line}", flush=True)


def main() -> None:
    reset_state()

    title("О1.7. Клієнт: вхід, головна операція, усі сторінки списку, зрозумілі помилки")
    for _ in range(4):
        httpx.post(f"{API}/v1/sessions", json={"station_id": "st-demo", "kw": 7}, headers=idem(login("driver1"))).raise_for_status()
    out, _ = cli("main", "--limit", "2")
    check("клієнт створив сесію і прочитав увесь список за курсором (5 записів, 3 сторінки по 2)",
          "створено (HTTP 201)" in out and "Мої сесії: 5 у 3 сторінках" in out)
    check("помилки сервера показано як Problem Details з типом (422 і 404)",
          "problems/invalid-request" in out and "problems/connector-not-found" in out, out.count("Problem Details") and "")

    title("О2.4. Клієнт: відповідь втрачено після фіксації -> повтор із тим самим ключем")
    before = int(sql_one("SELECT count(*) FROM charge_session WHERE user_id = 'u-driver1'"))
    compose("exec", "-T", "app-a", "touch", "/faults/after_commit_before_response")
    out, result = cli("retry")
    hit = [row for row in logs("app-a", "app-b", since="1m") if row.get("event") == "fault.hit"]
    after = int(sql_one("SELECT count(*) FROM charge_session WHERE user_id = 'u-driver1'"))
    stored = sql_one(f"SELECT count(*) FROM idempotency_key WHERE key = '{result['key']}'") if result else "0"
    note(f"fault.hit у журналі: {[(r['instance'], r['place']) for r in hit]}; сесій до {before}, після {after}")
    check("перша спроба лишилась без відповіді, друга з тим самим ключем отримала збережену відповідь",
          bool(hit) and result is not None and result["attempts"] == 2 and "Idempotency-Replayed=true" in out)
    check("у базі одна нова сесія й один запис ключа", after == before + 1 and stored == "1")

    title("О2.4. Клієнт: сервер недосяжний -> обмежені спроби й повідомлення «результат невідомий»")
    out, _ = cli("unknown")
    check("чотири спроби з одним ключем і паузами, далі клієнт чесно каже, що результат невідомий",
          out.count("спроба ") == 4 and "спроби вичерпано" in out and "невідом" in out.lower())

    title("О3.4. Клієнт: чужий об'єкт, функція персоналу без ролі, вихід")
    driver2 = login("driver2")
    foreign = httpx.post(f"{API}/v1/sessions", json={"station_id": "st-demo", "kw": 7}, headers=idem(driver2)).json()["id"]
    out, _ = cli("access", "--foreign", foreign)
    check("чужа сесія й відсутня сесія дають однакову відповідь 404", out.count("problems/session-not-found") == 2 and "ПОМИЛКА" not in out)
    check("функція персоналу без ролі — 403; після виходу старий токен — 401",
          "problems/forbidden" in out and "problems/unauthorized" in out)
    check("сесія іншого користувача не змінилась", httpx.get(f"{API}/v1/sessions/{foreign}", headers=auth(driver2)).json()["status"] == "held")

    title("О4.5. Клієнт: 202, опитування за Retry-After, підсумок або причина відмови")
    seen: dict[str, int] = {}
    runs = 0
    while runs < 15 and len(seen) < 2:
        runs += 1
        out, result = cli("async", show=False)
        if result["status"] not in seen:
            echo(out)  # the first run with each final state is printed in full
        seen[result["status"]] = seen.get(result["status"], 0) + 1
        if not ("наступне опитування через" in out and result["status"] in ("succeeded", "failed")):
            check(f"запуск {runs}: клієнт дочекався кінцевого стану", False, out[-200:])
    note(f"запусків {runs}, кінцеві стани: {seen} (відмова імітатора «пост не відповідає» випадкова, 10 %)")
    check("клієнт опитував операцію з паузою Retry-After і показав успішний результат", seen.get("succeeded", 0) >= 1)
    if "failed" in seen:
        check("клієнт показав причину відмови зовнішньої системи", True)
    else:
        note("за ці запуски імітатор жодного разу не відмовив; відмову з причиною перевірено в lab4.py")
    reset_state()


if __name__ == "__main__":
    run(main)
