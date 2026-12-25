"""ЛР5: сповіщення через WebSocket (О5.1-О5.4). Клієнт О5.3/О5.4 — client/api.js (NotificationFeed)."""

import asyncio
import hashlib
import json
import subprocess
import threading
import time

import httpx
import common
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from common import (API, ENV, GW_A, GW_B, ORIGIN, ROOT, SIM, auth, check, client, compose, idem, login, logs, note,
                    poll_operation, reset_state, run, short, sql, sql_one, title, wait_for, wait_health)


def ticket(token: str) -> str:
    reply = httpx.post(f"{API}/v1/ws-tickets", headers=auth(token))
    reply.raise_for_status()
    return reply.json()["ticket"]


def ws_url(gateway: str, value: str) -> str:
    return f"ws://{gateway}/v1/ws?ticket={value}"


async def refused(url: str, origin: str | None) -> int | None:
    try:
        async with connect(url, origin=origin):
            return None
    except InvalidStatus as exc:
        return exc.response.status_code


async def frames(socket, seconds: float) -> list[dict]:
    got = []
    try:
        async with asyncio.timeout(seconds):
            while True:
                got.append(json.loads(await socket.recv()))
    except TimeoutError:
        pass
    return got


def charging_session(http: httpx.Client, token: str) -> str:
    """The id of a session in the state `charging` on the demo station."""
    return common.charging_session(http, token, {"station_id": "st-demo", "kw": 11})["id"]


async def connection_checks(driver1: str, driver2: str) -> None:
    title("О5.1. Квиток, Origin, одноразовість")
    reply = httpx.post(f"{API}/v1/ws-tickets", headers=auth(driver1))
    note(f"POST /v1/ws-tickets: {short(reply)}")
    value = reply.json()["ticket"]
    ttl = sql_one("SELECT round(extract(epoch FROM expires_at - created_at)) FROM ws_ticket ORDER BY created_at DESC LIMIT 1")
    check("квиток видано (201), строк дії 30 с, у базі лише його SHA-256",
          reply.status_code == 201 and ttl == "30" and sql_one(
              f"SELECT count(*) FROM ws_ticket WHERE ticket_hash = '{hashlib.sha256(value.encode()).hexdigest()}'") == "1")
    check("без входу квиток не видається (401)", httpx.post(f"{API}/v1/ws-tickets").status_code == 401)

    async with connect(ws_url(GW_A, value), origin=ORIGIN) as socket:
        hello = json.loads(await socket.recv())
        note(f"з'єднання з квитком і Origin клієнта: перший кадр {hello}")
        check("з'єднання прийнято шлюзом gateway-a", hello == {"type": "hello", "gateway": "gateway-a"})
        check("той самий квиток удруге не приймається (403 до встановлення з'єднання)",
              await refused(ws_url(GW_B, value), ORIGIN) == 403)
    check("сторонній Origin -> 403, квиток при цьому не витрачено",
          await refused(ws_url(GW_A, fresh := ticket(driver1)), "http://localhost:8082") == 403
          and sql_one(f"SELECT used_at IS NULL FROM ws_ticket WHERE ticket_hash = '{hashlib.sha256(fresh.encode()).hexdigest()}'") == "t")
    check("без Origin -> 403", await refused(ws_url(GW_A, fresh), None) == 403)
    check("вигаданий квиток -> 403", await refused(ws_url(GW_A, "made-up-ticket"), ORIGIN) == 403)
    check("без квитка -> 403", await refused(f"ws://{GW_A}/v1/ws", ORIGIN) == 403)
    old = ticket(driver1)
    sql(f"UPDATE ws_ticket SET expires_at = now() - interval '1 second' WHERE ticket_hash = '{hashlib.sha256(old.encode()).hexdigest()}'")
    check("прострочений квиток -> 403", await refused(ws_url(GW_A, old), ORIGIN) == 403)
    reasons = [row["reason"] for row in logs("gateway-a", "gateway-b", since="1m") if row.get("event") == "ws.refused"]
    note(f"причини відмов у журналі шлюзів: {reasons}")

    title("О5.2. Доставка через два шлюзи: два клієнти одного користувача на різних шлюзах")
    http1 = client(token=driver1)
    async with (connect(ws_url(GW_A, ticket(driver1)), origin=ORIGIN) as first,
                connect(ws_url(GW_B, ticket(driver1)), origin=ORIGIN) as second,
                connect(ws_url(GW_A, ticket(driver2)), origin=ORIGIN) as stranger):
        hellos = [json.loads(await s.recv())["gateway"] for s in (first, second, stranger)]
        note(f"driver1 -> {hellos[0]}, driver1 -> {hellos[1]}, driver2 -> {hellos[2]}")
        session_id = await asyncio.to_thread(charging_session, http1, driver1)
        got = [await frames(s, 2.5) for s in (first, second, stranger)]
        mine = [f for f in got[0] if f["payload"].get("session_id") == session_id and f["kind"] == "charging.started"]
        note(f"клієнт на gateway-a отримав: {[(f['position'], f['kind']) for f in got[0]]}")
        note(f"клієнт на gateway-b отримав: {[(f['position'], f['kind']) for f in got[1]]}")
        note(f"клієнт іншого користувача отримав: {got[2]}")
        check("обидва клієнти користувача отримали те саме сповіщення через різні шлюзи",
              len(mine) == 1 and got[0] == got[1] and mine[0]["type"] == "notification")
        check("інший користувач чужого сповіщення не отримав", got[2] == [])
        delivered = [(row["instance"], row["position"]) for row in logs("gateway-a", "gateway-b", since="1m")
                     if row.get("event") == "ws.delivered" and row.get("position") == mine[0]["position"]]
        check("кожен шлюз прочитав сповіщення з теми notifications власною групою споживачів",
              sorted(delivered) == [("gateway-a", mine[0]["position"]), ("gateway-b", mine[0]["position"])], str(delivered))

        applied: set[str] = set()
        applied.update(f["id"] for f in got[0])
        sql(f"UPDATE outbox SET published_at = NULL WHERE topic = 'notifications' AND payload->'data'->>'id' = '{mine[0]['id']}'")
        repeated = await frames(first, 3)
        before = len(applied)
        applied.update(f["id"] for f in repeated)
        note(f"повторна публікація тієї самої події: клієнт отримав кадр ще раз: {[(f['id'][:8], f['position']) for f in repeated]}")
        check("повторно отримане сповіщення має той самий id і позицію і не застосовується вдруге",
              len(repeated) == 1 and repeated[0] == mine[0] and len(applied) == before)
        check("повторна доставка не створила дубля в стрічці",
              sql_one(f"SELECT count(*) FROM notification WHERE payload->>'session_id' = '{session_id}'") == "1")

    title("О5.1. Вихід закриває з'єднання відповідної сесії входу кодом 1008")
    login_a, login_b = login("driver1"), login("driver1")
    async with (connect(ws_url(GW_A, ticket(login_a)), origin=ORIGIN) as socket_a,
                connect(ws_url(GW_B, ticket(login_b)), origin=ORIGIN) as socket_b):
        await socket_a.recv(), await socket_b.recv()
        httpx.post(f"{API}/v1/auth/logout", headers=auth(login_a)).raise_for_status()
        try:
            async with asyncio.timeout(10):
                await socket_a.recv()
            code = None
        except ConnectionClosed as closed:
            code = closed.rcvd.code if closed.rcvd else None
            note(f"з'єднання сесії, з якої вийшли: закрито кодом {code} ({closed.rcvd.reason if closed.rcvd else ''})")
        check("з'єднання сесії, що вийшла, закрито кодом 1008", code == 1008)
        pong = await socket_b.ping()
        await asyncio.wait_for(pong, 5)
        check("з'єднання іншої сесії входу того самого користувача лишилось відкритим", socket_b.close_code is None)
        check("після виходу новий квиток за старим токеном не видається (401)",
              httpx.post(f"{API}/v1/ws-tickets", headers=auth(login_a)).status_code == 401)


class Feed:
    """The console client (client/cli.mjs feed) as a subprocess; its lines are collected."""

    def __init__(self, seconds: int) -> None:
        self.lines: list[str] = []
        self.process = subprocess.Popen(
            ["node", "client/cli.mjs", "feed", "--seconds", str(seconds), "--reconnect-ms", "3000", "--pause-after-subscribe", "2"],
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env={**ENV, "EV_API": API, "EV_ORIGIN": ORIGIN})
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self) -> None:
        for line in self.process.stdout:
            self.lines.append(line.rstrip())

    def states(self, event: str) -> list[dict]:
        found = []
        for line in self.lines:
            if "стан каналу:" in line:
                state = json.loads(line.split("стан каналу:", 1)[1])
                if state["event"] == event:
                    found.append(state)
        return found

    def wait(self, event: str, count: int = 1, timeout: float = 30) -> dict:
        return wait_for(lambda: len(self.states(event)) >= count and self.states(event)[count - 1], timeout=timeout,
                        period=0.05, what=f"стан каналу {event} #{count}")

    def result(self) -> dict:
        self.process.wait(timeout=120)
        return json.loads(next(line for line in self.lines if line.startswith("RESULT "))[7:])


def recovery(driver1: str) -> None:
    title("О5.3, О5.4. Стрічка, межа й відновлення без пропусків і дублів (клієнт client/api.js через nginx)")
    http = client(token=driver1)
    sessions = [charging_session(http, driver1) for _ in range(5)]
    head = http.get("/v1/me/notifications/head").json()["position"]
    page = http.get("/v1/me/notifications", params={"after": 0, "limit": 50}).json()["items"]
    positions = [item["position"] for item in page]
    note(f"GET /v1/me/notifications/head -> {head}; GET /v1/me/notifications?after=0 -> позиції {positions}")
    check("позиції стрічки зростають без пропусків, межа дорівнює останній позиції",
          positions == list(range(1, head + 1)) and len(positions) == head)
    tail = http.get("/v1/me/notifications", params={"after": head - 2}).json()["items"]
    check("after=N повертає лише записи з позицією > N", [i["position"] for i in tail] == [head - 1, head])
    other = client(token=login("driver2")).get("/v1/me/notifications").json()["items"]
    check("стрічка іншого користувача цих сповіщень не містить", other == [])

    def stop(index: int) -> None:
        http.post(f"/v1/sessions/{sessions[index]}/cancel").raise_for_status()

    feed = Feed(seconds=34)
    first = feed.wait("subscribed")
    stop(0)  # створюється МІЖ установленням підписки та читанням межі (клієнт чекає 2 с)
    live = feed.wait("live")
    note(f"підписка на {first['gateway']}; після читання межі: {live}")
    check("сповіщення, створене між підпискою та читанням межі, прийшло двома шляхами і застосоване один раз",
          live["buffered"] >= 1 and live["fromBuffer"] == 0 and live["lastApplied"] == head + 1
          and len(feed.states("duplicate-skipped")) >= 1)
    check("історію до межі прочитано повністю", live["fromHistory"] == head + 1)

    stop(1)
    wait_for(lambda: any("[live]" in line for line in feed.lines), what="сповіщення наживо")
    check("наступне сповіщення показано наживо", True, next(line.strip() for line in feed.lines if "[live]" in line))

    gateway = first["gateway"]
    note(f"зупинка шлюзу {gateway}, на якому тримається з'єднання клієнта")
    stopping = threading.Thread(target=compose, args=("stop", gateway))
    stopping.start()
    closed = feed.wait("closed")
    stop(2), stop(3)  # створюються, поки клієнт від'єднаний (він перепідключається через 3 с)
    wait_for(lambda: sql_one("SELECT last_position FROM notification_head WHERE user_id = 'u-driver1'") == str(head + 4),
             what="фіксацію пропущених сповіщень")
    check("два сповіщення зафіксовано, поки клієнт був від'єднаний", len(feed.states("subscribed")) == 1)
    second = feed.wait("subscribed", count=2)
    stopping.join()
    live = feed.wait("live", count=2)
    note(f"з'єднання закрито кодом {closed['code']}; перепідключення до {second['gateway']}; після відновлення: {live}")
    check("шлюз під час зупинки закрив з'єднання кодом 1012", closed["code"] == 1012)
    check("клієнт підключився до іншого шлюзу й дочитав пропущене з історії",
          second["gateway"] != gateway and live["fromHistory"] == 2 and live["buffered"] == 0
          and live["lastApplied"] == head + 4)
    stop(4)
    result = feed.result()
    for line in feed.lines:
        note(f"клієнт| {line}")
    expected = list(range(1, int(sql_one("SELECT last_position FROM notification_head WHERE user_id = 'u-driver1'")) + 1))
    check("клієнт застосував кожну позицію рівно один раз: без пропусків і дублів",
          result["applied"] == expected and not result["gaps"] and len(set(result["applied"])) == len(result["applied"]),
          f"застосовано {result['applied']}, у базі {expected[0]}..{expected[-1]}")
    check("дублі відкинуто за позицією, перепідключення було", result["duplicatesSkipped"] >= 1 and result["reconnects"] >= 1,
          f"дублів відкинуто {result['duplicatesSkipped']}, перепідключень {result['reconnects']}")
    compose("start", gateway)
    wait_health(f"http://{GW_A if gateway == 'gateway-a' else GW_B}")
    check(f"{gateway} знову запущено", True)


def main() -> None:
    reset_state()
    httpx.post(f"{SIM}/admin/reset")
    driver1, driver2 = login("driver1"), login("driver2")
    asyncio.run(connection_checks(driver1, driver2))
    reset_state()
    recovery(login("driver1"))
    time.sleep(1)


if __name__ == "__main__":
    run(main)
