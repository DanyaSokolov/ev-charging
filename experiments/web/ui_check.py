"""Вебклієнт у справжньому браузері (Chromium через Playwright): О1.7, О3.3, О3.4, О4.5, О5.4.

  uv run --with playwright python ui_check.py

Сторінку client/ подає python http.server на дозволеному походженні (CLIENT_ORIGIN) і на
сторонньому (порт 8082); знімок екрана зберігається в docs/screenshots/.
"""

import glob
import os
import subprocess
import sys
import time

import httpx
from playwright.sync_api import expect, sync_playwright

from common import API, ORIGIN, ROOT, check, idem, login, note, reset_state, run, title

EVIL = "http://localhost:8082"


def serve(port: int) -> subprocess.Popen:
    return subprocess.Popen([sys.executable, "-m", "http.server", str(port), "--bind", "127.0.0.1", "--directory", str(ROOT / "client")],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def chromium() -> str | None:
    found = sorted(glob.glob(os.path.expanduser("~/Library/Caches/ms-playwright/chromium-*/chrome-mac*/*.app/Contents/MacOS/*")))
    return found[-1] if found else None


def main() -> None:
    reset_state()
    foreign = httpx.post(f"{API}/v1/sessions", json={"station_id": "st-demo", "kw": 7}, headers=idem(login("driver2"))).json()["id"]
    servers = [serve(int(ORIGIN.rsplit(":", 1)[1])), serve(8082)]
    time.sleep(1)
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(executable_path=chromium())
            note(f"браузер: Chromium {browser.version}")
            page = browser.new_page(viewport={"width": 1280, "height": 1500})
            page.add_init_script(f"localStorage.setItem('api', '{API}')")
            page.on("dialog", lambda dialog: dialog.accept("80"))

            title("О1.7, О3.3. Вхід зі сторінки дозволеного походження, станції, головна операція")
            page.goto(ORIGIN)
            page.fill("#login-form input[name=password]", "driver1-pass")
            page.click("#login-form button")
            expect(page.locator("#who")).to_contain_text("driver1", timeout=10000)
            check("вхід виконано: запити з іншого походження (сторінка :8081 -> API) дозволені CORS", True, page.inner_text("#who"))
            stations = len(httpx.get(f"{API}/v1/stations", headers={"Authorization": f"Bearer {login('driver1')}"}).json()["items"])
            expect(page.locator("#stations tbody tr")).to_have_count(stations)
            check(f"таблиця станцій: {stations} рядків, як у відповіді GET /v1/stations", True)
            page.select_option("#session-form select[name=station]", "st-demo")
            page.fill("#session-form input[name=kw]", "30")
            page.click("#session-form button")
            expect(page.locator("#session-result")).to_contain_text("створено", timeout=10000)
            check("головна операція: сесію створено", True, page.inner_text("#session-result")[:90])
            page.fill("#session-form input[name=kw]", "999")
            page.evaluate("document.querySelector('#session-form input[name=kw]').removeAttribute('max')")
            page.click("#session-form button")
            expect(page.locator("#session-result")).to_have_class("problem", timeout=10000)
            check("помилку сервера показано користувачу текстом", True, page.inner_text("#session-result")[:140])

            title("О4.5, О5.4. Запуск заряджання (довга операція) і сповіщення наживо")
            expect(page.locator("#channel")).to_contain_text("gateway-", timeout=15000)
            note(page.inner_text("#channel"))
            for _ in range(6):
                page.click("#sessions tbody tr >> text=Запустити")
                expect(page.locator("#session-result")).to_contain_text("Операція", timeout=10000)
                expect(page.locator("#session-result")).not_to_contain_text("Операція", timeout=240000)
                if "Заряджання почалося" in page.inner_text("#session-result"):
                    break
                note(f"імітатор відмовив: {page.inner_text('#session-result')}")
            check("сторінка показала проміжний стан операції, потім підсумок", "Заряджання почалося" in page.inner_text("#session-result"))
            expect(page.locator("#feed li", has_text="наживо").first).to_be_visible(timeout=15000)
            check("сповіщення надійшло каналом WebSocket", True, page.locator("#feed li").first.inner_text())
            page.click("#sessions tbody tr >> text=Ціль %")
            expect(page.locator("#session-result")).to_contain_text("Цільовий заряд 80", timeout=10000)
            check("зміна з If-Match зі сторінки", True, page.inner_text("#session-result"))
            page.click("#sessions tbody tr >> text=Зупинити")
            expect(page.locator("#session-result")).to_contain_text("Сесію завершено", timeout=10000)
            check("зупинення: показано енергію й вартість", True, page.inner_text("#session-result"))

            title("О3.4. Чужий об'єкт і функція персоналу без ролі")
            page.fill("#foreign-form input[name=id]", foreign)
            page.click("#foreign-form button")
            expect(page.locator("#access-result")).to_have_class("problem", timeout=10000)
            text = page.inner_text("#access-result")
            check("чужу сесію не показано (404)", "404" in text or "not found" in text.lower(), text[:120])
            page.click("#staff-form button")
            expect(page.locator("#access-result")).to_contain_text("403", timeout=10000)
            check("функцію персоналу відхилено (403)", True, page.inner_text("#access-result")[:120])
            (ROOT / "docs" / "screenshots").mkdir(parents=True, exist_ok=True)
            page.screenshot(path=str(ROOT / "docs" / "screenshots" / "client.png"), full_page=True)
            note("знімок екрана: docs/screenshots/client.png")
            page.click("#logout")
            expect(page.locator("#login-box")).to_be_visible(timeout=10000)
            check("вихід: сторінка повернулась до форми входу", page.evaluate("sessionStorage.getItem('token')") is None)

            title("О3.3. Та сама сторінка зі стороннього походження http://localhost:8082")
            evil = browser.new_page()
            evil.add_init_script(f"localStorage.setItem('api', '{API}')")
            errors: list[str] = []
            evil.on("console", lambda message: errors.append(message.text) if message.type == "error" else None)
            evil.goto(EVIL)
            evil.fill("#login-form input[name=password]", "driver1-pass")
            evil.click("#login-form button")
            expect(evil.locator("#log .problem").first).to_be_visible(timeout=10000)
            note(f"сторінка: {evil.locator('#log .problem').first.inner_text()[:150]}")
            note(f"консоль браузера: {[e[:160] for e in errors][:2]}")
            check("браузер не віддав сторінці стороннього походження відповідь сервера; вхід не відбувся",
                  evil.locator("#login-box").is_visible() and any("CORS" in e or "403" in e for e in errors))
            browser.close()
    finally:
        for server in servers:
            server.terminate()
    reset_state()


if __name__ == "__main__":
    run(main)
