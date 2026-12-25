"""О2.1, порівняльний режим без захисту інваріанта. Запускати через experiments/web/unsafe_mode.sh.

Екземпляри мають працювати з INVARIANT_MODE=unsafe. Режим діє лише для тестової станції
st-unsafe з одним постом c-unsafe: перевірка «пост вільний» і запис розділені
(читання, пауза 50 мс, запис без умови).
"""

import asyncio
import collections

from common import APP_A, APP_B, check, idem, login, note, reset_state, run, sql_one, title
from lab2 import race


def post_race(tokens: list[str], connector: str) -> tuple[collections.Counter, int]:
    requests = [(f"{(APP_A, APP_B)[i % 2]}/v1/sessions", idem(tokens[i % 2]), {"connector_id": connector, "kw": 22})
                for i in range(20)]
    statuses = collections.Counter(r.status_code for r in asyncio.run(race(requests)))
    active = int(sql_one(f"SELECT count(*) FROM charge_session WHERE connector_id = '{connector}' "
                         "AND status IN ('held', 'charging')"))
    return statuses, active


def main() -> None:
    title("О2.1. Режим без захисту (INVARIANT_MODE=unsafe): 20 одночасних запитів на один пост c-unsafe")
    tokens = [login("driver1"), login("driver2")]
    violated = 0
    for round_no in range(1, 6):
        reset_state()
        statuses, active = post_race(tokens, "c-unsafe")
        violated += active > 1
        note(f"коло {round_no}: статуси {dict(statuses)}; активних сесій на посту: {active} -> "
             f"{'ІНВАРІАНТ ПОРУШЕНО' if active > 1 else 'порушення немає'}")
    check("без атомарного умовного запису на одному посту з'являється кілька активних сесій", violated > 0,
          f"порушень у {violated} колах із 5")
    reset_state()
    statuses, active = post_race(tokens, "c-one")  # звичайна станція й у цьому режимі захищена
    check("пост c-one у тому самому запуску лишається захищеним", statuses == {201: 1, 409: 19} and active == 1,
          f"{dict(statuses)}, активних {active}")
    reset_state()


if __name__ == "__main__":
    run(main)
