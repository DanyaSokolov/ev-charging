"""Custom fields of the charger telemetry (generate_events.py --extend tools/generator/telemetry_columns.py).

The generator numbers the events in the order of time: n = 1, 2, ... With rate_per_minute equal
to the number of posts, the events of one minute are the measurements of all posts: event n is
the measurement of post (n - 1) % POSTS at minute (n - 1) // POSTS. `station_id` also replaces
the random moment by the start of that minute: every post reports once a minute, at the same time.

Power follows the model of the card, P(t) = P_max / (1 + t / tau) with tau = 20 minutes; an idle
post reports 0.0 kW. Values are multiples of 0.5 kW: their sums are exact in binary floating
point, so the stream and the batch pass give identical numbers. No randomness is used: sessions
are derived from a hash of (post, block of minutes), so every scenario has the same measurements.
"""

import json
import zlib
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

SPEC = json.loads((Path(__file__).parent / "telemetry.json").read_text(encoding="utf-8"))
START = datetime.fromisoformat(SPEC["start"])
POSTS = [("st-highway", f"p{i}") for i in (1, 2, 3, 4)] + [("st-city", f"p{i}") for i in (1, 2, 3)]
POSTS += [("st-mall", "p1"), ("st-mall", "p2")]
POWERS = {"st-highway": (50, 150, 350), "st-city": (7, 11, 22), "st-mall": (11, 22)}
BLOCK_MINUTES = 12  # a post starts at most one session in a block
TAU_MINUTES = 20
BUSY_SHARE = 0.7

if SPEC["rate_per_minute"] != len(POSTS):
    raise SystemExit(f"telemetry.json: rate_per_minute must be {len(POSTS)}, the number of posts")


def _minute(n: int) -> int:
    return (n - 1) // len(POSTS)


def station_id(n: int, _rnd: Any, row: dict[str, Any]) -> str:
    moment = START + timedelta(minutes=_minute(n))
    row[SPEC["time_field"]] = moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return POSTS[(n - 1) % len(POSTS)][0]


def post_id(n: int, _rnd: Any, _row: dict[str, Any]) -> str:
    return POSTS[(n - 1) % len(POSTS)][1]


def power_kw(n: int, _rnd: Any, row: dict[str, Any]) -> float:
    station, post = row["station_id"], row["post_id"]
    block, offset = divmod(_minute(n) + zlib.crc32(f"{station}/{post}".encode()) % BLOCK_MINUTES, BLOCK_MINUTES)
    session = zlib.crc32(f"{station}/{post}/{block}".encode())
    length = 5 + session % 7  # minutes of charging inside the block
    if session % 100 >= BUSY_SHARE * 100 or offset >= length:
        return 0.0
    p_max = POWERS[station][session % len(POWERS[station])]
    return round(2 * p_max / (1 + offset / TAU_MINUTES)) / 2
