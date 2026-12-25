"""Custom columns of the C19 history (generate_history.py --extend tools/generator/history_columns.py).

A function gets the row number `n`, the supplied generator `rnd` (the only source of randomness:
the data must stay reproducible) and the columns built so far `row`.
Units: minutes; energy in watt-hours and money in minor units - integers, so that the sums of the
Spark report and of the reference are equal exactly.
"""

import math
import random
from typing import Any

HOT = "st-highway"


def _station_number(station_id: str) -> int:
    return 0 if station_id == HOT else int(station_id.rsplit("-", 1)[1])


def _tariff(number: int) -> int:
    """Price of 1 kWh in minor units; the highway station is the most expensive."""
    return 1450 if number == 0 else 850 + 50 * (number % 7)


# ---- reference table "stations" (n = 0 is the hot station) ------------------------------------
def zone(n: int, _rnd: random.Random, _row: dict[str, Any]) -> str:
    return "highway" if n == 0 else ("city", "suburb", "mall")[n % 3]


def tariff_minor_per_kwh(n: int, _rnd: random.Random, _row: dict[str, Any]) -> int:
    return _tariff(n)


def limit_kw(n: int, _rnd: random.Random, _row: dict[str, Any]) -> int:
    return 1200 if n == 0 else 150 + 50 * (n % 5)


# ---- fact table "history" ---------------------------------------------------------------------
def minutes(_n: int, rnd: random.Random, row: dict[str, Any]) -> int:
    """Fast chargers near the highway: short sessions; city stations: longer ones."""
    return rnd.randint(10, 45) if row["station_id"] == HOT else rnd.randint(20, 180)


def energy_wh(_n: int, rnd: random.Random, row: dict[str, Any]) -> int:
    """The model of the card: the integral of P(t) = P_max / (1 + t / tau) over the session."""
    p_max = rnd.choice((150, 250, 350)) if row["station_id"] == HOT else rnd.choice((7, 11, 22, 50))
    tau = rnd.uniform(0.3, 1.2)
    hours = row["minutes"] / 60
    return round(1000 * p_max * tau * math.log(1 + hours / tau))


def amount_minor(_n: int, _rnd: random.Random, row: dict[str, Any]) -> int:
    return row["energy_wh"] * _tariff(_station_number(row["station_id"])) // 1000
