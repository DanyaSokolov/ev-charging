"""Energy and cost of a charging session: exact decimals, no float (Web О1.2, Д1.5).

Rules (learning assumptions of the model):
  * power is whole kilowatts, the interval is [started_at, finished_at);
  * energy = kW x hours, kept exact inside the calculation and rounded half-up to 0.001 kWh;
  * the price is whole minor units (kopiykas) per kWh; the amount is rounded half-up to a kopiyka.
All functions are pure: the moments and the price are parameters.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

KWH_STEP = Decimal("0.001")
HOUR = timedelta(hours=1)


@dataclass(frozen=True)
class Part:
    start: datetime
    end: datetime
    price_minor_per_kwh: int
    energy_kwh: Decimal
    amount_minor: int


@dataclass(frozen=True)
class Cost:
    energy_kwh: Decimal
    amount_minor: int
    parts: tuple[Part, ...]


def round_kwh(value: Decimal) -> Decimal:
    return value.quantize(KWH_STEP, rounding=ROUND_HALF_UP)


def round_minor(value: Decimal) -> int:
    return int(value.quantize(Decimal(1), rounding=ROUND_HALF_UP))


def energy_exact(kw: int, start: datetime, end: datetime) -> Decimal:
    if end <= start:
        return Decimal(0)
    seconds = Decimal((end - start) / timedelta(microseconds=1)) / Decimal(1_000_000)
    return Decimal(kw) * seconds / Decimal(3600)


def _part(kw: int, start: datetime, end: datetime, price: int) -> Part:
    exact = energy_exact(kw, start, end)
    return Part(start, end, price, round_kwh(exact), round_minor(exact * price))


def flat_cost(kw: int, start: datetime, end: datetime, price_minor_per_kwh: int) -> Cost:
    part = _part(kw, start, end, price_minor_per_kwh)
    return Cost(part.energy_kwh, part.amount_minor, (part,))
