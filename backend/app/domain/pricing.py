"""Energy and cost of a charging session: exact decimals, no float (Web О1.2, Д1.5, ЛР6).

Rules (learning assumptions of the model):
  * power is whole kilowatts, the interval is [started_at, finished_at);
  * energy = kW x hours, kept exact inside the calculation and rounded half-up to 0.001 kWh;
  * the price is whole minor units (kopiykas) per kWh;
  * flat pricing: one part for the whole interval;
  * time-of-day pricing: the interval is cut at the tariff boundaries (whole local hours of the
    station time zone); every part is rounded half-up to a kopiyka, the total is the sum of parts.
All functions are pure: the moments and the tariff are parameters.
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from zoneinfo import ZoneInfo

KWH_STEP = Decimal("0.001")
HOUR = timedelta(hours=1)


@dataclass(frozen=True)
class Period:
    start_hour: int  # local hours [start_hour, end_hour)
    end_hour: int
    price_minor_per_kwh: int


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


def covers_day(periods: list[Period]) -> bool:
    """True when the periods cover hours 0..24 exactly once."""
    hour = 0
    for period in sorted(periods, key=lambda p: p.start_hour):
        if period.start_hour != hour or period.end_hour <= period.start_hour:
            return False
        hour = period.end_hour
    return hour == 24


def price_at(local_hour: int, periods: list[Period]) -> int:
    for period in periods:
        if period.start_hour <= local_hour < period.end_hour:
            return period.price_minor_per_kwh
    raise ValueError(f"no tariff period for hour {local_hour}")


def _part(kw: int, start: datetime, end: datetime, price: int) -> Part:
    exact = energy_exact(kw, start, end)
    return Part(start, end, price, round_kwh(exact), round_minor(exact * price))


def flat_cost(kw: int, start: datetime, end: datetime, price_minor_per_kwh: int) -> Cost:
    part = _part(kw, start, end, price_minor_per_kwh)
    return Cost(part.energy_kwh, part.amount_minor, (part,))


def tod_cost(kw: int, start: datetime, end: datetime, periods: list[Period], tz: str) -> Cost:
    """Cut [start, end) at whole local hours of `tz`; neighbours with one price are merged.

    The next boundary is found in UTC (floor to the local hour, plus one hour), so a day with a
    time shift is handled without special cases: in the night of the autumn shift the local hour
    03 happens twice and both are charged by the tariff of hour 03.
    """
    if not covers_day(periods):
        raise ValueError("tariff periods must cover the whole day")
    zone = ZoneInfo(tz)
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    if end <= start:
        return Cost(Decimal(0), 0, ())

    pieces: list[tuple[datetime, datetime, int]] = []
    moment = start
    while moment < end:
        local = moment.astimezone(zone)
        hour_start = local.replace(minute=0, second=0, microsecond=0).astimezone(UTC)
        boundary = min(hour_start + HOUR, end)
        price = price_at(local.hour, periods)
        if pieces and pieces[-1][2] == price:
            pieces[-1] = (pieces[-1][0], boundary, price)
        else:
            pieces.append((moment, boundary, price))
        moment = boundary

    parts = tuple(_part(kw, a, b, price) for a, b, price in pieces)
    energy = round_kwh(energy_exact(kw, start, end))
    return Cost(energy, sum(part.amount_minor for part in parts), parts)


def breakdown(cost: Cost, tz: str) -> list[dict]:
    """JSON form of the parts; moments are shown in the zone of the station (ISO 8601)."""
    zone = ZoneInfo(tz)
    return [
        {
            "from": part.start.astimezone(zone).isoformat(),
            "to": part.end.astimezone(zone).isoformat(),
            "price_minor_per_kwh": part.price_minor_per_kwh,
            "energy_kwh": str(part.energy_kwh),
            "amount_minor": part.amount_minor,
        }
        for part in cost.parts
    ]
