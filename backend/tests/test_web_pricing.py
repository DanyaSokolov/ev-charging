"""Money, exact quantities and time (Д1.5) and the time-of-day tariff of lab 6."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from app.domain import pricing
from app.domain.pricing import Period

KYIV = ZoneInfo("Europe/Kyiv")
DAY_NIGHT = [Period(0, 7, 400), Period(7, 23, 950), Period(23, 24, 400)]


def kyiv(*args) -> datetime:
    return datetime(*args, tzinfo=KYIV)


def test_no_float_error():
    # 0.1 + 0.2 != 0.3 in float; Decimal keeps tenths exact
    assert Decimal("0.1") + Decimal("0.2") == Decimal("0.3")
    cost = pricing.flat_cost(1, kyiv(2026, 9, 28, 10, 0), kyiv(2026, 9, 28, 10, 18), 100)  # 0.3 kWh
    assert cost.energy_kwh == Decimal("0.300")
    assert cost.amount_minor == 30


def test_energy_is_power_times_hours():
    cost = pricing.flat_cost(30, kyiv(2026, 9, 28, 10, 0), kyiv(2026, 9, 28, 11, 30), 950)
    assert cost.energy_kwh == Decimal("45.000")
    assert cost.amount_minor == 42750  # 427,50 грн


@pytest.mark.parametrize(
    ("seconds", "energy", "amount"),
    [
        (6, "0.018", 17),  # 11 kW * 6 s = 0.018333.. kWh -> 0.018; 17.4166.. коп. -> 17
        (1, "0.003", 3),  # 0.0030555.. kWh -> 0.003; 2.9027.. коп. -> 3
        (0, "0.000", 0),
    ],
)
def test_rounding_half_up(seconds, energy, amount):
    start = kyiv(2026, 9, 28, 10, 0)
    cost = pricing.flat_cost(11, start, start + timedelta(seconds=seconds), 950)
    assert cost.energy_kwh == Decimal(energy)
    assert cost.amount_minor == amount


def test_half_kopiyka_goes_up():
    # 1 kW for 18 s = 0.005 kWh; at 100 коп./кВт·год this is exactly 0.5 коп. -> 1
    start = kyiv(2026, 9, 28, 10, 0)
    assert pricing.flat_cost(1, start, start + timedelta(seconds=18), 100).amount_minor == 1
    # the amount is computed from the exact energy, not from the rounded one
    assert pricing.round_minor(Decimal("0.4999")) == 0
    assert pricing.round_minor(Decimal("0.5")) == 1


def test_empty_or_reversed_interval_costs_nothing():
    start = kyiv(2026, 9, 28, 10, 0)
    assert pricing.flat_cost(30, start, start, 950).amount_minor == 0
    assert pricing.tod_cost(30, start, start - timedelta(minutes=1), DAY_NIGHT, "Europe/Kyiv").amount_minor == 0


def test_session_inside_one_period_has_one_part():
    cost = pricing.tod_cost(30, kyiv(2026, 9, 28, 10, 0), kyiv(2026, 9, 28, 12, 0), DAY_NIGHT, "Europe/Kyiv")
    assert len(cost.parts) == 1
    assert cost.energy_kwh == Decimal("60.000")
    assert cost.amount_minor == 60 * 950


def test_session_across_the_tariff_boundary_is_split_in_two():
    # 22:30-23:30 local: 30 minutes by the day price, 30 minutes by the night price
    cost = pricing.tod_cost(30, kyiv(2026, 9, 28, 22, 30), kyiv(2026, 9, 28, 23, 30), DAY_NIGHT, "Europe/Kyiv")
    assert [(p.price_minor_per_kwh, p.energy_kwh, p.amount_minor) for p in cost.parts] == [
        (950, Decimal("15.000"), 14250),
        (400, Decimal("15.000"), 6000),
    ]
    assert cost.amount_minor == 20250
    assert cost.parts[0].end == cost.parts[1].start == kyiv(2026, 9, 28, 23, 0)  # [start, end): no gap, no overlap


def test_boundary_moment_belongs_to_the_new_period():
    # a session that starts exactly at 23:00:00 is entirely in the night period
    cost = pricing.tod_cost(30, kyiv(2026, 9, 28, 23, 0), kyiv(2026, 9, 28, 23, 30), DAY_NIGHT, "Europe/Kyiv")
    assert [p.price_minor_per_kwh for p in cost.parts] == [400]
    # one second earlier there is a one-second part by the day price
    cost = pricing.tod_cost(30, kyiv(2026, 9, 28, 22, 59, 59), kyiv(2026, 9, 28, 23, 30), DAY_NIGHT, "Europe/Kyiv")
    assert [p.price_minor_per_kwh for p in cost.parts] == [950, 400]
    assert cost.parts[0].end - cost.parts[0].start == timedelta(seconds=1)


def test_session_across_midnight_stays_in_the_night_tariff():
    # 23:30 -> 00:30 of the next calendar day: periods 23-24 and 0-7 have one price, parts are merged
    cost = pricing.tod_cost(30, kyiv(2026, 9, 28, 23, 30), kyiv(2026, 9, 29, 0, 30), DAY_NIGHT, "Europe/Kyiv")
    assert len(cost.parts) == 1
    assert cost.amount_minor == 30 * 400


def test_sum_of_parts_is_the_total():
    cost = pricing.tod_cost(7, kyiv(2026, 9, 28, 6, 13, 7), kyiv(2026, 9, 28, 23, 47, 31), DAY_NIGHT, "Europe/Kyiv")
    assert len(cost.parts) == 3
    assert cost.amount_minor == sum(p.amount_minor for p in cost.parts)
    assert abs(sum(p.energy_kwh for p in cost.parts) - cost.energy_kwh) <= Decimal("0.002")


def test_autumn_shift_night_has_25_hours():
    # 2026-10-25 in Kyiv: 04:00 EEST -> 03:00 EET, the local hour 03 happens twice
    start = datetime(2026, 10, 24, 21, 0, tzinfo=UTC)  # 00:00 local (+03:00)
    end = datetime(2026, 10, 25, 5, 0, tzinfo=UTC)  # 07:00 local (+02:00)
    assert start.astimezone(KYIV).hour == 0 and end.astimezone(KYIV).hour == 7
    cost = pricing.tod_cost(10, start, end, DAY_NIGHT, "Europe/Kyiv")
    assert cost.energy_kwh == Decimal("80.000")  # 8 real hours between local 00:00 and 07:00
    assert cost.amount_minor == 80 * 400


def test_spring_shift_night_has_23_hours():
    # 2027-03-28 in Kyiv: 03:00 EET -> 04:00 EEST, the local hour 03 does not exist
    start = datetime(2027, 3, 27, 22, 0, tzinfo=UTC)  # 00:00 local (+02:00)
    end = datetime(2027, 3, 28, 4, 0, tzinfo=UTC)  # 07:00 local (+03:00)
    assert start.astimezone(KYIV).hour == 0 and end.astimezone(KYIV).hour == 7
    cost = pricing.tod_cost(10, start, end, DAY_NIGHT, "Europe/Kyiv")
    assert cost.energy_kwh == Decimal("60.000")  # only 6 real hours
    assert cost.amount_minor == 60 * 400


def test_the_same_moment_in_utc_and_local_gives_the_same_cost():
    local = pricing.tod_cost(30, kyiv(2026, 9, 28, 22, 30), kyiv(2026, 9, 28, 23, 30), DAY_NIGHT, "Europe/Kyiv")
    utc = pricing.tod_cost(
        30,
        datetime(2026, 9, 28, 19, 30, tzinfo=UTC),
        datetime(2026, 9, 28, 20, 30, tzinfo=UTC),
        DAY_NIGHT,
        "Europe/Kyiv",
    )
    assert local == utc


def test_breakdown_shows_moments_in_the_station_zone():
    cost = pricing.tod_cost(
        30,
        datetime(2026, 9, 28, 19, 30, tzinfo=UTC),
        datetime(2026, 9, 28, 20, 30, tzinfo=UTC),
        DAY_NIGHT,
        "Europe/Kyiv",
    )
    parts = pricing.breakdown(cost, "Europe/Kyiv")
    assert parts[0]["from"] == "2026-09-28T22:30:00+03:00"
    assert parts[0]["to"] == parts[1]["from"] == "2026-09-28T23:00:00+03:00"
    assert parts[1]["to"] == "2026-09-28T23:30:00+03:00"
    assert parts[1]["energy_kwh"] == "15.000"


@pytest.mark.parametrize(
    "periods",
    [
        [Period(0, 7, 400), Period(8, 24, 950)],  # gap 7-8
        [Period(0, 8, 400), Period(7, 24, 950)],  # overlap
        [Period(1, 24, 400)],  # does not start at 0
        [Period(0, 23, 400)],  # does not reach 24
        [],
    ],
)
def test_tariff_must_cover_the_day(periods):
    assert not pricing.covers_day(periods)
    with pytest.raises(ValueError):
        pricing.tod_cost(30, kyiv(2026, 9, 28, 10, 0), kyiv(2026, 9, 28, 11, 0), periods, "Europe/Kyiv")


def test_default_backfill_period_equals_the_flat_price():
    # after the backfill a station has one period 0-24 with the old price: both modes agree
    start, end = kyiv(2026, 9, 28, 22, 30), kyiv(2026, 9, 29, 1, 17, 43)
    flat = pricing.flat_cost(22, start, end, 950)
    tod = pricing.tod_cost(22, start, end, [Period(0, 24, 950)], "Europe/Kyiv")
    assert (tod.energy_kwh, tod.amount_minor) == (flat.energy_kwh, flat.amount_minor)
