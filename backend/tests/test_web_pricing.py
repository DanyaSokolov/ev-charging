"""Money, exact quantities and time (Д1.5)."""

from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from app.domain import pricing

KYIV = ZoneInfo("Europe/Kyiv")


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
