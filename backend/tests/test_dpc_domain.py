"""Pure rules of the DPC part: the power limit, integration, windows, the report, fencing."""

import math
from datetime import UTC, datetime, timedelta

import pytest

from app.domain import balancing, fencing, histogram, integrate, power, session_start, windows
from app.domain import report as report_rules
from app.domain.integrate import Model

P_MAX, TAU = 150.0, 0.5
EXACT = P_MAX * TAU * math.log(3)  # the integral over [0, 1] h, kWh


# ---- the shared resource ------------------------------------------------------------------------


def test_start_is_accepted_up_to_the_limit_inclusive():
    assert power.decide(150, 139, 11).decision == power.ACCEPTED
    assert power.decide(150, 140, 11) == power.Decision(power.REJECTED, power.LIMIT_EXCEEDED)


def test_invariant_needs_both_equality_and_the_limit():
    assert power.invariant_ok(150, 143, 143)
    assert not power.invariant_ok(150, 143, 165)  # lost updates: sessions took more than allocated
    assert not power.invariant_ok(150, 165, 165)  # consistent, but over the limit


def test_slow_call_is_reproducible_and_inside_the_range():
    values = {session_start.slow_call_ms(f"s-{i}", 200, 800) for i in range(500)}
    assert min(values) >= 200 and max(values) <= 800 and len(values) > 100
    assert session_start.slow_call_ms("s-1", 200, 800) == session_start.slow_call_ms("s-1", 200, 800)


def test_body_hash_and_final_state():
    assert session_start.body_hash("s", "st", 7) == session_start.body_hash("s", "st", 7)
    assert session_start.body_hash("s", "st", 7) != session_start.body_hash("s", "st", 8)
    assert session_start.final_state(power.Decision(power.ACCEPTED)) == "done"
    assert session_start.final_state(power.Decision(power.REJECTED, power.LIMIT_EXCEEDED)) == "rejected"
    assert session_start.retry_after_s(queue_length=50, parallel=4, low_ms=200, high_ms=800) == 7


# ---- integration --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("n", "workers", "method"), [(10, 3, "midpoint"), (1000, 4, "trapezoid"), (1000, 3, "simpson")]
)
def test_split_covers_the_interval_without_gaps_and_overlaps(n, workers, method):
    ranges = integrate.split(n, workers, method)
    assert ranges[0][0] == 0 and ranges[-1][1] == n
    assert all(ranges[k][1] == ranges[k + 1][0] for k in range(workers - 1))
    if method == "simpson":
        assert all(lo % 2 == 0 for lo, _ in ranges)


@pytest.mark.parametrize("method", ["midpoint", "trapezoid", "simpson"])
@pytest.mark.parametrize("workers", [1, 2, 4])
def test_local_sums_add_up_to_the_reference(method, workers):
    n = 20_000
    model = Model(0.0, 1.0 / n, P_MAX, TAU)
    parts = [integrate.part_sum(method, model, lo, hi) for lo, hi in integrate.split(n, workers, method)]
    assert math.fsum(parts) == pytest.approx(EXACT, rel=integrate.RELATIVE_TOLERANCE)
    assert integrate.reference(0.0, 1.0, P_MAX, TAU) == pytest.approx(EXACT, rel=1e-15)


@pytest.mark.parametrize(("method", "ratio"), [("midpoint", 4), ("trapezoid", 4), ("simpson", 16)])
def test_error_ratio_shows_the_order_of_the_method(method, ratio):
    def error(n: int) -> float:
        return abs(integrate.part_sum(method, Model(0.0, 1.0 / n, P_MAX, TAU), 0, n) - EXACT)

    assert error(200) / error(400) == pytest.approx(ratio, rel=0.02)


def test_summation_orders_agree_and_cancel_gives_no_result():
    model = Model(0.0, 1.0 / 5000, P_MAX, TAU)
    values = [integrate.part_sum("midpoint", model, 0, 5000, order) for order in ("forward", "reverse", "kahan")]
    assert max(values) - min(values) < 1e-10

    class Cancelled:
        @staticmethod
        def is_set() -> bool:
            return True

    assert integrate.part_sum("midpoint", model, 0, 5000, cancel=Cancelled()) is None


def test_cross_field_rules_of_the_request():
    assert integrate.parameter_error(0, 1, 100, "midpoint", "local") is None
    assert integrate.parameter_error(1, 1, 100, "midpoint", "local")
    assert integrate.parameter_error(0, 1, 101, "simpson", "local")
    assert integrate.parameter_error(0, 1, 100, "trapezoid", "lock")


def test_histogram_does_not_depend_on_the_number_of_parts():
    whole = histogram.count_part(0, 3000, 19, 10.0)
    parts = [histogram.count_part(lo, hi, 19, 10.0) for lo, hi in ((0, 700), (700, 1900), (1900, 3000))]
    assert histogram.merge(parts) == whole
    assert sum(histogram.labelled(whole, 10.0).values()) == 3000


# ---- windows of the stream ----------------------------------------------------------------------

START = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)


def event(event_id: str, station: str, minute: int, kw: float) -> dict:
    moment = windows.iso(START + timedelta(minutes=minute))
    return {"event_id": event_id, "station_id": station, "power_kw": kw, "event_time": moment}


def test_window_is_the_average_of_minute_sums_not_a_plain_sum():
    events = [event(f"a{m}", "st-1", m, 10.0) for m in range(5)] + [event(f"b{m}", "st-1", m, 5.0) for m in range(5)]
    events.append(event("tick", windows.TICK, 60, 0.0))
    rows, watermark = windows.final_windows(windows.minute_sums(events, dedup=True), watermark_minutes=2)
    full = next(row for row in rows if row["window_start"] == "2026-12-01T10:00:00.000Z")
    assert (full["avg_kw"], full["minutes"], full["window_end"]) == (15.0, 5, "2026-12-01T10:05:00.000Z")
    assert watermark == START + timedelta(minutes=58)
    assert all(row["station_id"] != windows.TICK for row in rows)


def test_duplicate_is_ignored_only_with_dedup():
    events = [event("e1", "st-1", 0, 10.0), event("e1", "st-1", 0, 10.0)]
    assert windows.minute_sums(events, dedup=True).sums == {("st-1", START): 10.0}
    assert windows.minute_sums(events, dedup=True).duplicates == 1
    assert windows.minute_sums(events, dedup=False).sums == {("st-1", START): 20.0}


def test_window_is_final_only_when_the_watermark_passed_its_end():
    events = [event("e1", "st-1", 0, 10.0), event("e2", "st-1", 7, 10.0)]  # max event 10:07
    starts = {row["window_start"] for row in windows.final_windows(windows.minute_sums(events, True), 2)[0]}
    # watermark 10:05: the window [10:00, 10:05) is final (end <= watermark), [10:03, 10:08) is not
    assert "2026-12-01T10:00:00.000Z" in starts and "2026-12-01T10:03:00.000Z" not in starts


# ---- the report ---------------------------------------------------------------------------------


def group(station: str, hour: str, sessions: int, energy: int) -> dict:
    sums = {"sessions": sessions, "energy_wh": energy, "amount_minor": energy, "minutes": 60}
    return {"station_id": station, "hour": hour, **sums}


def test_reference_is_an_inner_join_with_averages_from_totals():
    groups = [group("st-1", "h1", 4, 10_000), group("st-unknown", "h1", 1, 5)]
    rows = report_rules.reference_rows(groups, {"st-1": "city"})
    assert [row["station_id"] for row in rows] == ["st-1"]
    assert (rows[0]["zone"], rows[0]["avg_kwh"], rows[0]["avg_minutes"]) == ("city", 2.5, 15.0)


def test_compare_matches_by_key_and_is_exact_for_integers():
    groups = [group("st-1", "h1", 4, 10_000), group("st-1", "h2", 2, 500)]
    reference = report_rules.reference_rows(groups, {"st-1": "city"})
    assert report_rules.compare(list(reversed(reference)), reference)["equal"]
    changed = [{**reference[0], "energy_wh": 10_001}, reference[1]]
    result = report_rules.compare(changed, reference)
    assert not result["equal"] and result["mismatched_groups"] == 1
    assert not report_rules.compare(reference[:1], reference)["equal"]


# ---- fencing ------------------------------------------------------------------------------------


def test_registration_accepts_only_a_newer_generation():
    current = {"generation": 7, "owner": "coordinator-a"}
    assert fencing.registration(None, "coordinator-a", 3) == fencing.Registration(True, None, new=True)
    assert fencing.registration(current, "coordinator-b", 9).new
    assert fencing.registration(current, "coordinator-a", 7) == fencing.Registration(True, None, new=False)
    assert fencing.registration(current, "coordinator-b", 7).reason == fencing.TAKEN
    assert fencing.registration(current, "coordinator-b", 5).reason == fencing.STALE


def test_write_is_accepted_only_from_the_current_generation():
    assert fencing.write_refusal(7, 7) is None
    assert fencing.write_refusal(7, 5) == fencing.STALE
    assert fencing.write_refusal(7, 9) == fencing.UNREGISTERED
    assert fencing.write_refusal(None, 1) == fencing.UNREGISTERED


def record(seq: int, kind: str, generation: int, accepted: bool = True, total: int = 200) -> dict:
    outcome = {"accepted": accepted, "station_sum_after": total, "station_limit": 200}
    return {"seq": seq, "kind": kind, "owner": "c", "generation": generation, **outcome}


def test_history_check_finds_a_stale_write_and_an_exceeded_limit():
    clean = [record(1, "register", 4), record(2, "write", 4), record(3, "register", 6)]
    clean.append(record(4, "write", 4, accepted=False))
    assert fencing.check_history("st", clean)["ok"]
    broken = [*clean, record(5, "write", 4, total=240)]
    result = fencing.check_history("st", broken)
    assert not result["ok"] and not result["no_stale_accepted"] and not result["invariant_ok"]
    assert (result["max_station_sum"], result["rejected_writes"], result["registered_generations"]) == (240, 1, [4, 6])


def test_plan_moves_the_priority_and_decreases_before_the_increase():
    def posts(*limits: int) -> list[dict]:
        return [{"post_id": f"p{i}", "limit_kw": limit} for i, limit in enumerate(limits, start=1)]

    first = balancing.next_plan(posts(50, 50, 50, 50))
    assert first.target == "p2" and first.decreases == [("p1", 40), ("p3", 40), ("p4", 40)]
    following = balancing.next_plan(posts(40, 40, 40, 80))
    assert following.target == "p1" and following.decreases == [("p4", 40)]
    assert balancing.next_plan(posts(40, 40, 40, 40)).target == "p4"
