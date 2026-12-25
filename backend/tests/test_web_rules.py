"""Pure rules with a controlled clock (Д1.1) and small protocol rules (Д1.4)."""

from datetime import UTC, datetime, timedelta, timezone

import pytest

from app.core import tracing
from app.domain import cursor as paging
from app.domain import fingerprint
from app.domain import session_rules as rules

EXPIRES = datetime(2026, 9, 28, 10, 15, 0, tzinfo=UTC)


def test_can_start_until_the_last_microsecond():
    assert rules.can_start(EXPIRES - timedelta(microseconds=1), "held", EXPIRES)


def test_cannot_start_exactly_at_expires_at():
    # the interval is [created_at, expires_at): the boundary itself is already late
    assert not rules.can_start(EXPIRES, "held", EXPIRES)
    assert rules.is_expired(EXPIRES, "held", EXPIRES)


def test_same_moment_in_another_offset_is_compared_as_a_moment():
    # 13:15+03:00 and 10:15Z are one moment; comparing the texts would say otherwise
    kyiv_summer = timezone(timedelta(hours=3))
    same = datetime(2026, 9, 28, 13, 15, 0, tzinfo=kyiv_summer)
    assert same == EXPIRES
    assert not rules.can_start(same, "held", EXPIRES)
    assert rules.can_start(same - timedelta(seconds=1), "held", EXPIRES)


@pytest.mark.parametrize("status", ["charging", "finished", "expired", "cancelled"])
def test_only_a_held_session_can_start(status):
    assert not rules.can_start(EXPIRES - timedelta(minutes=5), status, EXPIRES)


def test_transitions_follow_the_diagram():
    assert rules.can_transition("held", "charging")
    assert rules.can_transition("held", "expired")
    assert rules.can_transition("held", "cancelled")
    assert rules.can_transition("charging", "finished")
    assert not rules.can_transition("charging", "cancelled")
    assert not rules.can_transition("finished", "charging")
    assert not rules.can_transition("expired", "held")


def test_fingerprint_ignores_key_order_and_spaces():
    assert fingerprint.fingerprint({"kw": 30, "connector_id": "c-1"}) == fingerprint.fingerprint(
        {"connector_id": "c-1", "kw": 30}
    )
    assert fingerprint.fingerprint({"kw": 30, "connector_id": "c-1"}) != fingerprint.fingerprint(
        {"kw": 31, "connector_id": "c-1"}
    )


def test_cursor_round_trip_and_damage():
    moment = datetime(2026, 9, 28, 10, 0, 0, 123456, tzinfo=UTC)
    cursor = paging.encode_cursor(moment, "abc")
    assert paging.decode_cursor(cursor) == (moment, "abc")
    for damaged in ("", "!!!", "e30", cursor[:-4], "eyJ0IjoiMjAyNiIsImlkIjoxfQ"):
        with pytest.raises(paging.BadCursor):
            paging.decode_cursor(damaged)


def test_traceparent_is_validated():
    good = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    assert tracing.trace_id(good) == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert tracing.trace_id(None) is None
    assert tracing.trace_id("garbage") is None
    assert tracing.trace_id("00-" + "0" * 32 + "-00f067aa0ba902b7-01") is None  # all-zero trace-id is invalid
    assert tracing.trace_id("00-4bf92f3577b34da6a3ce929d0e0e4736-" + "0" * 16 + "-01") is None
    assert tracing.trace_id("ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01") is None
    assert tracing.trace_id("00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01") is None  # must be lowercase
