"""The window rule of the stream panel (DPC lab 5): average total power of a station.

Shared with spark/jobs/stream.py:
  * event time, UTC; windows [start, end) counted from the Unix epoch;
  * step 1: the sum of power_kw of all posts of a station for a measurement minute;
    step 2: the average of these sums in a sliding window of 5 minutes with a step of 1 minute
    (a plain sum of all measurements of five minutes would not be the power of the station);
  * duplicates: the first event with an event_id counts, later copies are ignored;
  * a window is final when window_end <= max event time - allowed lateness (the watermark);
  * the tick event moves the watermark and is not a measurement.
The batch pass does not drop late events: it sees the whole set at once.
"""

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

MINUTE = timedelta(minutes=1)
WINDOW_MINUTES = 5
WINDOW_TEXT = "5 minutes, step 1 minute"
TICK = "tick"


def iso(moment: datetime) -> str:
    """ISO 8601, UTC with Z and milliseconds: the time format of the card."""
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass
class MinuteSums:
    """Step 1: total power of a station for every measurement minute."""

    sums: dict[tuple[str, datetime], float] = field(default_factory=dict)
    counted: int = 0
    duplicates: int = 0
    max_event: datetime | None = None


def minute_sums(events: list[dict], dedup: bool) -> MinuteSums:
    result = MinuteSums()
    seen: set[str] = set()
    for event in events:
        try:
            moment = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
            event_id, station, power = event["event_id"], event["station_id"], float(event["power_kw"])
        except KeyError, ValueError, AttributeError, TypeError:
            continue  # not an event of the card
        if result.max_event is None or moment > result.max_event:
            result.max_event = moment  # a duplicate and the tick move the watermark as well
        if dedup and event_id in seen:
            result.duplicates += 1
            continue
        seen.add(event_id)
        if station == TICK:
            continue
        key = (station, moment.replace(second=0, microsecond=0))
        result.sums[key] = result.sums.get(key, 0.0) + power
        result.counted += 1
    return result


def sliding_windows(sums: dict[tuple[str, datetime], float]) -> dict[tuple[str, datetime], list[float]]:
    """Step 2: a minute belongs to WINDOW_MINUTES sliding windows; the key is (station, window start)."""
    windows: dict[tuple[str, datetime], list[float]] = {}
    for (station, minute), total in sums.items():
        for back in range(WINDOW_MINUTES):
            windows.setdefault((station, minute - back * MINUTE), []).append(total)
    return windows


def final_windows(sums: MinuteSums, watermark_minutes: int) -> tuple[list[dict], datetime | None]:
    """-> (final windows ordered by station and start, the watermark)."""
    if sums.max_event is None:
        return [], None
    watermark = sums.max_event - timedelta(minutes=watermark_minutes)
    rows = []
    for (station, start), values in sorted(sliding_windows(sums.sums).items()):
        end = start + WINDOW_MINUTES * MINUTE
        if end <= watermark:
            rows.append(
                {
                    "station_id": station,
                    "window_start": iso(start),
                    "window_end": iso(end),
                    "avg_kw": sum(values) / len(values),
                    "minutes": len(values),
                }
            )
    return rows, watermark
