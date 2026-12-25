"""Rules of the batch report "energy and revenue by station and hour" (DPC lab 4). Pure functions.

Sums are integers (watt-hours, minor units, minutes): the Spark report and the reference must be
equal exactly; averages are compared with a tolerance. Groups are matched by the key
(station_id, hour), never by the order of rows.
"""

from typing import Any

AVERAGE_TOLERANCE = 1e-9
KEY = ("station_id", "hour")
EXACT = ("zone", "sessions", "energy_wh", "amount_minor", "minutes")
AVERAGES = ("avg_kwh", "avg_minutes")
TOTALS = ("sessions", "energy_wh", "amount_minor")


def row_key(row: dict) -> tuple[str, str]:
    return row["station_id"], row["hour"]


def reference_rows(groups: list[dict], zones: dict[str, str]) -> list[dict]:
    """Report rows from the sums of the groups (station_id, hour). The join with the reference
    table is an inner one: a fact without a station is not in the report. Averages are computed
    from the total sum and the count, not as a mean of partial means."""
    rows = []
    for group in groups:
        zone = zones.get(group["station_id"])
        if zone is None:
            continue
        sessions = group["sessions"]
        rows.append(
            {
                **group,
                "zone": zone,
                "avg_kwh": group["energy_wh"] / sessions / 1000.0,
                "avg_minutes": group["minutes"] / sessions,
            }
        )
    return sorted(rows, key=row_key)


def _differs(report: dict, reference: dict) -> bool:
    if any(report[name] != reference[name] for name in EXACT):
        return True
    return any(
        abs(report[name] - reference[name]) > AVERAGE_TOLERANCE * max(1.0, abs(reference[name])) for name in AVERAGES
    )


def _totals(rows: list[dict]) -> dict[str, int]:
    return {name: sum(row[name] for row in rows) for name in TOTALS}


def compare(report: list[dict], reference: list[dict]) -> dict[str, Any]:
    left = {row_key(row): row for row in report}
    right = {row_key(row): row for row in reference}
    mismatches = [
        {"key": list(key), "report": left[key], "reference": right[key]}
        for key in sorted(left.keys() & right.keys())
        if _differs(left[key], right[key])
    ]
    return {
        "report_groups": len(left),
        "reference_groups": len(right),
        "only_in_report": len(left.keys() - right.keys()),
        "only_in_reference": len(right.keys() - left.keys()),
        "mismatched_groups": len(mismatches),
        "examples": mismatches[:3],
        "totals_report": _totals(report),
        "totals_reference": _totals(reference),
        "average_tolerance": AVERAGE_TOLERANCE,
        "equal": left.keys() == right.keys() and not mismatches,
    }
