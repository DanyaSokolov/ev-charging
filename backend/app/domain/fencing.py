"""Fencing of the coordinated role "power balancer" (DPC lab 6). Pure rules of the resource.

The generation of an owner is the etcd revision at which it took the role: every new owner has a
larger one. The resource accepts a write only from the largest registered generation.
"""

from dataclasses import dataclass
from typing import Any

STALE = "stale-generation"
UNREGISTERED = "unregistered-generation"
TAKEN = "generation-taken"


@dataclass(frozen=True)
class Registration:
    accepted: bool
    reason: str | None
    new: bool  # True: the generation is not registered yet and must be stored


def registration(current: dict | None, owner: str, generation: int) -> Registration:
    """`current` is the largest registered generation with its owner, or None."""
    if current is None or generation > current["generation"]:
        return Registration(True, None, new=True)
    if generation < current["generation"]:
        return Registration(False, STALE, new=False)
    if owner == current["owner"]:
        return Registration(True, None, new=False)  # a plain repeat of the same registration
    return Registration(False, TAKEN, new=False)


def write_refusal(current_generation: int | None, generation: int) -> str | None:
    """Why the resource refuses a write of `generation`; None means the writer is the current owner."""
    if current_generation is None or generation > current_generation:
        return UNREGISTERED
    if generation < current_generation:
        return STALE
    return None


def check_history(station_id: str, rows: list[dict]) -> dict[str, Any]:
    """The whole history of a station in the order of the resource (seq): the invariant after every
    accepted write and no accepted write of an old generation after a newer one was registered."""
    newest: int | None = None  # the largest generation registered so far
    registered, stale, over_limit = [], [], []
    writes = rejected = max_sum = 0
    for row in rows:
        if row["kind"] == "register":
            if row["accepted"]:
                registered.append(row["generation"])
                newest = row["generation"] if newest is None else max(newest, row["generation"])
            continue
        writes += 1
        if not row["accepted"]:
            rejected += 1
            continue
        witness = {"seq": row["seq"], "owner": row["owner"], "generation": row["generation"]}
        if newest is not None and row["generation"] < newest:
            stale.append({**witness, "newest_registered": newest})
        max_sum = max(max_sum, row["station_sum_after"])
        if row["station_sum_after"] > row["station_limit"]:
            over_limit.append({**witness, "sum": row["station_sum_after"], "limit": row["station_limit"]})
    return {
        "station_id": station_id,
        "records": len(rows),
        "writes": writes,
        "accepted_writes": writes - rejected,
        "rejected_writes": rejected,
        "registered_generations": registered,
        "max_station_sum": max_sum,
        "invariant_ok": not over_limit,
        "no_stale_accepted": not stale,
        "over_limit": over_limit[:5],
        "stale_accepted": stale[:5],
        "ok": not over_limit and not stale,
    }
