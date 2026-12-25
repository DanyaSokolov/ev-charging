"""Rules of an accepted request "start the session" (DPC labs 1 and 3). Pure functions."""

import hashlib
import json
import math
import zlib

from .power import ACCEPTED, Decision

TERMINAL = frozenset({"done", "rejected", "failed"})


def final_state(decision: Decision) -> str:
    """rejected - refused by the domain rule (the station limit); failed is set on a processing error."""
    return "done" if decision.decision == ACCEPTED else "rejected"


def slow_call_ms(session_id: str, low_ms: int, high_ms: int) -> int:
    """Duration of the command to the station controller. It depends only on the session id, so a
    repeated run with the same ids waits the same time."""
    return low_ms + zlib.crc32(session_id.encode()) % (high_ms - low_ms + 1)


def retry_after_s(queue_length: int, parallel: int, low_ms: int, high_ms: int) -> int:
    """Retry-After of a 429: the time the queue needs to free one place at the mean slow call."""
    mean_slow_s = (low_ms + high_ms) / 2000
    return max(1, math.ceil(mean_slow_s * (queue_length + 1) / max(1, parallel)))


def body_hash(session_id: str, station_id: str, kw: int) -> str:
    body = {"kw": kw, "session_id": session_id, "station_id": station_id}
    return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()


def same_request(row: dict, station_id: str, kw: int) -> bool:
    return (row["station_id"], row["kw"]) == (station_id, kw)
