"""The rule of the shared resource station_power: allocated power never exceeds the station limit.

Pure functions: the effect receiver (services/power.py) reads the numbers inside its critical
section and asks this module for the decision.
"""

from dataclasses import dataclass

ACCEPTED = "accepted"
REJECTED = "rejected"
LIMIT_EXCEEDED = "limit-exceeded"


@dataclass(frozen=True)
class Decision:
    decision: str  # accepted | rejected
    reason: str | None = None
    duplicate: bool = False  # True: the effect had been applied before, the stored decision is returned


def decide(limit_kw: int, allocated_kw: int, kw: int) -> Decision:
    """A session start of `kw` is accepted only if the station stays within its limit."""
    if allocated_kw + kw > limit_kw:
        return Decision(REJECTED, LIMIT_EXCEEDED)
    return Decision(ACCEPTED)


def invariant_ok(limit_kw: int, allocated_kw: int, sessions_kw: int) -> bool:
    """allocated_kw equals the power of the accepted, not yet released session starts and fits the limit."""
    return allocated_kw == sessions_kw and sessions_kw <= limit_kw
