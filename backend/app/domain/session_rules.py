"""Pure rules of a charge session: states, transitions and the time rule (Web О1.1, Д1.1).

No database, no clock, no environment: every function that depends on time receives the current
moment as a parameter, so the tests set it freely (tests/test_web_rules.py).
"""

from datetime import datetime

ACTIVE = ("held", "charging")
FINAL = ("finished", "expired", "cancelled")

# allowed transitions (README, the state diagram)
TRANSITIONS: dict[str, tuple[str, ...]] = {
    "held": ("charging", "expired", "cancelled"),
    "charging": ("finished",),
    "finished": (),
    "expired": (),
    "cancelled": (),
}


def can_transition(old: str, new: str) -> bool:
    return new in TRANSITIONS.get(old, ())


def can_start(now: datetime, status: str, expires_at: datetime) -> bool:
    """The time rule of the card: the driver must connect before expires_at; [created, expires)."""
    return status == "held" and now < expires_at


def is_expired(now: datetime, status: str, expires_at: datetime) -> bool:
    return status == "held" and now >= expires_at
