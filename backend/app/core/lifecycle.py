"""Readiness state of the process, shared by /ready, the middleware and the shutdown code (О6.3)."""

_draining = False


def start_draining() -> None:
    global _draining
    _draining = True


def is_draining() -> bool:
    return _draining
