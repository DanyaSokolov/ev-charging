"""W3C Trace Context: the trace id of a valid `traceparent` header (Web Д1.4, Д4.3)."""

import re

_TRACEPARENT = re.compile(r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")


def trace_id(traceparent: str | None) -> str | None:
    """Returns trace-id only for a valid header; anything else is not logged."""
    if not traceparent:
        return None
    match = _TRACEPARENT.match(traceparent.strip())
    if not match:
        return None
    version, trace, parent, _flags = match.groups()
    if version == "ff" or trace == "0" * 32 or parent == "0" * 16:
        return None
    return trace
