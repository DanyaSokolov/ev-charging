"""Stable fingerprint of a request body for the idempotency record (Web О2.2)."""

import hashlib
import json
from typing import Any


def fingerprint(payload: Any) -> str:
    """Key order and spaces of the JSON text do not matter."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode()).hexdigest()
