"""Domain events: type names and the CloudEvents 1.0 envelope (Web О4.2, Д4.1). Pure code."""

import json
import uuid
from datetime import UTC, datetime
from typing import Any

SOURCE = "/ev-charging/api"
PREFIX = "ua.nure.evcharging."

DOMAIN_TOPIC = "domain-events"
NOTIFICATIONS_TOPIC = "notifications"

SESSION_CREATED = PREFIX + "session.created.v1"
SESSION_CANCELLED = PREFIX + "session.cancelled.v1"
CHARGING_REQUESTED = PREFIX + "charging.requested.v1"
CHARGING_STARTED = PREFIX + "charging.started.v1"
CHARGING_FAILED = PREFIX + "charging.failed.v1"
CHARGING_FINISHED_V1 = PREFIX + "charging.finished.v1"
CHARGING_FINISHED_V2 = PREFIX + "charging.finished.v2"
NOTIFICATION = PREFIX + "notification.v1"
SESSION_REVOKED = PREFIX + "auth.session-revoked.v1"


def envelope(event_type: str, entity_id: str, entity_version: int, data: dict[str, Any]) -> dict[str, Any]:
    """A new event with a stable id; `entityversion` is an extension attribute."""
    return {
        "specversion": "1.0",
        "id": str(uuid.uuid4()),
        "source": SOURCE,
        "type": event_type,
        "subject": entity_id,
        "time": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "datacontenttype": "application/json",
        "entityversion": entity_version,
        "data": data,
    }


def parse(raw: bytes) -> dict[str, Any] | None:
    """An envelope from the broker, or None when the message is not a CloudEvents JSON object."""
    try:
        event = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(event, dict) or not isinstance(event.get("data"), dict):
        return None
    if not all(isinstance(event.get(name), str) for name in ("id", "type")):
        return None
    try:
        uuid.UUID(event["id"])
    except ValueError:
        return None
    return event
