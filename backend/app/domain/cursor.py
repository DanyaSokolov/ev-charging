"""Opaque cursor of a list ordered by the pair (created_at, id) (Web О1.5)."""

import base64
import binascii
import json
from datetime import datetime


class BadCursor(ValueError):
    pass


def encode_cursor(created_at: datetime, row_id: str) -> str:
    raw = json.dumps({"t": created_at.isoformat(), "id": row_id}, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        data = json.loads(raw)
        moment = datetime.fromisoformat(data["t"])
        row_id = data["id"]
    except (ValueError, KeyError, TypeError, binascii.Error) as exc:
        raise BadCursor("cursor is damaged") from exc
    if not isinstance(row_id, str) or moment.tzinfo is None:
        raise BadCursor("cursor is damaged")
    return moment, row_id
