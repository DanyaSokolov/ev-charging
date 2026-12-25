import json
import logging
import sys
from datetime import UTC, datetime

from . import config

# the libraries write plain text lines; the journal of this project is JSON only
logging.getLogger("aiokafka").setLevel(logging.CRITICAL)


def log(event: str, **fields: object) -> None:
    line = {
        "time": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "instance": config.INSTANCE,
        "event": event,
    }
    line.update(fields)
    sys.stdout.write(json.dumps(line, ensure_ascii=False, default=str) + "\n")
    sys.stdout.flush()
