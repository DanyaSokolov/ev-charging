"""Controlled failures (README, section 8).

Put `fault("<place>")` exactly where the failure must happen. With
FAULTS=on and the file /faults/<place> present the process removes the file, writes the
log line `fault.hit` and dies at once: no finally blocks, no graceful shutdown. Docker
restarts it (restart: unless-stopped).

The file is taken by removing it, one atomic operation: of several processes that reach the
place together only one succeeds, the others go on. A separate "exists?" check before the
removal would let two of them pass it and both die.
"""

import os
from datetime import UTC, datetime
from pathlib import Path

from . import config
from .jsonlog import log


def fault(place: str) -> None:
    if not config.FAULTS:
        return
    try:
        (Path(config.FAULT_DIR) / place).unlink()  # once: after the restart the system works normally
    except FileNotFoundError:
        return  # not armed, or another process took it first
    log("fault.hit", place=place, pid=os.getpid())
    try:  # Ray workers write stdout to their own log files: keep one shared record of every hit
        with open(Path(config.FAULT_DIR) / ".hits.log", "a", encoding="utf-8") as hits:
            hits.write(
                f"{datetime.now(UTC).isoformat(timespec='milliseconds')} {config.INSTANCE} pid={os.getpid()} {place}\n"
            )
    except OSError:
        pass
    os._exit(1)
