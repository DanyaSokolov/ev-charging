"""Start of the HTTP processes with a graceful shutdown (О6.3): `python -m app.core.serve app.main_web:app`.

uvicorn alone closes the listener at once on SIGTERM. Here the first SIGTERM only switches the
process to draining: /ready answers 503 and the gateway starts closing its WebSocket
connections with code 1012. After DRAIN_DELAY_S the listener is closed, so no new work can
arrive (nginx connects to the other instance), and the requests that already started finish
within GRACEFUL_TIMEOUT_S. The readiness flag is a signal for the balancer; closing the
listener is the mechanism that actually stops new work.
"""

import sys
import threading
from types import FrameType

import uvicorn

from . import config, lifecycle
from .jsonlog import log


class DrainingServer(uvicorn.Server):
    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        if lifecycle.is_draining():
            return  # a second signal changes nothing: the timer below is already running
        lifecycle.start_draining()
        log("shutdown.signal", signal=sig, drain_delay_s=config.DRAIN_DELAY_S)
        timer = threading.Timer(config.DRAIN_DELAY_S, self._stop_accepting, args=(sig, frame))
        timer.daemon = True
        timer.start()

    def _stop_accepting(self, sig: int, frame: FrameType | None) -> None:
        log("shutdown.listener_closed", graceful_timeout_s=config.GRACEFUL_TIMEOUT_S)
        super().handle_exit(sig, frame)


def main() -> None:
    target = sys.argv[1] if len(sys.argv) > 1 else "app.main_web:app"
    server = DrainingServer(
        uvicorn.Config(
            target,
            host="0.0.0.0",
            port=8000,
            access_log=False,
            log_level="warning",
            timeout_graceful_shutdown=config.GRACEFUL_TIMEOUT_S,
            ws_ping_interval=20,
            ws_ping_timeout=20,
        )
    )
    server.run()


if __name__ == "__main__":
    main()
