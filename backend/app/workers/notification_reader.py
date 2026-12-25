"""Background task of a gateway: reads the topic `notifications` in the gateway's OWN consumer
group, so every gateway receives every message (Web О5.2)."""

import asyncio
import contextlib

from ..core import config, kafka
from ..core.jsonlog import log
from ..domain import events
from ..services import realtime


async def read_forever() -> None:
    """Keep reading even if the broker is not up yet or restarts."""
    while True:
        consumer = kafka.consumer(events.NOTIFICATIONS_TOPIC, config.GROUP_ID)
        try:
            await consumer.start()
            log("gateway.reader_connected", group=config.GROUP_ID)
            async for record in consumer:
                await realtime.on_event(record.value)
                await consumer.commit()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log("gateway.reader_error", error=type(exc).__name__)
            await asyncio.sleep(2)
        finally:
            with contextlib.suppress(Exception):
                await consumer.stop()
