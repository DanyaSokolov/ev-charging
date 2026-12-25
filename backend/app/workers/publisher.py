"""Outbox publisher (Web О4.2), a separate process: `python -m app.workers.publisher`.

The process only owns the Kafka producer and the loop; one round of work is
`services.outbox.publish_batch`. The message key is the entity id (or the user id for
notifications): one entity, one partition, one order.
"""

import asyncio
import contextlib

import psycopg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from ..core import background, config, db, kafka
from ..core.jsonlog import log
from ..services import outbox


def _sender(producer: AIOKafkaProducer) -> outbox.Send:
    async def send(topic: str, key: bytes, value: bytes, headers: list[tuple[str, bytes]]) -> None:
        await producer.send_and_wait(topic, key=key, value=value, headers=headers)

    return send


async def _idle(stop: asyncio.Event, seconds: float) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), timeout=seconds)


async def main(stop: asyncio.Event) -> None:
    await db.open_pool(size=2)
    producer = None
    while not stop.is_set():
        try:
            if producer is None:
                producer = await kafka.start_producer()
                log("publisher.connected")
            sent = await outbox.publish_batch(_sender(producer))  # a started batch is finished before the stop
        except (KafkaError, psycopg.Error, OSError, TimeoutError) as exc:
            log("publisher.error", error=type(exc).__name__)
            sent = 0
            await _idle(stop, 1.0)
        if sent == 0:
            await _idle(stop, config.OUTBOX_POLL_S)
    if producer is not None:
        await producer.stop()
    await db.close_pool()


if __name__ == "__main__":
    background.run(main)
