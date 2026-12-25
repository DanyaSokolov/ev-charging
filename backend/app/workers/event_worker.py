"""Event handler (Web О4.3), a separate process: `python -m app.workers.event_worker` (group `worker`).

The process owns the Kafka consumer and the HTTP clients; what to do with an event is decided by
`services.charging.handle`. The offset is committed to the broker only after the local
transaction of the event, one message at a time.
"""

import asyncio
import json

import psycopg
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError
from aiokafka.structs import ConsumerRecord

from ..clients import platform, station_controller
from ..core import background, config, db, kafka
from ..core.jsonlog import log
from ..core.tracing import trace_id
from ..domain import events
from ..services import charging


async def _handle(record: ConsumerRecord, clients: charging.Clients, stop: asyncio.Event) -> None:
    event = events.parse(record.value)
    if event is None:
        log("worker.skipped", reason="not a CloudEvents JSON object", partition=record.partition, offset=record.offset)
        return
    headers = {name: value.decode(errors="replace") for name, value in record.headers}
    trace = {"traceparent": headers["traceparent"]} if trace_id(headers.get("traceparent")) else {}
    await charging.handle(event, clients, trace, stop)


async def _consume(consumer: AIOKafkaConsumer, clients: charging.Clients, stop: asyncio.Event) -> None:
    await consumer.start()
    log("worker.connected", group=config.GROUP_ID)
    while not stop.is_set():  # after SIGTERM no new message is taken
        batch = await consumer.getmany(timeout_ms=500, max_records=1)
        for records in batch.values():
            for record in records:
                await _handle(record, clients, stop)
                await consumer.commit()  # only after the local commit


async def main(stop: asyncio.Event) -> None:
    await db.open_pool(size=2)
    async with platform.client() as dpc, station_controller.client() as controller:
        clients = charging.Clients(dpc, controller)
        while not stop.is_set():
            consumer = kafka.consumer(events.DOMAIN_TOPIC, config.GROUP_ID)
            try:
                await _consume(consumer, clients, stop)
            except background.Stopping:
                log("worker.stopping", note="current message is not acknowledged and will be delivered again")
            except (KafkaError, psycopg.Error, OSError, TimeoutError, json.JSONDecodeError) as exc:
                log("worker.error", error=type(exc).__name__)
                await asyncio.sleep(2)
            finally:
                await consumer.stop()
    await db.close_pool()


if __name__ == "__main__":
    background.run(main)
