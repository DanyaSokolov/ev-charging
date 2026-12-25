"""The Kafka topic of charger telemetry read as a finite set (DPC lab 5, the batch pass)."""

import json

from aiokafka import AIOKafkaConsumer

from ..core import config

POLL_TIMEOUT_MS = 5000


async def read_all(topic: str) -> list[dict]:
    """All events of the topic in delivery order (per partition), read up to the current end.
    No consumer group and no commits: every call reads the topic from the beginning."""
    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers=config.KAFKA_BOOTSTRAP, enable_auto_commit=False, auto_offset_reset="earliest"
    )
    await consumer.start()
    try:
        partitions = sorted(consumer.assignment(), key=lambda tp: tp.partition)
        await consumer.seek_to_beginning(*partitions)
        ends = await consumer.end_offsets(partitions)
        return await _read_until(consumer, {tp: end for tp, end in ends.items() if end > 0})
    finally:
        await consumer.stop()


async def _read_until(consumer: AIOKafkaConsumer, ends: dict) -> list[dict]:
    events: list[dict] = []
    while ends:
        batches = await consumer.getmany(*ends, timeout_ms=POLL_TIMEOUT_MS)
        if not any(batches.values()):
            raise TimeoutError("no messages before the end of the topic")
        for partition, messages in batches.items():
            events.extend(event for message in messages if (event := _event(message.value)) is not None)
            if messages[-1].offset + 1 >= ends[partition]:
                del ends[partition]
    return events


def _event(value: bytes | None) -> dict | None:
    try:
        event = json.loads(value)
    except TypeError, ValueError:
        return None  # not JSON: not an event of the card
    return event if isinstance(event, dict) else None
