"""Thin helpers over Kafka (aiokafka) for the publisher, the handler and the gateways."""

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from . import config


async def start_producer() -> AIOKafkaProducer:
    """acks="all": send_and_wait() returns after the broker stored the message (О4.2 relies on this)."""
    producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP, acks="all", enable_idempotence=True)
    await producer.start()
    return producer


def consumer(topic: str, group_id: str) -> AIOKafkaConsumer:
    """Offsets are committed by the caller, only after the effect of a message is committed."""
    return AIOKafkaConsumer(
        topic,
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_interval_ms=600_000,
    )
