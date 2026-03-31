"""
Kafka producer — publishes notification events to the "notifications" topic.

Why Kafka instead of writing directly to PostgreSQL?
1. BACKPRESSURE: A burst of 10K notifications/sec won't overwhelm the DB.
   Kafka absorbs the spike; consumers drain at a sustainable rate.
2. DECOUPLING: The API returns 202 Accepted immediately. The caller doesn't
   wait for DB writes, Redis pub/sub, or WebSocket delivery.
3. REPLAY: If the consumer crashes, unprocessed messages stay in the topic
   and get reprocessed on restart — no data loss.
4. HORIZONTAL SCALING: Adding more consumer instances scales the write path
   independently of the API servers.
"""

import json
import logging
from aiokafka import AIOKafkaProducer
from app.core.config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()

producer: AIOKafkaProducer | None = None


async def start_producer() -> None:
    """
    Initialize the Kafka producer at app startup.
    Called from FastAPI's lifespan handler.
    """
    global producer
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        # Serialize values as JSON bytes. Using UTF-8 encoded JSON
        # keeps messages human-readable in Kafka tooling (kafkacat, etc).
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        # acks="all" waits for all in-sync replicas to confirm the write.
        # This prevents data loss if a broker dies right after receiving
        # the message but before replicating it.
        acks="all",
    )
    await producer.start()
    logger.info("Kafka producer started")


async def stop_producer() -> None:
    """Graceful shutdown — flushes pending messages before closing."""
    global producer
    if producer:
        await producer.stop()
        producer = None
        logger.info("Kafka producer stopped")


async def send_notification_event(event: dict) -> None:
    """
    Publish a notification event to Kafka.

    The event dict contains all fields needed by the consumer to
    persist and deliver the notification. Using the user_id as the
    partition key ensures all notifications for the same user land
    on the same partition — this guarantees ordering per user.
    """
    if not producer:
        raise RuntimeError("Kafka producer not initialized")

    await producer.send_and_wait(
        topic=settings.KAFKA_TOPIC,
        value=event,
        # Partition key: hash(user_id) → deterministic partition assignment.
        # Ordering guarantee: notifications for user X always arrive in order.
        key=event["user_id"].encode("utf-8"),
    )
    logger.debug(f"Published notification event for user {event['user_id']}")
