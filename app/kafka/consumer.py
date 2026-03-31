"""
Kafka consumer — reads notification events, persists to PostgreSQL,
and triggers real-time delivery via Redis pub/sub.

This is the WRITE PATH of the system:
  Kafka topic → Consumer → PostgreSQL (persist) → Redis pub/sub (fan-out)

Design decisions:
- Runs as a background asyncio task inside the same process as the API.
  In production, you'd run this as a separate service for independent scaling.
- Uses manual commit (enable_auto_commit=False) so we only commit the offset
  AFTER the notification is persisted. If the consumer crashes mid-processing,
  the message gets redelivered — at-least-once delivery guarantee.
- The consumer is idempotent: if a duplicate message arrives (due to redelivery),
  the UUID primary key prevents a duplicate DB insert (IntegrityError is caught).
"""

import json
import logging
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer
from sqlalchemy import select

from app.core.config import get_settings
from app.core.database import async_session_factory
from app.core.redis_client import redis_client, is_online
from app.models.schemas import (
    Notification,
    NotificationStatus,
    NotificationResponse,
    WebSocketMessage,
)

logger = logging.getLogger(__name__)
settings = get_settings()

consumer: AIOKafkaConsumer | None = None


async def start_consumer() -> None:
    """Initialize and start the Kafka consumer."""
    global consumer
    consumer = AIOKafkaConsumer(
        settings.KAFKA_TOPIC,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id=settings.KAFKA_CONSUMER_GROUP,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        # Manual offset commit — we control exactly when offsets advance.
        enable_auto_commit=False,
        # Start from earliest unprocessed message on first run.
        auto_offset_reset="earliest",
    )
    await consumer.start()
    logger.info("Kafka consumer started")


async def stop_consumer() -> None:
    """Graceful shutdown — commits current offsets before closing."""
    global consumer
    if consumer:
        await consumer.stop()
        consumer = None
        logger.info("Kafka consumer stopped")


async def consume_notifications() -> None:
    """
    Main consumer loop — runs forever, processing one message at a time.

    Flow per message:
    1. Deserialize the event from Kafka.
    2. Insert the notification into PostgreSQL.
    3. If the user is online, publish to Redis pub/sub for WebSocket delivery.
    4. Commit the Kafka offset (message won't be redelivered).

    If step 2 fails, the offset is NOT committed → message is reprocessed.
    """
    if not consumer:
        raise RuntimeError("Kafka consumer not initialized")

    try:
        async for msg in consumer:
            try:
                event = msg.value
                logger.debug(f"Consumed event: {event['id']} for user {event['user_id']}")

                # Step 1: Persist to PostgreSQL
                async with async_session_factory() as session:
                    notification = Notification(
                        id=event["id"],
                        user_id=event["user_id"],
                        title=event["title"],
                        message=event["message"],
                        type=event["type"],
                        status=NotificationStatus.PENDING,
                    )
                    session.add(notification)

                    try:
                        await session.commit()
                    except Exception as e:
                        # Idempotency check: if this is a duplicate (same UUID),
                        # the unique constraint on `id` raises IntegrityError.
                        # We catch it and skip — the notification is already persisted.
                        await session.rollback()
                        if "duplicate key" in str(e).lower() or "unique" in str(e).lower():
                            logger.warning(f"Duplicate notification {event['id']}, skipping")
                        else:
                            raise

                    # Step 2: Check presence and attempt real-time delivery
                    user_online = await is_online(event["user_id"])

                    if user_online:
                        # Mark as delivered since user has an active WebSocket
                        notification.status = NotificationStatus.DELIVERED
                        notification.delivered_at = datetime.now(timezone.utc)
                        await session.commit()

                        # Publish to Redis pub/sub channel for this user.
                        # The WebSocket manager subscribes to "notifications:{user_id}"
                        # and pushes the message to all connected tabs/devices.
                        ws_message = WebSocketMessage(
                            event="notification",
                            data=NotificationResponse.model_validate(notification),
                        )
                        await redis_client.publish(
                            f"notifications:{event['user_id']}",
                            ws_message.model_dump_json(),
                        )
                        logger.info(
                            f"Delivered notification {event['id']} to user {event['user_id']}"
                        )
                    else:
                        # User is offline — notification stays PENDING in DB.
                        # When the user reconnects, the WebSocket manager queries
                        # for all pending notifications and delivers them.
                        logger.info(
                            f"User {event['user_id']} offline, notification {event['id']} stored for later"
                        )

                # Step 3: Commit Kafka offset AFTER successful processing.
                # This is the at-least-once guarantee: if we crash before this line,
                # the message will be redelivered on restart.
                await consumer.commit()

            except Exception as e:
                logger.error(f"Error processing message: {e}", exc_info=True)
                # Don't commit offset — message will be retried.
                # In production, add a dead-letter queue after N retries.

    except Exception as e:
        logger.error(f"Consumer loop error: {e}", exc_info=True)
