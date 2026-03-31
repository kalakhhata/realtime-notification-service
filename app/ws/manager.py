"""
WebSocket Connection Manager — handles client connections, presence,
Redis pub/sub subscription, and offline notification delivery.

Architecture:
- Each connected client gets a dedicated Redis pub/sub subscription
  on the channel "notifications:{user_id}".
- When the Kafka consumer publishes a notification to Redis, ALL WebSocket
  servers that have that user connected will receive it and push to the client.
  This is how we achieve horizontal scaling — multiple API servers can each
  hold a subset of WebSocket connections, and Redis pub/sub fans out to all of them.

Why Redis pub/sub instead of direct WebSocket push from the consumer?
- The Kafka consumer might run on a different machine than the one holding
  the user's WebSocket connection. Redis pub/sub bridges this gap.
- A single user might have multiple devices/tabs connected to different servers.
  Redis pub/sub delivers to ALL of them.

Connection lifecycle:
  1. Client connects → stored in local dict + marked online in Redis
  2. Background task subscribes to Redis pub/sub channel for this user
  3. On message → push to WebSocket
  4. On disconnect → remove from dict + mark offline in Redis
  5. On reconnect → deliver any PENDING notifications from PostgreSQL
"""

import asyncio
import json
import logging
from datetime import datetime, timezone

from fastapi import WebSocket, WebSocketDisconnect
from sqlalchemy import select, update

from app.core.redis_client import (
    redis_pubsub,
    mark_online,
    mark_offline,
    refresh_presence,
)
from app.core.database import async_session_factory
from app.models.schemas import (
    Notification,
    NotificationStatus,
    NotificationResponse,
    WebSocketMessage,
)

logger = logging.getLogger(__name__)


class ConnectionManager:
    """
    Manages WebSocket connections for all users on this server instance.

    Thread safety note: FastAPI processes WebSocket connections on the asyncio
    event loop (single-threaded), so dict operations are safe without locks.
    If we moved to multi-process (uvicorn workers > 1), each process would
    have its own ConnectionManager, and Redis pub/sub handles cross-process fan-out.
    """

    def __init__(self):
        # user_id → list of WebSocket connections (supports multiple tabs/devices)
        self._connections: dict[str, list[WebSocket]] = {}
        # user_id → asyncio.Task running the Redis subscription listener
        self._subscription_tasks: dict[str, asyncio.Task] = {}

    @property
    def active_connections(self) -> dict[str, list[WebSocket]]:
        return self._connections

    async def connect(self, user_id: str, websocket: WebSocket) -> None:
        """
        Accept a new WebSocket connection and set up delivery pipeline.

        Steps:
        1. Accept the WebSocket handshake.
        2. Add to local connection registry.
        3. Mark user as online in Redis (with TTL-based presence).
        4. Start Redis pub/sub listener if this is the first connection for this user.
        5. Deliver any notifications that arrived while the user was offline.
        """
        await websocket.accept()

        if user_id not in self._connections:
            self._connections[user_id] = []
        self._connections[user_id].append(websocket)

        await mark_online(user_id)
        logger.info(f"User {user_id} connected (total connections: {len(self._connections[user_id])})")

        # Only start one Redis subscription per user, regardless of how many
        # tabs/devices are connected — the listener fans out locally.
        if user_id not in self._subscription_tasks:
            task = asyncio.create_task(self._subscribe_to_channel(user_id))
            self._subscription_tasks[user_id] = task

        # Deliver pending notifications that accumulated while offline.
        await self._deliver_pending(user_id, websocket)

    async def disconnect(self, user_id: str, websocket: WebSocket) -> None:
        """
        Clean up when a client disconnects.

        Only marks the user as offline if ALL connections are gone
        (handles the case where the user has multiple tabs open).
        """
        if user_id in self._connections:
            self._connections[user_id].remove(websocket)

            if not self._connections[user_id]:
                # Last connection for this user — clean up everything
                del self._connections[user_id]
                await mark_offline(user_id)

                # Cancel the Redis subscription task
                if user_id in self._subscription_tasks:
                    self._subscription_tasks[user_id].cancel()
                    del self._subscription_tasks[user_id]

                logger.info(f"User {user_id} fully disconnected")
            else:
                logger.info(
                    f"User {user_id} closed one connection "
                    f"({len(self._connections[user_id])} remaining)"
                )

    async def _subscribe_to_channel(self, user_id: str) -> None:
        """
        Background task: listen for notifications on Redis pub/sub
        and forward them to all WebSocket connections for this user.

        This runs as a long-lived asyncio task — one per user.
        When the user disconnects, the task is cancelled.
        """
        pubsub = redis_pubsub.pubsub()
        channel = f"notifications:{user_id}"

        try:
            await pubsub.subscribe(channel)
            logger.debug(f"Subscribed to Redis channel: {channel}")

            # Async generator that yields messages as they arrive
            async for message in pubsub.listen():
                if message["type"] == "message":
                    # Forward the notification to all connected clients for this user
                    await self._broadcast_to_user(user_id, message["data"])

        except asyncio.CancelledError:
            # Expected when user disconnects — clean shutdown
            logger.debug(f"Unsubscribed from Redis channel: {channel}")
        except Exception as e:
            logger.error(f"Redis subscription error for {user_id}: {e}", exc_info=True)
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.close()

    async def _broadcast_to_user(self, user_id: str, message: str) -> None:
        """
        Send a message to ALL WebSocket connections for a given user.
        Handles stale connections gracefully by removing dead sockets.
        """
        if user_id not in self._connections:
            return

        dead_connections = []

        for ws in self._connections[user_id]:
            try:
                await ws.send_text(message)
            except Exception:
                # Connection died (network drop, client crash, etc.)
                # Collect it for removal — don't modify list during iteration.
                dead_connections.append(ws)

        # Clean up dead connections
        for ws in dead_connections:
            await self.disconnect(user_id, ws)

    async def _deliver_pending(self, user_id: str, websocket: WebSocket) -> None:
        """
        On reconnection, deliver all PENDING notifications.

        This is the OFFLINE DELIVERY mechanism:
        - While the user was offline, the Kafka consumer stored notifications
          in PostgreSQL with status=PENDING.
        - When the user reconnects, we query for all PENDING notifications,
          deliver them over the WebSocket, and update their status to DELIVERED.

        Ordering: notifications are delivered in chronological order (created_at ASC)
        so the client sees them in the order they were sent.
        """
        try:
            async with async_session_factory() as session:
                # Fetch all pending notifications ordered by creation time
                result = await session.execute(
                    select(Notification)
                    .where(Notification.user_id == user_id)
                    .where(Notification.status == NotificationStatus.PENDING)
                    .order_by(Notification.created_at.asc())
                )
                pending = result.scalars().all()

                if not pending:
                    return

                logger.info(f"Delivering {len(pending)} pending notifications to user {user_id}")

                now = datetime.now(timezone.utc)
                notification_ids = []

                for notification in pending:
                    ws_message = WebSocketMessage(
                        event="notification",
                        data=NotificationResponse.model_validate(notification),
                    )
                    try:
                        await websocket.send_text(ws_message.model_dump_json())
                        notification_ids.append(notification.id)
                    except Exception:
                        # WebSocket died during delivery — stop sending
                        break

                # Batch update status for all delivered notifications.
                # Using a single UPDATE ... WHERE id IN (...) is more efficient
                # than updating one row at a time.
                if notification_ids:
                    await session.execute(
                        update(Notification)
                        .where(Notification.id.in_(notification_ids))
                        .values(
                            status=NotificationStatus.DELIVERED,
                            delivered_at=now,
                        )
                    )
                    await session.commit()

        except Exception as e:
            logger.error(f"Error delivering pending notifications: {e}", exc_info=True)

    async def send_heartbeat(self, user_id: str) -> None:
        """
        Refresh presence TTL in Redis.
        Called periodically by the WebSocket handler to keep
        the user marked as online.
        """
        await refresh_presence(user_id)


# Singleton instance — shared across the application
manager = ConnectionManager()
