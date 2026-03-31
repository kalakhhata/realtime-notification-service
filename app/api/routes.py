"""
REST API routes for the notification service.

All endpoints are async and non-blocking. Database access goes through
SQLAlchemy's async session, Kafka through aiokafka's async producer,
and Redis through redis.asyncio.
"""

import uuid
import logging
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query, WebSocket, WebSocketDisconnect
from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.redis_client import redis_client, is_online
from app.core.config import get_settings
from app.kafka.producer import send_notification_event, producer as kafka_producer
from app.ws.manager import manager
from app.models.schemas import (
    Notification,
    NotificationStatus,
    NotificationType,
    NotificationCreate,
    NotificationResponse,
    NotificationListResponse,
    NotifyResponse,
    UserStatsResponse,
    HealthResponse,
)

logger = logging.getLogger(__name__)
settings = get_settings()

router = APIRouter()


# ─── Health Check ────────────────────────────────────────────────────

@router.get("/health", response_model=HealthResponse, tags=["Health"])
async def health_check():
    """
    Dependency health check — verifies connectivity to Redis, Kafka, and PostgreSQL.

    Returns 200 with status of each dependency. If ANY dependency is down,
    the top-level status is "degraded" (not 500) so load balancers can
    distinguish between "app is healthy but a dependency is flaky" vs "app is crashed".
    """
    health = {"redis": "unknown", "kafka": "unknown", "database": "unknown"}

    # Redis: PING command — simplest possible health check
    try:
        pong = await redis_client.ping()
        health["redis"] = "healthy" if pong else "unhealthy"
    except Exception as e:
        health["redis"] = f"unhealthy: {str(e)}"

    # Kafka: check if producer is connected
    try:
        if kafka_producer and kafka_producer._sender.sender_task:
            health["kafka"] = "healthy"
        else:
            health["kafka"] = "unhealthy: producer not initialized"
    except Exception as e:
        health["kafka"] = f"unhealthy: {str(e)}"

    # PostgreSQL: execute a trivial query
    try:
        from app.core.database import async_session_factory
        async with async_session_factory() as session:
            await session.execute(select(func.now()))
            health["database"] = "healthy"
    except Exception as e:
        health["database"] = f"unhealthy: {str(e)}"

    overall = "healthy" if all(v == "healthy" for v in health.values()) else "degraded"

    return HealthResponse(status=overall, **health)


# ─── Send Notification ───────────────────────────────────────────────

@router.post(
    "/api/v1/notify",
    response_model=NotifyResponse,
    status_code=202,
    tags=["Notifications"],
)
async def send_notification(payload: NotificationCreate):
    """
    Enqueue notifications for one or more users.

    Returns 202 Accepted immediately — the actual delivery happens
    asynchronously through the Kafka pipeline. This means:
    - The client doesn't block on DB writes or WebSocket delivery.
    - The system can absorb traffic spikes without degrading API latency.

    Each user_id in the payload gets a separate notification with its own UUID,
    so they can be tracked and read-marked independently.
    """
    notification_ids = []

    for user_id in payload.user_ids:
        notification_id = str(uuid.uuid4())
        notification_ids.append(notification_id)

        # Build the event payload for Kafka.
        # This contains everything the consumer needs to persist and deliver.
        event = {
            "id": notification_id,
            "user_id": user_id,
            "title": payload.title,
            "message": payload.message,
            "type": payload.type.value,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

        try:
            await send_notification_event(event)
        except Exception as e:
            logger.error(f"Failed to enqueue notification for {user_id}: {e}")
            raise HTTPException(
                status_code=503,
                detail=f"Failed to enqueue notification: {str(e)}",
            )

    return NotifyResponse(
        status="accepted",
        notification_ids=notification_ids,
        message=f"Enqueued {len(notification_ids)} notification(s) for delivery",
    )


# ─── Notification History ────────────────────────────────────────────

@router.get(
    "/api/v1/notifications/{user_id}",
    response_model=NotificationListResponse,
    tags=["Notifications"],
)
async def get_notifications(
    user_id: str,
    page: int = Query(1, ge=1, description="Page number"),
    page_size: int = Query(20, ge=1, le=100, description="Items per page"),
    db: AsyncSession = Depends(get_db),
):
    """
    Paginated notification history for a user.

    Ordered by created_at DESC so the most recent notifications appear first.
    Pagination uses OFFSET/LIMIT — fine for moderate data volumes.
    For very high volumes, cursor-based pagination would be more efficient.
    """
    offset = (page - 1) * page_size

    # Count total for pagination metadata
    count_result = await db.execute(
        select(func.count(Notification.id))
        .where(Notification.user_id == user_id)
    )
    total = count_result.scalar_one()

    # Fetch the page
    result = await db.execute(
        select(Notification)
        .where(Notification.user_id == user_id)
        .order_by(Notification.created_at.desc())
        .offset(offset)
        .limit(page_size)
    )
    notifications = result.scalars().all()

    return NotificationListResponse(
        notifications=[NotificationResponse.model_validate(n) for n in notifications],
        total=total,
        page=page,
        page_size=page_size,
    )


# ─── Mark as Read ────────────────────────────────────────────────────

@router.patch(
    "/api/v1/notifications/{notification_id}/read",
    response_model=NotificationResponse,
    tags=["Notifications"],
)
async def mark_notification_read(
    notification_id: str,
    db: AsyncSession = Depends(get_db),
):
    """
    Mark a single notification as read.

    Idempotent: calling this on an already-read notification is a no-op
    (returns the notification as-is without error). This simplifies
    client-side logic — no need to track local read state.
    """
    result = await db.execute(
        select(Notification).where(Notification.id == notification_id)
    )
    notification = result.scalar_one_or_none()

    if not notification:
        raise HTTPException(status_code=404, detail="Notification not found")

    # Only update if not already read — avoids unnecessary DB writes
    if notification.status != NotificationStatus.READ:
        notification.status = NotificationStatus.READ
        await db.flush()

    return NotificationResponse.model_validate(notification)


# ─── User Stats ──────────────────────────────────────────────────────

@router.get(
    "/api/v1/stats/{user_id}",
    response_model=UserStatsResponse,
    tags=["Stats"],
)
async def get_user_stats(
    user_id: str,
    db: AsyncSession = Depends(get_db),
):
    """
    Delivery statistics for a user.

    Uses SQL GROUP BY to compute counts in a single query instead of
    making separate COUNT queries for each status — O(1) queries regardless
    of how many statuses exist.
    """
    # Single query to count notifications grouped by status
    result = await db.execute(
        select(Notification.status, func.count(Notification.id))
        .where(Notification.user_id == user_id)
        .group_by(Notification.status)
    )
    status_counts = {row[0]: row[1] for row in result.all()}

    online = await is_online(user_id)

    return UserStatsResponse(
        user_id=user_id,
        total=sum(status_counts.values()),
        pending=status_counts.get(NotificationStatus.PENDING, 0),
        delivered=status_counts.get(NotificationStatus.DELIVERED, 0),
        read=status_counts.get(NotificationStatus.READ, 0),
        online=online,
    )


# ─── WebSocket Endpoint ─────────────────────────────────────────────

@router.websocket("/ws/{user_id}")
async def websocket_endpoint(websocket: WebSocket, user_id: str):
    """
    WebSocket endpoint for real-time notification delivery.

    Protocol:
    1. Client connects to /ws/{user_id}
    2. Server accepts and delivers any pending (offline) notifications
    3. Server pushes new notifications in real-time via Redis pub/sub
    4. Client can send "ping" messages to keep the connection alive
    5. Connection closes on error or client disconnect

    The heartbeat mechanism serves two purposes:
    - Keeps the presence TTL alive in Redis (prevents false "offline" status)
    - Detects dead connections (if the client stops sending pings, the
      presence TTL expires and the user is marked offline)
    """
    await manager.connect(user_id, websocket)

    try:
        while True:
            # Wait for client messages (heartbeat pings).
            # If the client doesn't send anything within the timeout,
            # we still keep the connection open — the client might just
            # be idle. The presence TTL in Redis handles staleness detection.
            try:
                data = await websocket.receive_text()

                if data == "ping":
                    # Refresh presence TTL and acknowledge
                    await manager.send_heartbeat(user_id)
                    await websocket.send_text("pong")

            except WebSocketDisconnect:
                break

    except Exception as e:
        logger.error(f"WebSocket error for user {user_id}: {e}", exc_info=True)
    finally:
        await manager.disconnect(user_id, websocket)
