"""
Data models: SQLAlchemy ORM models + Pydantic schemas.

Separation of concerns:
- SQLAlchemy models define the DB schema (what gets stored).
- Pydantic models define the API contract (what the client sends/receives).
  This prevents leaking internal fields (like DB row IDs with auto-increment)
  and allows the API shape to evolve independently of the storage schema.
"""

import uuid
import enum
from datetime import datetime
from typing import Optional

from sqlalchemy import String, Text, Enum as SAEnum, DateTime, func
from sqlalchemy.orm import Mapped, mapped_column
from pydantic import BaseModel, Field

from app.core.database import Base


# ─── Enums ───────────────────────────────────────────────────────────
# Using Python enums mapped to Postgres ENUM type for type safety
# at both the application and database level.

class NotificationType(str, enum.Enum):
    INFO = "info"
    WARNING = "warning"
    ALERT = "alert"


class NotificationStatus(str, enum.Enum):
    PENDING = "pending"
    DELIVERED = "delivered"
    READ = "read"


# ─── SQLAlchemy ORM Model ───────────────────────────────────────────

class Notification(Base):
    """
    Persistent notification record.

    Using UUID as primary key instead of auto-increment because:
    1. UUIDs are generated client-side, avoiding a DB round-trip for ID assignment.
    2. UUIDs don't leak information about total record count (security).
    3. UUIDs work across distributed systems without coordination.
    """
    __tablename__ = "notifications"

    id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
        default=lambda: str(uuid.uuid4()),
    )
    user_id: Mapped[str] = mapped_column(String(255), index=True, nullable=False)
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    type: Mapped[NotificationType] = mapped_column(
        SAEnum(NotificationType, name="notification_type"),
        nullable=False,
        default=NotificationType.INFO,
    )
    status: Mapped[NotificationStatus] = mapped_column(
        SAEnum(NotificationStatus, name="notification_status"),
        nullable=False,
        default=NotificationStatus.PENDING,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    delivered_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )


# ─── Pydantic Request/Response Schemas ──────────────────────────────

class NotificationCreate(BaseModel):
    """
    Payload for POST /api/v1/notify.
    user_ids is a list to support batch notifications (e.g., broadcast to a team).
    """
    user_ids: list[str] = Field(..., min_length=1, description="Target user IDs")
    title: str = Field(..., max_length=255)
    message: str = Field(..., max_length=5000)
    type: NotificationType = NotificationType.INFO


class NotificationResponse(BaseModel):
    """Single notification in API responses."""
    id: str
    user_id: str
    title: str
    message: str
    type: NotificationType
    status: NotificationStatus
    created_at: datetime
    delivered_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class NotificationListResponse(BaseModel):
    """Paginated notification history."""
    notifications: list[NotificationResponse]
    total: int
    page: int
    page_size: int


class NotifyResponse(BaseModel):
    """Response for POST /api/v1/notify — confirms how many were enqueued."""
    status: str = "accepted"
    notification_ids: list[str]
    message: str = "Notifications enqueued for delivery"


class UserStatsResponse(BaseModel):
    """Delivery statistics for a single user."""
    user_id: str
    total: int
    pending: int
    delivered: int
    read: int
    online: bool


class HealthResponse(BaseModel):
    """Health check response showing status of each dependency."""
    status: str
    redis: str
    kafka: str
    database: str


class WebSocketMessage(BaseModel):
    """
    Message pushed to clients over WebSocket.
    Includes the event type so clients can route to different UI handlers
    (e.g., toast for info, modal for alert).
    """
    event: str = "notification"
    data: NotificationResponse
