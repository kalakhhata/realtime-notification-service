"""
Unit and integration tests for the notification service API.

Testing strategy:
- Mock external dependencies (Kafka, Redis, PostgreSQL) for unit tests.
- Use FastAPI's TestClient with dependency overrides for isolated endpoint testing.
- Each test is independent — no shared state between tests.

Why mock instead of using real services?
- Speed: tests run in milliseconds, not seconds.
- Isolation: a flaky Redis connection doesn't break CI.
- Determinism: no race conditions from concurrent test runs.
"""

import pytest
import uuid
from unittest.mock import AsyncMock, patch, MagicMock
from datetime import datetime, timezone
from httpx import AsyncClient, ASGITransport

from app.main import app
from app.core.database import get_db
from app.models.schemas import (
    Notification,
    NotificationStatus,
    NotificationType,
)


# ─── Fixtures ────────────────────────────────────────────────────────

@pytest.fixture
def mock_db_session():
    """
    Mock async database session.
    Overrides the get_db dependency so no real DB connection is needed.
    """
    session = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    session.flush = AsyncMock()
    return session


@pytest.fixture
def sample_notification():
    """Factory for creating test notification objects."""
    return Notification(
        id=str(uuid.uuid4()),
        user_id="user-123",
        title="Test Notification",
        message="This is a test",
        type=NotificationType.INFO,
        status=NotificationStatus.PENDING,
        created_at=datetime.now(timezone.utc),
        delivered_at=None,
    )


@pytest.fixture
def override_db(mock_db_session):
    """Override the database dependency for all tests using this fixture."""
    async def _override():
        yield mock_db_session

    app.dependency_overrides[get_db] = _override
    yield mock_db_session
    app.dependency_overrides.clear()


# ─── POST /api/v1/notify Tests ──────────────────────────────────────

@pytest.mark.asyncio
@patch("app.api.routes.send_notification_event", new_callable=AsyncMock)
async def test_send_notification_success(mock_send_event):
    """
    Verify that POST /notify:
    1. Returns 202 Accepted (async processing)
    2. Returns notification IDs for tracking
    3. Calls Kafka producer for each user_id
    """
    mock_send_event.return_value = None

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/api/v1/notify",
            json={
                "user_ids": ["user-1", "user-2"],
                "title": "Test",
                "message": "Hello",
                "type": "info",
            },
        )

    assert response.status_code == 202
    data = response.json()
    assert data["status"] == "accepted"
    assert len(data["notification_ids"]) == 2
    # Verify Kafka producer was called once per user
    assert mock_send_event.call_count == 2


@pytest.mark.asyncio
@patch("app.api.routes.send_notification_event", new_callable=AsyncMock)
async def test_send_notification_empty_users(mock_send_event):
    """
    Verify validation: empty user_ids list should return 422.
    Pydantic's min_length=1 constraint handles this.
    """
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/api/v1/notify",
            json={
                "user_ids": [],
                "title": "Test",
                "message": "Hello",
            },
        )

    assert response.status_code == 422


@pytest.mark.asyncio
@patch("app.api.routes.send_notification_event", new_callable=AsyncMock)
async def test_send_notification_kafka_failure(mock_send_event):
    """
    Verify that Kafka producer failures return 503 (Service Unavailable).
    The client should retry later.
    """
    mock_send_event.side_effect = Exception("Kafka broker down")

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/api/v1/notify",
            json={
                "user_ids": ["user-1"],
                "title": "Test",
                "message": "Hello",
            },
        )

    assert response.status_code == 503


# ─── GET /api/v1/notifications/{user_id} Tests ──────────────────────

@pytest.mark.asyncio
async def test_get_notifications(override_db, sample_notification):
    """
    Verify paginated notification history returns correct structure.
    """
    mock_session = override_db

    # Mock the count query
    mock_count_result = MagicMock()
    mock_count_result.scalar_one.return_value = 1

    # Mock the select query
    mock_select_result = MagicMock()
    mock_select_result.scalars.return_value.all.return_value = [sample_notification]

    mock_session.execute = AsyncMock(
        side_effect=[mock_count_result, mock_select_result]
    )

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/api/v1/notifications/user-123")

    assert response.status_code == 200
    data = response.json()
    assert data["total"] == 1
    assert data["page"] == 1
    assert len(data["notifications"]) == 1
    assert data["notifications"][0]["user_id"] == "user-123"


# ─── PATCH /api/v1/notifications/{id}/read Tests ────────────────────

@pytest.mark.asyncio
async def test_mark_as_read(override_db, sample_notification):
    """
    Verify mark-as-read updates the notification status.
    """
    mock_session = override_db

    mock_result = MagicMock()
    mock_result.scalar_one_or_none.return_value = sample_notification
    mock_session.execute = AsyncMock(return_value=mock_result)

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.patch(
            f"/api/v1/notifications/{sample_notification.id}/read"
        )

    assert response.status_code == 200
    assert response.json()["status"] == "read"


@pytest.mark.asyncio
async def test_mark_as_read_not_found(override_db):
    """
    Verify 404 when notification doesn't exist.
    """
    mock_session = override_db

    mock_result = MagicMock()
    mock_result.scalar_one_or_none.return_value = None
    mock_session.execute = AsyncMock(return_value=mock_result)

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.patch(
            f"/api/v1/notifications/{uuid.uuid4()}/read"
        )

    assert response.status_code == 404


# ─── GET /api/v1/stats/{user_id} Tests ──────────────────────────────

@pytest.mark.asyncio
@patch("app.api.routes.is_online", new_callable=AsyncMock)
async def test_get_user_stats(mock_is_online, override_db):
    """
    Verify stats endpoint aggregates notification counts by status.
    """
    mock_is_online.return_value = True
    mock_session = override_db

    # Simulate GROUP BY result: {PENDING: 5, DELIVERED: 10, READ: 3}
    mock_result = MagicMock()
    mock_result.all.return_value = [
        (NotificationStatus.PENDING, 5),
        (NotificationStatus.DELIVERED, 10),
        (NotificationStatus.READ, 3),
    ]
    mock_session.execute = AsyncMock(return_value=mock_result)

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/api/v1/stats/user-123")

    assert response.status_code == 200
    data = response.json()
    assert data["total"] == 18
    assert data["pending"] == 5
    assert data["delivered"] == 10
    assert data["read"] == 3
    assert data["online"] is True


# ─── Health Check Tests ──────────────────────────────────────────────

@pytest.mark.asyncio
@patch("app.api.routes.redis_client")
@patch("app.api.routes.kafka_producer")
async def test_health_check_all_healthy(mock_kafka, mock_redis):
    """
    Verify health check returns 'healthy' when all dependencies are up.
    """
    mock_redis.ping = AsyncMock(return_value=True)

    mock_sender = MagicMock()
    mock_sender.sender_task = True
    mock_kafka._sender = mock_sender

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        with patch("app.api.routes.async_session_factory") as mock_db_factory:
            mock_ctx = AsyncMock()
            mock_session = AsyncMock()
            mock_ctx.__aenter__ = AsyncMock(return_value=mock_session)
            mock_ctx.__aexit__ = AsyncMock(return_value=None)
            mock_db_factory.return_value = mock_ctx

            response = await client.get("/health")

    assert response.status_code == 200
    data = response.json()
    assert data["redis"] == "healthy"


# ─── Schema Validation Tests ────────────────────────────────────────

def test_notification_create_validation():
    """
    Verify Pydantic schema validation catches invalid payloads.
    """
    from app.models.schemas import NotificationCreate

    # Valid payload
    payload = NotificationCreate(
        user_ids=["user-1"],
        title="Test",
        message="Hello",
    )
    assert payload.type == NotificationType.INFO  # default value

    # Invalid: missing required fields
    with pytest.raises(Exception):
        NotificationCreate(user_ids=["user-1"])


def test_notification_type_enum():
    """Verify all expected notification types exist."""
    assert NotificationType.INFO.value == "info"
    assert NotificationType.WARNING.value == "warning"
    assert NotificationType.ALERT.value == "alert"
