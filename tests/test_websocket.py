"""
WebSocket connection manager tests.

Tests the connection lifecycle, presence tracking, and message broadcasting.
All Redis and DB calls are mocked for isolation.
"""

import pytest
from unittest.mock import AsyncMock, patch, MagicMock
from app.ws.manager import ConnectionManager


@pytest.fixture
def ws_manager():
    """Fresh ConnectionManager for each test — no shared state."""
    return ConnectionManager()


@pytest.fixture
def mock_websocket():
    """Mock WebSocket that tracks sent messages."""
    ws = AsyncMock()
    ws.accept = AsyncMock()
    ws.send_text = AsyncMock()
    ws.receive_text = AsyncMock(return_value="ping")
    return ws


# ─── Connection Lifecycle ────────────────────────────────────────────

@pytest.mark.asyncio
@patch("app.ws.manager.mark_online", new_callable=AsyncMock)
@patch("app.ws.manager.async_session_factory")
async def test_connect_adds_user(mock_db, mock_mark_online, ws_manager, mock_websocket):
    """Verify that connecting registers the user and marks them online."""
    # Mock the DB session for pending notification delivery
    mock_session = AsyncMock()
    mock_result = MagicMock()
    mock_result.scalars.return_value.all.return_value = []
    mock_session.execute = AsyncMock(return_value=mock_result)

    mock_ctx = AsyncMock()
    mock_ctx.__aenter__ = AsyncMock(return_value=mock_session)
    mock_ctx.__aexit__ = AsyncMock(return_value=None)
    mock_db.return_value = mock_ctx

    await ws_manager.connect("user-1", mock_websocket)

    assert "user-1" in ws_manager.active_connections
    assert len(ws_manager.active_connections["user-1"]) == 1
    mock_mark_online.assert_called_once_with("user-1")
    mock_websocket.accept.assert_called_once()


@pytest.mark.asyncio
@patch("app.ws.manager.mark_offline", new_callable=AsyncMock)
async def test_disconnect_removes_user(mock_mark_offline, ws_manager, mock_websocket):
    """Verify that disconnecting the last connection cleans up fully."""
    ws_manager._connections["user-1"] = [mock_websocket]

    await ws_manager.disconnect("user-1", mock_websocket)

    assert "user-1" not in ws_manager.active_connections
    mock_mark_offline.assert_called_once_with("user-1")


@pytest.mark.asyncio
@patch("app.ws.manager.mark_offline", new_callable=AsyncMock)
async def test_disconnect_keeps_other_connections(mock_mark_offline, ws_manager):
    """
    Verify that closing one tab doesn't mark the user offline
    if they have other connections open.
    """
    ws1 = AsyncMock()
    ws2 = AsyncMock()
    ws_manager._connections["user-1"] = [ws1, ws2]

    await ws_manager.disconnect("user-1", ws1)

    assert "user-1" in ws_manager.active_connections
    assert len(ws_manager.active_connections["user-1"]) == 1
    # Should NOT mark offline — user still has an active connection
    mock_mark_offline.assert_not_called()


# ─── Broadcasting ────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_broadcast_to_user(ws_manager):
    """Verify messages are sent to all connections for a user."""
    ws1 = AsyncMock()
    ws2 = AsyncMock()
    ws_manager._connections["user-1"] = [ws1, ws2]

    await ws_manager._broadcast_to_user("user-1", '{"event": "test"}')

    ws1.send_text.assert_called_once_with('{"event": "test"}')
    ws2.send_text.assert_called_once_with('{"event": "test"}')


@pytest.mark.asyncio
async def test_broadcast_handles_dead_connection(ws_manager):
    """
    Verify that a dead WebSocket (send_text raises) is cleaned up
    without affecting other connections.
    """
    ws_alive = AsyncMock()
    ws_dead = AsyncMock()
    ws_dead.send_text.side_effect = Exception("Connection closed")

    ws_manager._connections["user-1"] = [ws_alive, ws_dead]

    with patch.object(ws_manager, "disconnect", new_callable=AsyncMock) as mock_disconnect:
        await ws_manager._broadcast_to_user("user-1", '{"event": "test"}')
        # Dead connection should trigger disconnect
        mock_disconnect.assert_called_once_with("user-1", ws_dead)

    # Alive connection should still receive the message
    ws_alive.send_text.assert_called_once()


# ─── Heartbeat ───────────────────────────────────────────────────────

@pytest.mark.asyncio
@patch("app.ws.manager.refresh_presence", new_callable=AsyncMock)
async def test_heartbeat_refreshes_presence(mock_refresh, ws_manager):
    """Verify heartbeat extends the Redis presence TTL."""
    await ws_manager.send_heartbeat("user-1")
    mock_refresh.assert_called_once_with("user-1")
