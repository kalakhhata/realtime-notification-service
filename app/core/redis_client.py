"""
Redis client management for pub/sub and presence tracking.

Architecture note:
- We maintain TWO separate Redis connections:
  1. A general-purpose client for key/value ops (presence, stats).
  2. A pub/sub client because Redis pub/sub connections are stateful —
     once a connection enters subscribe mode, it can ONLY receive messages,
     not execute normal commands.

Presence tracking:
- Each user's online status is stored as a Redis key with a TTL.
- The TTL acts as a heartbeat — if the WebSocket server crashes,
  stale presence entries auto-expire rather than showing ghosts.
"""

import redis.asyncio as redis
from app.core.config import get_settings

settings = get_settings()

# General-purpose client — used for presence, counters, health checks
redis_client: redis.Redis = redis.from_url(
    settings.REDIS_URL,
    decode_responses=True,
)

# Dedicated pub/sub client — enters subscribe mode and stays there
redis_pubsub: redis.Redis = redis.from_url(
    settings.REDIS_URL,
    decode_responses=True,
)


# --- Presence tracking helpers ---

# TTL in seconds — if a WebSocket doesn't refresh within this window,
# the user is considered offline. Set slightly longer than the
# heartbeat interval to account for network jitter.
PRESENCE_TTL = 60


async def mark_online(user_id: str) -> None:
    """
    Mark a user as online with an expiring key.
    Using SET with EX is atomic — no race between SET and EXPIRE.
    """
    await redis_client.set(f"presence:{user_id}", "online", ex=PRESENCE_TTL)


async def mark_offline(user_id: str) -> None:
    """Remove presence key when user disconnects."""
    await redis_client.delete(f"presence:{user_id}")


async def is_online(user_id: str) -> bool:
    """Check if a user has an active WebSocket connection."""
    return await redis_client.exists(f"presence:{user_id}") > 0


async def refresh_presence(user_id: str) -> None:
    """
    Extend the TTL on each heartbeat.
    Called periodically by the WebSocket manager to prevent
    the presence key from expiring while the connection is alive.
    """
    await redis_client.expire(f"presence:{user_id}", PRESENCE_TTL)
