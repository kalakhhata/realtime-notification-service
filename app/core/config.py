"""
Application configuration loaded from environment variables.

Uses Pydantic Settings for type-safe config with validation.
All secrets and connection strings come from env vars so the same
image works across dev / staging / prod without code changes.
"""

from pydantic_settings import BaseSettings
from functools import lru_cache


class Settings(BaseSettings):
    # --- Application ---
    APP_NAME: str = "realtime-notification-service"
    APP_VERSION: str = "1.0.0"
    DEBUG: bool = False

    # --- PostgreSQL ---
    # Async driver (asyncpg) is required for non-blocking DB calls in FastAPI.
    POSTGRES_USER: str = "notify_user"
    POSTGRES_PASSWORD: str = "notify_pass"
    POSTGRES_HOST: str = "postgres"
    POSTGRES_PORT: int = 5432
    POSTGRES_DB: str = "notifications"

    @property
    def DATABASE_URL(self) -> str:
        """Async SQLAlchemy connection string using asyncpg driver."""
        return (
            f"postgresql+asyncpg://{self.POSTGRES_USER}:{self.POSTGRES_PASSWORD}"
            f"@{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
        )

    @property
    def DATABASE_URL_SYNC(self) -> str:
        """Sync connection string for Alembic migrations or one-off scripts."""
        return (
            f"postgresql://{self.POSTGRES_USER}:{self.POSTGRES_PASSWORD}"
            f"@{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
        )

    # --- Redis ---
    # Redis serves two roles: pub/sub for WebSocket fan-out and presence tracking.
    REDIS_HOST: str = "redis"
    REDIS_PORT: int = 6379
    REDIS_DB: int = 0

    @property
    def REDIS_URL(self) -> str:
        return f"redis://{self.REDIS_HOST}:{self.REDIS_PORT}/{self.REDIS_DB}"

    # --- Kafka ---
    # Kafka decouples the API from the write path so a burst of POST /notify
    # doesn't overwhelm the DB — Kafka absorbs the spike and the consumer
    # drains at a sustainable rate.
    KAFKA_BOOTSTRAP_SERVERS: str = "kafka:9092"
    KAFKA_TOPIC: str = "notifications"
    KAFKA_CONSUMER_GROUP: str = "notification-workers"

    # --- WebSocket ---
    # Heartbeat interval to detect stale connections.
    WS_HEARTBEAT_INTERVAL: int = 30

    model_config = {"env_file": ".env", "case_sensitive": True}


@lru_cache()
def get_settings() -> Settings:
    """
    Cached singleton — parsed once per process lifetime.
    Using lru_cache instead of a global variable so tests can
    easily patch this function.
    """
    return Settings()
