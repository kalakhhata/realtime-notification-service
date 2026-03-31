"""
FastAPI application entry point.

Lifespan management:
- On startup: connect to all dependencies (DB, Redis, Kafka) and start
  the Kafka consumer as a background task.
- On shutdown: gracefully close all connections and cancel background tasks.

Using FastAPI's lifespan context manager (replaces deprecated on_event decorators)
for cleaner resource management with proper cleanup on SIGTERM.
"""

import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.core.config import get_settings
from app.core.database import init_db
from app.kafka.producer import start_producer, stop_producer
from app.kafka.consumer import start_consumer, stop_consumer, consume_notifications
from app.api.routes import router

# Configure structured logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)
settings = get_settings()

# Reference to the consumer background task so we can cancel it on shutdown
_consumer_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan — runs startup code before yield,
    shutdown code after yield.
    """
    global _consumer_task

    logger.info(f"Starting {settings.APP_NAME} v{settings.APP_VERSION}")

    # --- Startup ---
    # Order matters: DB first (schema creation), then message broker, then consumer.
    await init_db()
    logger.info("Database initialized")

    await start_producer()
    await start_consumer()

    # Launch the Kafka consumer as a background task.
    # This runs the consume_notifications() coroutine indefinitely,
    # processing messages as they arrive in the Kafka topic.
    _consumer_task = asyncio.create_task(consume_notifications())
    logger.info("Kafka consumer background task started")

    yield  # Application is running

    # --- Shutdown ---
    logger.info("Shutting down...")

    if _consumer_task:
        _consumer_task.cancel()
        try:
            await _consumer_task
        except asyncio.CancelledError:
            pass

    await stop_consumer()
    await stop_producer()
    logger.info("Shutdown complete")


app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description="Production-grade real-time notification microservice",
    lifespan=lifespan,
)

# CORS: allow all origins in dev. In production, restrict to your frontend domain.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount all routes
app.include_router(router)
