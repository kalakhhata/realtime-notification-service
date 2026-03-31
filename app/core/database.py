"""
Async PostgreSQL session management via SQLAlchemy 2.0.

Key design decisions:
- AsyncSession because every I/O call in the FastAPI request path must
  be non-blocking to maintain high concurrency.
- expire_on_commit=False to avoid lazy-loading pitfalls with async sessions —
  SQLAlchemy's lazy load does a sync I/O call which would crash in an async context.
- Session-per-request pattern via the get_db() dependency ensures each request
  gets an isolated transaction with automatic rollback on error.
"""

from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker
from sqlalchemy.orm import DeclarativeBase
from app.core.config import get_settings

settings = get_settings()

engine = create_async_engine(
    settings.DATABASE_URL,
    echo=settings.DEBUG,
    # Pool sizing: 20 connections handle typical load;
    # max_overflow=10 allows bursts up to 30 total.
    pool_size=20,
    max_overflow=10,
    pool_pre_ping=True,  # Detect broken connections before using them
)

async_session_factory = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


class Base(DeclarativeBase):
    """Base class for all SQLAlchemy ORM models."""
    pass


async def get_db() -> AsyncSession:
    """
    FastAPI dependency that yields a database session.
    The session is committed on success and rolled back on exception.
    """
    async with async_session_factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


async def init_db():
    """Create all tables. Called once at app startup."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
