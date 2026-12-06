import os
import pytest_asyncio
from asgi_lifespan import LifespanManager
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from sqlalchemy import text

# Default to host-mapped ports (5433 for Postgres, 6379 for Redis) when running pytest outside Docker
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://outbox:outbox_password@localhost:5433/webhook_engine")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
os.environ.setdefault("MAX_ATTEMPTS", "3")
os.environ.setdefault("BASE_BACKOFF_SECONDS", "0.1")
os.environ.setdefault("MAX_BACKOFF_SECONDS", "0.2")

from app.config import settings
from app.database import engine
from app.main import MOCK_RECEIVER_STATE, app
from app.models import Base


@pytest_asyncio.fixture(scope="session", autouse=True)
async def prepare_database():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    # Dispose pooled connections bound to the session loop before function-scoped tests start
    await engine.dispose()
    yield
    await engine.dispose()


@pytest_asyncio.fixture(autouse=True)
async def clean_state():
    """Reset PostgreSQL tables, Redis keys, and mock receiver state before every test."""
    await engine.dispose()
    async with engine.begin() as conn:
        await conn.execute(text("TRUNCATE TABLE outbox_messages, events, subscriptions RESTART IDENTITY CASCADE"))

    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    await redis.flushdb()
    await redis.aclose()

    MOCK_RECEIVER_STATE["mode"] = "ok"
    MOCK_RECEIVER_STATE["received"].clear()
    yield
    await engine.dispose()


@pytest_asyncio.fixture
async def client():
    async with LifespanManager(app) as manager:
        transport = ASGITransport(app=manager.app)
        async with AsyncClient(transport=transport, base_url="http://testserver") as ac:
            yield ac


@pytest_asyncio.fixture
async def redis_client():
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    yield redis
    await redis.aclose()