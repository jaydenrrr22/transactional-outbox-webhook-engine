import asyncio
import logging
import signal
from sqlalchemy import select
from redis.asyncio import Redis

from app.config import settings
from app.database import AsyncSessionLocal, engine
from app.models import Base, Event, OutboxMessage, Subscription

logging.basicConfig(level=logging.INFO, format="%(asctime)s [RELAY] %(levelname)s: %(message)s")
logger = logging.getLogger(__name__)


async def poll_and_publish_batch(redis: Redis) -> int:
    """
    Claims a batch of PENDING outbox messages using FOR UPDATE SKIP LOCKED
    so multiple relay containers can run concurrently without duplicate reads.
    """
    async with AsyncSessionLocal() as session:
        async with session.begin():
            stmt = (
                select(OutboxMessage, Event, Subscription)
                .join(Event, OutboxMessage.event_id == Event.id)
                .join(Subscription, OutboxMessage.subscription_id == Subscription.id)
                .where(OutboxMessage.status == "PENDING")
                .order_by(OutboxMessage.created_at.asc())
                .limit(settings.relay_batch_size)
                .with_for_update(skip_locked=True)
            )
            rows = (await session.execute(stmt)).all()
            if not rows:
                return 0

            pipe = redis.pipeline()
            for outbox_msg, event, sub in rows:
                pipe.xadd(
                    settings.stream_name,
                    {
                        "outbox_id": outbox_msg.id,
                        "event_id": event.id,
                        "event_type": event.event_type,
                        "target_url": sub.target_url,
                        "secret_key": sub.secret_key,
                    },
                )
                outbox_msg.status = "PUBLISHED"

            await pipe.execute()
            logger.info("Published %d outbox message(s) to stream '%s'", len(rows), settings.stream_name)
            return len(rows)


async def run_relay() -> None:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    logger.info("Outbox relay started (batch=%d, poll=%.2fs)", settings.relay_batch_size, settings.relay_poll_interval)
    try:
        while not stop_event.is_set():
            try:
                published = await poll_and_publish_batch(redis)
                if published == 0:
                    await asyncio.sleep(settings.relay_poll_interval)
            except Exception as exc:
                logger.exception("Relay poll cycle failed: %s", exc)
                await asyncio.sleep(1.0)
    finally:
        await redis.aclose()
        await engine.dispose()
        logger.info("Outbox relay shut down cleanly.")


if __name__ == "__main__":
    asyncio.run(run_relay())