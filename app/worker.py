import asyncio
import json
import logging
import os
import random
import signal
import socket
import time
import httpx
from redis.asyncio import Redis
from redis.exceptions import ResponseError
from sqlalchemy import select

from app.config import settings
from app.database import AsyncSessionLocal
from app.models import Event, OutboxMessage
from app.security import build_signature_headers

logging.basicConfig(level=logging.INFO, format="%(asctime)s [WORKER] %(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

# Atomic Lua script to pop due retries from Redis ZSET and push them back onto the delivery stream
PROMOTE_DUE_RETRIES_LUA = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
for _, payload in ipairs(due) do
    redis.call('ZREM', KEYS[1], payload)
    local fields = cjson.decode(payload)
    redis.call('XADD', KEYS[2], '*',
        'outbox_id', fields['outbox_id'],
        'event_id', fields['event_id'],
        'event_type', fields['event_type'],
        'target_url', fields['target_url'],
        'secret_key', fields['secret_key']
    )
end
return #due
"""


def compute_backoff_seconds(attempt: int) -> float:
    """Exponential backoff with full jitter: random(0, min(cap, base * 2^(attempt-1)))."""
    exp_ceiling = min(settings.max_backoff_seconds, settings.base_backoff_seconds * (2 ** max(0, attempt - 1)))
    return round(random.uniform(0.1, exp_ceiling), 3)


async def ensure_consumer_group(redis: Redis) -> None:
    try:
        await redis.xgroup_create(settings.stream_name, settings.consumer_group, id="0", mkstream=True)
        logger.info("Created consumer group '%s' on '%s'", settings.consumer_group, settings.stream_name)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def deliver_message(redis: Redis, http_client: httpx.AsyncClient, stream_msg_id: str, fields: dict[str, str]) -> None:
    outbox_id = fields["outbox_id"]
    event_id = fields["event_id"]
    target_url = fields["target_url"]
    secret_key = fields["secret_key"]

    async with AsyncSessionLocal() as session:
        outbox_msg = await session.scalar(select(OutboxMessage).where(OutboxMessage.id == outbox_id))
        event = await session.scalar(select(Event).where(Event.id == event_id))

        if not outbox_msg or not event:
            logger.warning("Missing DB record for outbox_id=%s; acknowledging orphan stream entry", outbox_id)
            await redis.xack(settings.stream_name, settings.consumer_group, stream_msg_id)
            return

        if outbox_msg.status == "DELIVERED":
            await redis.xack(settings.stream_name, settings.consumer_group, stream_msg_id)
            return

        outbox_msg.attempt_count += 1
        current_attempt = outbox_msg.attempt_count

        sig_headers = build_signature_headers(event.payload, secret_key)
        headers = {
            "Content-Type": "application/json",
            "X-Event-Id": event.id,
            "X-Event-Type": event.event_type,
            "X-Delivery-Attempt": str(current_attempt),
            **sig_headers,
        }

        error_reason: str | None = None
        try:
            response = await http_client.post(target_url, json=event.payload, headers=headers)
            if 200 <= response.status_code < 300:
                outbox_msg.status = "DELIVERED"
                outbox_msg.last_error = None
                await session.commit()
                await redis.xack(settings.stream_name, settings.consumer_group, stream_msg_id)
                logger.info("Delivered outbox_id=%s on attempt %d -> %d", outbox_id, current_attempt, response.status_code)
                return
            error_reason = f"HTTP {response.status_code}: {response.text[:200]}"
        except httpx.RequestError as exc:
            error_reason = f"Network error: {exc.__class__.__name__}: {str(exc)[:200]}"

        # Delivery failed -> Retry with exponential backoff + jitter OR route to DLQ
        outbox_msg.last_error = error_reason
        if current_attempt < settings.max_attempts:
            delay_sec = compute_backoff_seconds(current_attempt)
            due_at = time.time() + delay_sec
            outbox_msg.status = "RETRY_SCHEDULED"
            await session.commit()

            await redis.zadd(settings.delay_zset_name, {json.dumps(fields): due_at})
            await redis.xack(settings.stream_name, settings.consumer_group, stream_msg_id)
            logger.warning(
                "Failed outbox_id=%s (attempt %d/%d): %s — retrying in %.2fs",
                outbox_id, current_attempt, settings.max_attempts, error_reason, delay_sec,
            )
        else:
            outbox_msg.status = "DLQ"
            await session.commit()

            await redis.xadd(
                settings.dlq_stream_name,
                {
                    **fields,
                    "attempts": str(current_attempt),
                    "last_error": error_reason or "Unknown error",
                },
            )
            await redis.xack(settings.stream_name, settings.consumer_group, stream_msg_id)
            logger.error("Exhausted retries for outbox_id=%s -> moved to DLQ (%s)", outbox_id, error_reason)


async def run_worker() -> None:
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    consumer_name = f"{socket.gethostname()}-{os.getpid()}"
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    await ensure_consumer_group(redis)
    logger.info("Delivery worker '%s' listening on '%s'", consumer_name, settings.stream_name)

    async with httpx.AsyncClient(timeout=5.0) as http_client:
        try:
            while not stop_event.is_set():
                try:
                    # 1. Promote any due delayed retries back onto the active Redis Stream
                    promoted = await redis.eval(
                        PROMOTE_DUE_RETRIES_LUA,
                        2,
                        settings.delay_zset_name,
                        settings.stream_name,
                        str(time.time()),
                        "50",
                    )
                    if promoted:
                        logger.info("Promoted %d due retry message(s) back to stream", promoted)

                    # 2. Consume next batch from Redis Stream Consumer Group
                    entries = await redis.xreadgroup(
                        groupname=settings.consumer_group,
                        consumername=consumer_name,
                        streams={settings.stream_name: ">"},
                        count=10,
                        block=500,
                    )
                    if not entries:
                        continue

                    for _stream, messages in entries:
                        for stream_msg_id, fields in messages:
                            await deliver_message(redis, http_client, stream_msg_id, fields)
                except Exception as exc:
                    logger.exception("Worker loop error: %s", exc)
                    await asyncio.sleep(1.0)
        finally:
            await redis.aclose()
            logger.info("Worker '%s' shut down cleanly.", consumer_name)


if __name__ == "__main__":
    asyncio.run(run_worker())