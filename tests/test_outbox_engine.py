import json
import time
import httpx
import pytest
from httpx import ASGITransport, AsyncClient

from app.config import settings
from app.main import app
from app.relay import poll_and_publish_batch
from app.security import build_signature_headers, verify_signature
from app.worker import PROMOTE_DUE_RETRIES_LUA, deliver_message, ensure_consumer_group


@pytest.mark.asyncio
async def test_atomic_ingestion_and_idempotency_deduplication(client: AsyncClient):
    # 1. Register two subscriptions for the same event_type
    for port in (8001, 8002):
        res = await client.post(
            "/subscriptions",
            json={
                "target_url": f"http://example.com:{port}/webhook",
                "event_type": "order.created",
                "secret_key": "supersecret_signing_key_123",
            },
        )
        assert res.status_code == 201

    # 2. First ingestion creates 1 Event + 2 OutboxMessages atomically
    ingest_1 = await client.post(
        "/events",
        headers={"Idempotency-Key": "idem-order-100"},
        json={"event_type": "order.created", "payload": {"order_id": 100, "total": 4500}},
    )
    assert ingest_1.status_code == 202
    body_1 = ingest_1.json()
    assert body_1["outbox_messages_created"] == 2
    assert body_1["deduplicated"] is False

    # 3. Duplicate Idempotency-Key returns same event_id without creating duplicate outbox rows
    ingest_2 = await client.post(
        "/events",
        headers={"Idempotency-Key": "idem-order-100"},
        json={"event_type": "order.created", "payload": {"order_id": 100, "total": 4500}},
    )
    assert ingest_2.status_code == 202
    body_2 = ingest_2.json()
    assert body_2["event_id"] == body_1["event_id"]
    assert body_2["outbox_messages_created"] == 0
    assert body_2["deduplicated"] is True


@pytest.mark.asyncio
async def test_hmac_signature_verification_and_tamper_rejection():
    payload = {"order_id": 777, "currency": "KRW", "amount": 50000}
    secret = "supersecret_signing_key_123"

    headers = build_signature_headers(payload, secret)
    sig = headers["X-Webhook-Signature"]

    assert verify_signature(payload, secret, sig) is True
    assert verify_signature({"order_id": 777, "currency": "KRW", "amount": 99999}, secret, sig) is False
    assert verify_signature(payload, "wrong_secret_key_123456", sig) is False


@pytest.mark.asyncio
async def test_end_to_end_relay_and_worker_delivery(client: AsyncClient, redis_client):
    await client.post(
        "/subscriptions",
        json={
            "target_url": "http://testserver/mock-receiver",
            "event_type": "payment.succeeded",
            "secret_key": "supersecret_signing_key_123",
        },
    )

    ingest = await client.post(
        "/events",
        headers={"Idempotency-Key": "idem-e2e-1"},
        json={"event_type": "payment.succeeded", "payload": {"payment_id": "pay_01", "amount": 12000}},
    )
    assert ingest.status_code == 202

    # Relay polls PENDING row and pushes to Redis Stream
    published = await poll_and_publish_batch(redis_client)
    assert published == 1

    # Worker consumes from Redis Stream and delivers to in-process ASGI /mock-receiver
    await ensure_consumer_group(redis_client)
    entries = await redis_client.xreadgroup(
        groupname=settings.consumer_group,
        consumername="pytest-worker",
        streams={settings.stream_name: ">"},
        count=10,
    )
    assert len(entries) == 1

    asgi_transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=asgi_transport, base_url="http://testserver") as delivery_client:
        for _stream, messages in entries:
            for stream_msg_id, fields in messages:
                await deliver_message(redis_client, delivery_client, stream_msg_id, fields)

    deliveries = (await client.get("/mock-receiver/deliveries")).json()
    assert deliveries["count"] == 1
    assert deliveries["deliveries"][0]["signature_valid"] is True
    assert deliveries["deliveries"][0]["payload"] == {"payment_id": "pay_01", "amount": 12000}


@pytest.mark.asyncio
async def test_retry_exhaustion_dlq_and_replay_recovery(client: AsyncClient, redis_client):
    await client.post(
        "/subscriptions",
        json={
            "target_url": "http://testserver/mock-receiver",
            "event_type": "payment.failed",
            "secret_key": "supersecret_signing_key_123",
        },
    )
    await client.post("/mock-receiver/mode?mode=fail_500")

    await client.post(
        "/events",
        headers={"Idempotency-Key": "idem-dlq-1"},
        json={"event_type": "payment.failed", "payload": {"invoice": "inv_500"}},
    )

    assert await poll_and_publish_batch(redis_client) == 1
    await ensure_consumer_group(redis_client)

    asgi_transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=asgi_transport, base_url="http://testserver") as delivery_client:
        # Exhaust all 3 attempts (configured in conftest.py)
        for attempt in range(1, 4):
            entries = await redis_client.xreadgroup(
                groupname=settings.consumer_group,
                consumername="pytest-worker",
                streams={settings.stream_name: ">"},
                count=10,
            )
            assert len(entries) == 1
            for _stream, messages in entries:
                for stream_msg_id, fields in messages:
                    await deliver_message(redis_client, delivery_client, stream_msg_id, fields)

            if attempt < 3:
                # Force-promote delayed ZSET retry for deterministic test speed
                await redis_client.eval(
                    PROMOTE_DUE_RETRIES_LUA,
                    2,
                    settings.delay_zset_name,
                    settings.stream_name,
                    str(time.time() + 10.0),
                    "10",
                )

        # Verify message landed in DLQ
        dlq_items = (await client.get("/dlq")).json()
        assert len(dlq_items) == 1
        outbox_id = dlq_items[0]["id"]
        assert dlq_items[0]["attempt_count"] == 3
        assert "HTTP 500" in dlq_items[0]["last_error"]

        # Restore receiver & replay from DLQ
        await client.post("/mock-receiver/mode?mode=ok")
        replay_res = await client.post(f"/dlq/{outbox_id}/replay")
        assert replay_res.status_code == 200
        assert replay_res.json()["status"] == "PENDING"

        # Relay & worker deliver the replayed message cleanly
        assert await poll_and_publish_batch(redis_client) == 1
        entries = await redis_client.xreadgroup(
            groupname=settings.consumer_group,
            consumername="pytest-worker",
            streams={settings.stream_name: ">"},
            count=10,
        )
        for _stream, messages in entries:
            for stream_msg_id, fields in messages:
                await deliver_message(redis_client, delivery_client, stream_msg_id, fields)

    assert (await client.get("/dlq")).json() == []
    deliveries = (await client.get("/mock-receiver/deliveries")).json()
    assert deliveries["count"] == 1
    assert deliveries["deliveries"][0]["signature_valid"] is True