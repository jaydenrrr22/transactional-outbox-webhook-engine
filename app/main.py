import asyncio
from contextlib import asynccontextmanager
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import engine, get_db
from app.models import Base, Event, OutboxMessage, Subscription
from app.schemas import (
    EventCreate,
    EventIngestResponse,
    OutboxMessageResponse,
    SubscriptionCreate,
    SubscriptionResponse,
)
from app.security import verify_signature

# In-memory fault-injection state for local testing & benchmarks (/mock-receiver)
MOCK_RECEIVER_STATE: dict = {
    "mode": "ok",  # ok | fail_500 | rate_limit_429 | slow
    "received": [],
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield
    await engine.dispose()


app = FastAPI(
    title="Transactional Outbox & Webhook Delivery Engine",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/subscriptions", response_model=SubscriptionResponse, status_code=status.HTTP_201_CREATED)
async def create_subscription(body: SubscriptionCreate, db: AsyncSession = Depends(get_db)):
    sub = Subscription(
        target_url=str(body.target_url),
        event_type=body.event_type,
        secret_key=body.secret_key,
    )
    db.add(sub)
    await db.commit()
    await db.refresh(sub)
    return sub


@app.post("/events", response_model=EventIngestResponse, status_code=status.HTTP_202_ACCEPTED)
async def ingest_event(
    body: EventCreate,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128),
    db: AsyncSession = Depends(get_db),
):
    existing_event = await db.scalar(select(Event).where(Event.idempotency_key == idempotency_key))
    if existing_event:
        return EventIngestResponse(
            event_id=existing_event.id,
            idempotency_key=existing_event.idempotency_key,
            outbox_messages_created=0,
            deduplicated=True,
        )

    subs_result = await db.scalars(select(Subscription).where(Subscription.event_type == body.event_type))
    subscriptions = list(subs_result.all())

    event = Event(
        idempotency_key=idempotency_key,
        event_type=body.event_type,
        payload=body.payload,
    )

    try:
        db.add(event)
        await db.flush()

        outbox_rows = [
            OutboxMessage(
                event_id=event.id,
                subscription_id=sub.id,
                status="PENDING",
            )
            for sub in subscriptions
        ]
        db.add_all(outbox_rows)
        await db.commit()
    except IntegrityError:
        await db.rollback()
        existing_event = await db.scalar(select(Event).where(Event.idempotency_key == idempotency_key))
        return EventIngestResponse(
            event_id=existing_event.id,
            idempotency_key=existing_event.idempotency_key,
            outbox_messages_created=0,
            deduplicated=True,
        )

    return EventIngestResponse(
        event_id=event.id,
        idempotency_key=event.idempotency_key,
        outbox_messages_created=len(outbox_rows),
        deduplicated=False,
    )


@app.get("/outbox", response_model=list[OutboxMessageResponse])
async def list_outbox_messages(status_filter: str | None = None, db: AsyncSession = Depends(get_db)):
    stmt = select(OutboxMessage).order_by(OutboxMessage.created_at.desc()).limit(50)
    if status_filter:
        stmt = stmt.where(OutboxMessage.status == status_filter)
    result = await db.scalars(stmt)
    return list(result.all())


@app.get("/dlq", response_model=list[OutboxMessageResponse])
async def list_dlq_messages(db: AsyncSession = Depends(get_db)):
    stmt = (
        select(OutboxMessage)
        .where(OutboxMessage.status == "DLQ")
        .order_by(OutboxMessage.updated_at.desc())
        .limit(100)
    )
    result = await db.scalars(stmt)
    return list(result.all())


@app.post("/dlq/{outbox_id}/replay", response_model=OutboxMessageResponse)
async def replay_dlq_message(outbox_id: str, db: AsyncSession = Depends(get_db)):
    msg = await db.scalar(select(OutboxMessage).where(OutboxMessage.id == outbox_id))
    if not msg:
        raise HTTPException(status_code=404, detail="Outbox message not found")
    if msg.status != "DLQ":
        raise HTTPException(status_code=400, detail=f"Cannot replay message in status '{msg.status}'; must be 'DLQ'")

    # Reset state to PENDING so the Outbox Relay picks it up cleanly on the next poll cycle
    msg.status = "PENDING"
    msg.attempt_count = 0
    msg.last_error = None
    await db.commit()
    await db.refresh(msg)
    return msg


@app.post("/mock-receiver/mode")
async def set_mock_receiver_mode(mode: str = Query(..., pattern="^(ok|fail_500|rate_limit_429|slow)$")):
    MOCK_RECEIVER_STATE["mode"] = mode
    return {"mode": MOCK_RECEIVER_STATE["mode"]}


@app.get("/mock-receiver/deliveries")
async def get_mock_deliveries():
    return {
        "mode": MOCK_RECEIVER_STATE["mode"],
        "count": len(MOCK_RECEIVER_STATE["received"]),
        "deliveries": MOCK_RECEIVER_STATE["received"][-25:],
    }


@app.post("/mock-receiver")
async def mock_webhook_receiver(
    request: Request,
    x_webhook_signature: str | None = Header(default=None),
    x_event_id: str | None = Header(default=None),
    x_delivery_attempt: str | None = Header(default=None),
):
    mode = MOCK_RECEIVER_STATE["mode"]
    if mode == "fail_500":
        raise HTTPException(status_code=500, detail="Simulated downstream 500 Internal Server Error")
    if mode == "rate_limit_429":
        raise HTTPException(status_code=429, detail="Simulated downstream 429 Too Many Requests")
    if mode == "slow":
        await asyncio.sleep(6.0)  # Exceeds worker's 5.0s httpx timeout

    payload = await request.json()
    sig_valid = (
        verify_signature(payload, "supersecret_signing_key_123", x_webhook_signature)
        if x_webhook_signature
        else False
    )

    record = {
        "event_id": x_event_id,
        "attempt": x_delivery_attempt,
        "signature_valid": sig_valid,
        "payload": payload,
    }
    MOCK_RECEIVER_STATE["received"].append(record)
    return {"received": True, "signature_valid": sig_valid}