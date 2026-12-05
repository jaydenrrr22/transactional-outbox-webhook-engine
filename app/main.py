from contextlib import asynccontextmanager
from fastapi import Depends, FastAPI, Header, HTTPException, status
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
    # Fast-path idempotency check
    existing_event = await db.scalar(select(Event).where(Event.idempotency_key == idempotency_key))
    if existing_event:
        return EventIngestResponse(
            event_id=existing_event.id,
            idempotency_key=existing_event.idempotency_key,
            outbox_messages_created=0,
            deduplicated=True,
        )

    # Find all active subscriptions matching event_type
    subs_result = await db.scalars(select(Subscription).where(Subscription.event_type == body.event_type))
    subscriptions = list(subs_result.all())

    event = Event(
        idempotency_key=idempotency_key,
        event_type=body.event_type,
        payload=body.payload,
    )

    try:
        # Single ACID transaction: Event + all OutboxMessages commit together or roll back together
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
        # Handles concurrent duplicate requests racing past the initial SELECT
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