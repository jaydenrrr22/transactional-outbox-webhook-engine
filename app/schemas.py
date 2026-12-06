from datetime import datetime
from typing import Any
from pydantic import BaseModel, Field, HttpUrl


class SubscriptionCreate(BaseModel):
    target_url: HttpUrl
    event_type: str = Field(..., min_length=1, max_length=100, examples=["payment.succeeded"])
    secret_key: str = Field(..., min_length=16, max_length=128)


class SubscriptionResponse(BaseModel):
    id: str
    target_url: str
    event_type: str
    created_at: datetime

    model_config = {"from_attributes": True}


class EventCreate(BaseModel):
    event_type: str = Field(..., min_length=1, max_length=100, examples=["payment.succeeded"])
    payload: dict[str, Any]


class EventIngestResponse(BaseModel):
    event_id: str
    idempotency_key: str
    outbox_messages_created: int
    deduplicated: bool = False


class OutboxMessageResponse(BaseModel):
    id: str
    event_id: str
    subscription_id: str
    status: str
    attempt_count: int
    last_error: str | None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}