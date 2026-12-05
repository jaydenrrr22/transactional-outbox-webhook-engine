from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str = "postgresql+asyncpg://outbox:outbox_password@localhost:5432/webhook_engine"
    redis_url: str = "redis://localhost:6379/0"
    stream_name: str = "webhook:delivery:stream"
    consumer_group: str = "webhook-workers"
    delay_zset_name: str = "webhook:delivery:delayed"
    dlq_stream_name: str = "webhook:delivery:dlq"
    max_attempts: int = 5
    base_backoff_seconds: float = 1.0
    max_backoff_seconds: float = 30.0
    relay_batch_size: int = 50
    relay_poll_interval: float = 0.25


settings = Settings()