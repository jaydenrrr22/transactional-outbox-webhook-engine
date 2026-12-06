import random
import uuid
from locust import HttpUser, between, task


class WebhookIngestionUser(HttpUser):
    wait_time = between(0.01, 0.05)

    def on_start(self):
        # Ensure at least one active subscription exists for benchmark events
        self.client.post(
            "/subscriptions",
            json={
                "target_url": "http://api:8000/mock-receiver",
                "event_type": "benchmark.order.paid",
                "secret_key": "supersecret_signing_key_123",
            },
            name="/subscriptions [setup]",
        )

    @task(8)
    def ingest_unique_event(self):
        idem_key = f"bench-{uuid.uuid4()}"
        self.client.post(
            "/events",
            headers={"Idempotency-Key": idem_key},
            json={
                "event_type": "benchmark.order.paid",
                "payload": {
                    "order_id": random.randint(100000, 999999),
                    "amount": random.randint(1000, 250000),
                    "currency": "KRW",
                },
            },
            name="/events [unique]",
        )

    @task(2)
    def ingest_duplicate_retry_storm(self):
        # Simulates upstream producers retrying identical Idempotency-Keys under network jitter
        shared_key = f"bench-retry-bucket-{random.randint(1, 25)}"
        self.client.post(
            "/events",
            headers={"Idempotency-Key": shared_key},
            json={
                "event_type": "benchmark.order.paid",
                "payload": {"bucket": shared_key},
            },
            name="/events [idempotent-dedup]",
        )