# Transactional Outbox & Reliable Webhook Delivery Engine

An asynchronous, fault-tolerant webhook delivery engine built with **FastAPI**, **PostgreSQL 16**, **Redis Streams**, and **Docker Compose**. Designed to eliminate the **dual-write problem** between primary database commits and external message publication while guaranteeing at-least-once, HMAC-signed webhook delivery.

---

## Architecture

```text
  Producer Service
         │  POST /events (Idempotency-Key)
         ▼
  ┌──────────────────────────────────────────────────────────┐
  │ FastAPI Ingestion Service                                │
  │  • Deduplicates via UNIQUE(idempotency_key)              │
  │  • Single ACID txn: INSERT events + INSERT outbox_msgs   │
  └─────────────────────────┬────────────────────────────────┘
                            │
                            ▼
                 ┌────────────────────┐
                 │   PostgreSQL 16    │
                 │  (events, outbox)  │
                 └─────────┬──────────┘
                           │ SELECT ... FOR UPDATE SKIP LOCKED
                           ▼
                 ┌────────────────────┐
                 │   Outbox Relay     │
                 └─────────┬──────────┘
                           │ XADD webhook:delivery:stream
                           ▼
                 ┌────────────────────┐       ZADD (Exponential Backoff + Jitter)
                 │   Redis Streams    │◄───────┐
                 │  (Consumer Group)  │        │
                 └─────────┬──────────┘        │
                           │ XREADGROUP        │ (Retry < max_attempts)
                           ▼                   │
                 ┌────────────────────┐        │
                 │  Delivery Worker   ├────────┘
                 │  (HMAC-SHA256 +    │
                 │   Async httpx)     ├────────► Dead-Letter Queue (/dlq)
                 └─────────┬──────────┘          (Manual Replay: POST /dlq/{id}/replay)
                           │ HTTP POST + X-Webhook-Signature
                           ▼
                 Downstream Webhook Receiver
```

### Throughput & Latency Benchmark (`Locust`)

Measured over a 30-second sustained burst with **100 concurrent producers** (`-u 100 -r 20 -t 30s`) against the Docker Compose stack (`FastAPI` + `PostgreSQL 16` + `Redis 7` + `Relay` + `Worker`):

| Endpoint / Workload                           | Requests  | Throughput (RPS) | p50 Latency | p95 Latency | p99 Latency | Error Rate |
| :-------------------------------------------- | :-------: | :--------------: | :---------: | :---------: | :---------: | :--------: |
| `POST /events` (unique ACID outbox writes)    |   6,933   |   232.81 req/s   |   320 ms    |   430 ms    |   500 ms    | **0.00%**  |
| `POST /events` (concurrent idempotency dedup) |   1,828   |   61.38 req/s    |   280 ms    |   390 ms    |   470 ms    | **0.00%**  |
| **Aggregated Total**                          | **8,861** | **297.55 req/s** | **310 ms**  | **430 ms**  | **500 ms**  | **0.00%**  |
