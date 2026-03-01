# Transactional Outbox Demo (Java 25 + Spring Boot 4)

Demo of the Transactional Outbox pattern with:

- Java 25
- Spring Boot 4.0.3
- Spring Data JPA + Flyway
- PostgreSQL
- Testcontainers integration tests

## Why Outbox?

When a service needs to both:

1. Persist business state (for example, `activation_order`), and
2. Publish an integration event (for example, to Kafka),

doing both directly is a **dual-write problem**. If one succeeds and the other fails, state and events diverge.

The outbox pattern avoids this by writing business data and event data into the same database transaction. A separate dispatcher publishes outbox records asynchronously and marks them as sent.

## Architecture

### REST API

- `POST /api/activations`
- Requires `Idempotency-Key` header
- Creates an activation order and a matching outbox event in one transaction
- If the same `Idempotency-Key` is sent again, returns the original order (`200 OK` instead of `201 Created`)

### Tables

- `activation_order(id, customer_id, msisdn, status, created_at, updated_at)`
- `outbox_event(id, aggregate_type, aggregate_id, event_type, payload_json, status, retry_count, next_attempt_at, created_at, sent_at)`
- `idempotency_key(key, activation_order_id, created_at)`

Schema is managed by Flyway migration: `V1__init_schema.sql`.

### Dispatcher

- A scheduled job polls `outbox_event` rows with `status='PENDING'` and due `next_attempt_at`
- Uses `FOR UPDATE SKIP LOCKED` for safe concurrent workers
- Publishes through `OutboxPublisher` interface
- Default `LoggingOutboxPublisher` logs payloads (no Kafka required)
- On success: mark `SENT` and set `sent_at`
- On failure: increment `retry_count` and set `next_attempt_at` via exponential backoff

### Observability

Spring Boot Actuator is enabled (`/actuator/health`, `/actuator/metrics`, `/actuator/info`).

## Run Locally

### Prerequisites

- Java 25
- Maven 3.9+
- Docker (for Postgres and optional app container)

### Start app against local Postgres

1. Start Postgres:

```bash
docker compose up -d postgres
```

2. Run the app:

```bash
mvn spring-boot:run
```

3. Create activation:

```bash
curl -i -X POST http://localhost:8080/api/activations \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-key-1" \
  -d "{\"customerId\":\"customer-1\",\"msisdn\":\"48123123123\"}"
```

4. Repeat same request with same `Idempotency-Key` to get idempotent response (`200 OK` and same order id).

### Run with Docker Compose (app + Postgres)

```bash
docker compose up --build
```

## Tests

Integration tests use Testcontainers PostgreSQL and cover:

1. Atomic write of activation order + outbox event
2. Idempotency key behavior (same key returns existing order)
3. Dispatcher retry behavior with simulated publisher failure

Run:

```bash
mvn test
```

## Package Layout

- `api` REST DTOs + controller
- `domain` entities + transactional application service
- `persistence` Spring Data repositories
- `outbox` dispatcher and publisher abstraction
- `config` infrastructure configuration (clock bean)
