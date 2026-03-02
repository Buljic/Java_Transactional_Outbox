# Transactional Outbox Pattern (Java 25 + Spring Boot 4)

A production-grade implementation of the **Transactional Outbox pattern** that solves the dual-write problem in distributed systems. Business state and integration events are written atomically in a single database transaction, then asynchronously dispatched to Kafka with at-least-once delivery guarantees.

## Tech Stack

- **Java 25** / **Spring Boot 4.0.3**
- **PostgreSQL 18** with Flyway migrations
- **Apache Kafka** (KRaft mode, no Zookeeper)
- **Micrometer** metrics via Spring Boot Actuator
- **Testcontainers** for integration tests (PostgreSQL + Kafka)
- **Docker Compose** for local development

## Why Outbox?

When a service needs to both:

1. Persist business state (e.g., `activation_order`), and
2. Publish an integration event to Kafka,

doing both directly is a **dual-write problem**. If one succeeds and the other fails, state and events diverge. The outbox pattern avoids this by writing business data and event data into the same database transaction. A separate dispatcher publishes outbox records asynchronously and marks them as sent.

## Architecture

```
  POST /api/activations
         │
         ▼
  ┌──────────────┐
  │  Controller   │  Validates request + Idempotency-Key header
  └──────┬───────┘
         ▼
  ┌──────────────┐    ┌─────────────────────────────────────┐
  │   Service     │───▶│  Single @Transactional boundary      │
  └──────┬───────┘    │  1. Claim idempotency key (UPSERT)   │
         │            │  2. Create ActivationOrder            │
         │            │  3. Create OutboxEvent (PENDING)      │
         │            │  4. Bind idempotency key to order     │
         │            └─────────────────────────────────────┘
         ▼
  ┌──────────────┐    ┌─────────────────────────────────────┐
  │  Dispatcher   │───▶│  Scheduled every 5s                  │
  │  (Poller)     │    │  SELECT ... FOR UPDATE SKIP LOCKED   │
  └──────┬───────┘    │  Publish → mark SENT                 │
         │            │  Failure → exponential backoff        │
         │            │  Max retries exceeded → mark FAILED   │
         ▼            └─────────────────────────────────────┘
  ┌──────────────┐
  │    Kafka      │  Topic: outbox.activation_order
  └──────┬───────┘   Key: aggregateId (partition ordering)
         ▼
  ┌──────────────┐
  │   Consumer    │  Logs consumed events (end-to-end proof)
  └──────────────┘
```

## Key Features

### Atomic Writes
Business entity + outbox event + idempotency key are persisted in a **single database transaction**. All or nothing.

### Idempotency
- `Idempotency-Key` header required on every request
- First request: creates order, returns `201 Created`
- Retry with same key: returns existing order, `200 OK`
- Race-safe via PostgreSQL `INSERT ... ON CONFLICT DO NOTHING`

### Reliable Dispatch
- `FOR UPDATE SKIP LOCKED` — safe for concurrent dispatcher instances
- **Exponential backoff** on failure (2s base, capped at 2min)
- **Dead-letter strategy** — events marked `FAILED` after max retries (default: 10)

### Pluggable Publisher
- `OutboxPublisher` interface with two implementations:
  - `LoggingOutboxPublisher` (default) — logs events, no broker needed
  - `KafkaOutboxPublisher` — publishes to Kafka with synchronous ack
- Switch via config: `outbox.publisher.type=log|kafka`

### Observability
- **Custom Micrometer metrics:**
  - `outbox.events.dispatched` — events successfully sent
  - `outbox.events.retried` — events scheduled for retry
  - `outbox.events.failed` — events permanently failed
  - `outbox.dispatcher.batch.size` — events processed per cycle
- **Actuator endpoints:** `/actuator/health`, `/actuator/metrics`, `/actuator/info`

### Structured Error Handling
- `@RestControllerAdvice` with consistent JSON error responses
- Handles: validation errors, missing headers, malformed JSON, internal errors
- Response format: `{ timestamp, status, error, message, path }`

## REST API

### Create Activation

```
POST /api/activations
Headers:
  Content-Type: application/json
  Idempotency-Key: <unique-string>

Body:
{
  "customerId": "customer-1",
  "msisdn": "48123123123"
}

Response (201 Created | 200 OK):
{
  "id": "uuid",
  "customerId": "customer-1",
  "msisdn": "48123123123",
  "status": "CREATED",
  "createdAt": "2025-01-01T00:00:00Z",
  "updatedAt": "2025-01-01T00:00:00Z"
}

Error Response (400 Bad Request):
{
  "timestamp": "2025-01-01T00:00:00Z",
  "status": 400,
  "error": "Bad Request",
  "message": "msisdn: must match \"^[1-9][0-9]{7,14}$\"",
  "path": "/api/activations"
}
```

## Database Schema

Managed by Flyway (`V1__init_schema.sql`):

| Table | Purpose |
|---|---|
| `activation_order` | Business entity |
| `outbox_event` | Pending/sent/failed events with retry tracking |
| `idempotency_key` | Deduplication via claim-then-bind pattern |

Key indexes: `idx_outbox_event_dispatch` (status + next_attempt_at) for efficient polling.

## Run Locally

### Prerequisites

- Java 25
- Maven 3.9+
- Docker

### Option 1: App locally + Postgres in Docker

```bash
# Start Postgres only
docker compose up -d postgres

# Run app (uses LoggingOutboxPublisher by default)
mvn spring-boot:run
```

### Option 2: Full stack with Kafka (Docker Compose)

```bash
docker compose up --build
```

This starts PostgreSQL + Kafka + the app with `outbox.publisher.type=kafka`. Events flow end-to-end: HTTP → DB → Dispatcher → Kafka → Consumer.

### Test it

```bash
# Create activation
curl -i -X POST http://localhost:8080/api/activations \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-key-1" \
  -d '{"customerId":"customer-1","msisdn":"48123123123"}'

# Idempotent retry (returns 200 OK, same order)
curl -i -X POST http://localhost:8080/api/activations \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-key-1" \
  -d '{"customerId":"customer-1","msisdn":"48123123123"}'

# Check metrics
curl http://localhost:8080/actuator/metrics/outbox.events.dispatched
```

## Tests

Integration tests use **Testcontainers** (requires Docker):

```bash
mvn test
```

| Test | What it verifies |
|---|---|
| `createsOrderAndOutboxAtomically` | Order + event created in single transaction |
| `returnsExistingOrderForSameIdempotencyKey` | Idempotency: same key → same order, 200 OK |
| `dispatcherRetriesAfterFailureThenMarksSent` | Retry with backoff, then successful delivery |
| `marksEventAsFailedAfterMaxRetries` | Dead-letter: event marked FAILED after 3 retries |
| `returnsStructuredErrorForInvalidBody` | 400 with structured JSON for validation errors |
| `returnsStructuredErrorForMissingIdempotencyHeader` | 400 when Idempotency-Key header is missing |
| `publishesEventToKafkaAndConsumerReceivesIt` | End-to-end: HTTP → DB → Kafka → Consumer |

## Configuration

| Property | Default | Description |
|---|---|---|
| `outbox.publisher.type` | `log` | Publisher implementation (`log` or `kafka`) |
| `outbox.dispatcher.enabled` | `true` | Enable/disable scheduled polling |
| `outbox.dispatcher.batch-size` | `50` | Max events per poll cycle |
| `outbox.dispatcher.fixed-delay` | `PT5S` | Polling interval |
| `outbox.dispatcher.base-backoff` | `PT2S` | Base delay for exponential backoff |
| `outbox.dispatcher.max-backoff` | `PT2M` | Maximum backoff cap |
| `outbox.dispatcher.max-retries` | `10` | Retries before marking FAILED |

## Package Layout

```
com.example.outboxdemo
├── api/          REST controller, DTOs, global error handler
├── config/       Clock bean, conditional Kafka config
├── consumer/     Kafka event consumer
├── domain/       JPA entities, enums, transactional service
├── outbox/       Dispatcher, publisher interface + implementations
└── persistence/  Spring Data repositories
```
