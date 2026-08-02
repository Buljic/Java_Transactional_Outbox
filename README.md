# Transactional Outbox Pattern (Java 25 + Spring Boot 4)

This project started from a question I kept running into in messaging setups: a service that needs to save business state and also publish an event about it, where the two writes are to completely different systems. If you write the row and the event separately, one of them can fail and you end up with state that says one thing and events that say another. That is the dual-write problem.

The transactional outbox pattern moves the event write into the same database transaction as the business write. The service saves an activation order and an outbox_event row atomically in PostgreSQL, and a separate dispatcher polls the outbox table and publishes the events to Kafka later. The business transaction never depends on Kafka being reachable, and the dispatcher gives you retries for free because the events live in the same database as the state they describe.

The stack is Java 25 with Spring Boot 4.0.3, PostgreSQL 18 with Flyway migrations, Apache Kafka 3.9 in KRaft mode (no Zookeeper), Micrometer metrics through Actuator, and Testcontainers for the integration tests.

## How it works

POST /api/activations takes a customerId, an msisdn and a required Idempotency-Key header. Inside one @Transactional boundary the service claims the idempotency key with an INSERT ... ON CONFLICT DO NOTHING, creates the activation order, writes a PENDING outbox event, and binds the key to the order. First request returns 201 Created, a retry with the same key returns the existing order with 200 OK.

The dispatcher runs on a schedule and picks up pending events with SELECT ... FOR UPDATE SKIP LOCKED, so multiple dispatcher instances cannot grab the same rows. It publishes each event and marks it SENT. A failed publish is retried with exponential backoff, 2 seconds base, capped at 2 minutes, and after 10 retries the event is marked FAILED with the last error. The polling interval is 5 seconds and the batch size is 20 events per cycle.

The publisher itself is pluggable. The default is a logging publisher that just writes the event to the log, which is handy for running the app without a broker. With outbox.publisher.type=kafka it switches to the Kafka publisher, which sends to topic outbox.activation_order with the aggregate id as the partition key and waits for a synchronous ack. The Kafka side is configured with acks=all and producer retries disabled, because the outbox dispatcher is the retry mechanism here.

There is a small consumer listening on the same topic that logs what it receives, mainly as proof that the full loop works end to end: HTTP, database, dispatcher, Kafka, consumer.

Metrics are exposed through Actuator: outbox.events.dispatched, outbox.events.retried and outbox.events.failed counters, plus a summary of events processed per dispatcher cycle, with /actuator/health, /actuator/metrics and /actuator/info enabled. Errors come back as a consistent JSON shape with timestamp, status, error, message and path, covering validation failures, a missing Idempotency-Key header and unexpected exceptions.

## Running it

For a quick run with just PostgreSQL (the logging publisher is the default):

```bash
docker compose up -d postgres
mvn spring-boot:run
```

For the full stack with Kafka, so events actually flow to the consumer:

```bash
docker compose up --build
```

Create an activation and check idempotency:

```bash
curl -i -X POST http://localhost:8080/api/activations \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-key-1" \
  -d '{"customerId":"customer-1","msisdn":"48123123123"}'

# Same key again: 200 OK with the same order
curl -i -X POST http://localhost:8080/api/activations \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-key-1" \
  -d '{"customerId":"customer-1","msisdn":"48123123123"}'

curl http://localhost:8080/actuator/metrics/outbox.events.dispatched
```

## Tests

mvn test spins up PostgreSQL and Kafka via Testcontainers (Docker required). The coverage is:

- order and outbox event created atomically in one transaction
- same idempotency key returns the same order with 200
- dispatcher retries after a failure and then marks the event sent
- event marked FAILED after max retries
- structured 400 responses for an invalid body and for a missing Idempotency-Key header
- the end-to-end Kafka flow, asserting the consumer actually receives the published event

## What is not done

- The consumer only logs events, it is a proof of the flow and not a real downstream service.
- There is no dead-letter queue. Events that exhaust their retries stay in the outbox table marked FAILED with the last error, visible for manual inspection.
- The dispatcher is a single-node scheduler. SKIP LOCKED makes it safe to run more than one instance, but the project never exercises that.
- No authentication or authorization, the API is open.
