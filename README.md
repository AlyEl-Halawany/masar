# Masar

[![CI](https://github.com/AlyEl-Halawany/masar/actions/workflows/ci.yml/badge.svg)](https://github.com/AlyEl-Halawany/masar/actions/workflows/ci.yml)

Event-driven order fulfilment: two Spring Boot services talking over Kafka, with a PostgreSQL
database behind each of them, a transactional outbox on the write side and an idempotent consumer
with retries and a dead letter queue on the read side.

The interesting part of this repository is not the CRUD. It is what happens between the moment an
order is committed to a database and the moment another service has acted on it, because that gap
is where distributed systems lose data.

![Architecture](docs/images/architecture.png)

## What it does

`order-service` accepts an order over HTTP, stores it, and records an `OrderPlaced` event in an
outbox table inside the same transaction. A background publisher moves those rows onto Kafka once
the broker acknowledges them, and only then does the order move from `PENDING` to `PLACED`.

`fulfilment-service` consumes `orders.placed`, reserves stock for every line, and records the
fulfilment. Every handler is idempotent on the event id, so a redelivery changes nothing. A record
that cannot be processed is retried with exponential backoff and then parked on `orders.placed.DLT`,
where it is also copied into a dead letter store the service exposes over HTTP.

![Event flow](docs/images/event-flow.png)

## Design decisions

**Transactional outbox.** Writing to the database and publishing to Kafka are two different systems
and cannot be made atomic without a distributed transaction. The outbox puts the event in the same
database as the business change, so one commit covers both. A publisher then moves rows to Kafka at
its own pace. The alternative, publishing inside the request, either fails the request when the
broker is down or commits an order that no consumer will ever hear about.

**At-least-once delivery, handled by idempotent consumers.** The publisher can crash after the broker
acknowledges a message and before it commits `published_at`, so the message is sent again. That is
accepted rather than fought: `fulfilment-service` claims the event id with
`INSERT ... ON CONFLICT DO NOTHING` in the same transaction as its effects, so the second delivery
inserts nothing and returns without touching stock.

**Stock is reserved by a guarded update.** `UPDATE inventory SET available = available - :q WHERE sku = :sku AND available >= :q`
checks and decrements in one statement. Two consumers racing for the last unit cannot both succeed,
and no lock is held while the application decides what to do.

**Retries where they can help, dead letters where they cannot.** Malformed payloads and empty shelves
will not look different on the fourth attempt, so those exceptions are marked non-retryable and go
straight to the dead letter topic. Everything else is retried four times with exponential backoff
before being parked. The consumer never blocks a partition on a record it cannot handle.

**Replay is manual.** Dead letters are stored with the topic, partition, offset and the failure
reason, and the API can put one back on its original topic. Automating replay turns a poison message
into an endless loop, so an operator decides when another attempt is worth it.

Each of these has a short record in [docs/decisions](docs/decisions), and
[docs/study-guide.md](docs/study-guide.md) explains them in plain language, including the questions
an interviewer is likely to ask about them.

## Running it

```bash
docker compose up --build
```

That starts PostgreSQL (one server, a database per service), a single node Kafka broker in KRaft
mode, and both services. Then:

```bash
# place an order
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"3f1b9c1e-3f5b-4a3c-9c2e-6d2f8a1b7c10",
       "lines":[{"sku":"SKU-KEYBOARD","quantity":2,"unitPrice":49.90},
                {"sku":"SKU-MOUSE","quantity":1,"unitPrice":19.50}]}'
```

The response comes back `PENDING`. A moment later the same order is `PLACED`, and the fulfilment
service has reserved the stock:

```bash
curl -s http://localhost:8080/api/orders/<orderId>
curl -s http://localhost:8081/api/fulfilments/<orderId>
curl -s http://localhost:8081/api/inventory
```

The same exchange, captured from the end-to-end run:

![API walkthrough](docs/images/api-walkthrough.png)

Seeded SKUs are `SKU-KEYBOARD`, `SKU-MOUSE`, `SKU-MONITOR`, `SKU-DOCK` and `SKU-HEADSET`. Asking for
more than the shelf holds parks the event on the dead letter topic instead of overselling.

### Watching the failure paths

```bash
# an order bigger than the shelf
curl -s -X POST http://localhost:8080/api/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"3f1b9c1e-3f5b-4a3c-9c2e-6d2f8a1b7c10",
       "lines":[{"sku":"SKU-MONITOR","quantity":100000,"unitPrice":189.00}]}'

# the record is now parked, with the reason it failed
curl -s http://localhost:8081/api/dead-letters

# and can be replayed once stock exists again
curl -s -X POST http://localhost:8081/api/dead-letters/1/replay
```

## Operations page

`order-service` serves a small server-rendered console at `/ops` (and `/` redirects to it). It has no
build step and no JavaScript: it is one Thymeleaf template, so it still works when the thing that is
broken is the frontend.

![Operations page](docs/images/ops-page.png)

It shows three things and nothing else:

- **Orders** with their status and how they got there. The transition line is derived from real data,
  not a status history table: `created_at` on the order and `published_at` on its outbox row give
  "PENDING -> PLACED at 19:19:11 UTC (2s after the order was taken)", and an order still waiting
  reads "waiting for the broker for 3s".
- **Outbox backlog**: rows waiting, rows published, the age of the oldest waiting row, and the
  waiting entries with their attempt count and last error.
- **Dead letters**, with the reason the consumer gave up and a replay button that posts to
  `/ops/dead-letters/{id}/replay`.

Two deliberate limits. The page is served by the order service but dead letters belong to the
fulfilment service, so it reads them over HTTP and says "dead letters are not visible right now" when
that service does not answer, rather than showing an empty list that would read as "all clear".
And it does not show a status history it does not have: only the two timestamps that exist are shown.

The page reads `GET /api/orders`, `GET /api/outbox`, `GET /api/outbox/stats` and the fulfilment
service's `GET /api/dead-letters`. Point it at the fulfilment service with
`masar.ops.fulfilment-base-url` (set to `http://fulfilment-service:8081` in compose and Kubernetes).

## API

| Service | Endpoint | Purpose |
| --- | --- | --- |
| order-service | `POST /api/orders` | place an order |
| order-service | `GET /api/orders/{id}` | order state, `PENDING` until the broker has the event |
| order-service | `GET /api/orders?limit=20` | recent orders |
| order-service | `GET /api/outbox/stats` | pending and published counts, oldest pending age |
| order-service | `GET /api/outbox?limit=20` | outbox entries still waiting to be published |
| order-service | `GET /ops` | the operations page |
| fulfilment-service | `GET /api/fulfilments/{orderId}` | fulfilment for an order |
| fulfilment-service | `GET /api/fulfilments?limit=20` | recent fulfilments |
| fulfilment-service | `GET /api/inventory` | current stock |
| fulfilment-service | `GET /api/dead-letters` | records the consumer gave up on |
| fulfilment-service | `POST /api/dead-letters/{id}/replay` | republish a dead letter |

Both services expose `/actuator/health` with liveness and readiness groups, plus Micrometer metrics:
`masar.outbox.published`, `masar.outbox.publish.failures`, `masar.fulfilment.processed` and
`masar.fulfilment.duplicates`.

## Tests

```bash
mvn verify
```

35 tests, no Docker required. The integration tests run against a real PostgreSQL server and a real
Kafka broker started inside the test JVM, because the guarantees depend on PostgreSQL specifics
(`FOR UPDATE SKIP LOCKED`, `ON CONFLICT DO NOTHING`, a guarded `UPDATE`) and on real consumer
behaviour.

- `order-service`: 19 tests. Unit tests for the service and the publisher, an API suite over the real
  schema, and a pipeline test that places an order, drives the publisher and reads the record back
  off Kafka.
- `fulfilment-service`: 13 tests. Unit tests for the handler and the dead letter store, a consumer
  suite covering duplicate delivery, a poison payload and a partial reservation that must roll back,
  and an API suite.
- `e2e`: 4 tests. Boots both services as separate applications against one broker and one database
  server, then drives them over HTTP: an order posted to one service is fulfilled by the other, a
  redelivered event is applied once, an unprocessable record is parked with its reason, and the
  operations page is rendered from a platform that has orders, a backlog and a dead letter.

![End to end run](docs/images/e2e-run.png)

## Kubernetes

```bash
kind create cluster --name masar
docker build -t masar/order-service:latest -f order-service/Dockerfile .
docker build -t masar/fulfilment-service:latest -f fulfilment-service/Dockerfile .
kind load docker-image masar/order-service:latest masar/fulfilment-service:latest
kubectl apply -k deploy/k8s
kubectl -n masar port-forward svc/order-service 8080:8080
kubectl -n masar port-forward svc/fulfilment-service 8081:8081
```

The manifests run a single Postgres instance with a database per service, a single Kafka broker in
KRaft mode, and two replicas of each service with startup, liveness and readiness probes. Two
replicas of the publisher are safe because of `SKIP LOCKED`; two replicas of the consumer are safe
because of the idempotency claim.

## What has been run, and what has only been read

Honest scope, because a README that claims more than it proves is worse than a short one:

- Run: the whole build, all 29 tests, the two services and both failure paths, against real
  PostgreSQL and real Kafka. The screenshots above are captured from that run.
- Written and validated as YAML, not executed here: `docker-compose.yml`, the Kubernetes manifests
  and the GitHub Actions workflow. They were checked for syntax and for the ports, environment
  variables and probe paths the code actually uses, but the machine this was built on has no Docker
  daemon, so nothing was started from them. The code they deploy is the code the tests exercise.

## Layout

```
contracts/            integration events and topic names shared by both services
order-service/        write side: REST API, outbox, publisher
fulfilment-service/   read side: consumer, stock, dead letters, replay API
e2e/                  boots both services and drives them over HTTP
deploy/k8s/           manifests for a local cluster
deploy/local/         database bootstrap for docker compose
docs/                 study guide, decision records, images
```
