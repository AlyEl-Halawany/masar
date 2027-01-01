# 0001. Transactional outbox for publishing orders

Status: accepted

## Context

An order must be stored in PostgreSQL and announced on Kafka. Publishing inside the request makes the
request depend on the broker and can still leave a committed order with no event. Publishing after
the commit can lose the event on a crash between the two.

## Decision

Write the event into an `outbox` table in the same transaction as the order. A scheduled publisher
locks unpublished rows with `FOR UPDATE SKIP LOCKED`, sends them to Kafka and marks them published in
the same transaction.

## Consequences

- The database can never hold an order without its event.
- Delivery becomes at-least-once, so consumers must deduplicate.
- Published rows need a retention job, which this repository does not have yet.
