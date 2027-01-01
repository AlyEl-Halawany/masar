# 0002. Deduplicate on the event id inside the consumer transaction

Status: accepted

## Context

The producer guarantees at-least-once delivery. Kafka offsets cannot be committed atomically with a
database write, so a crash between the two either repeats or skips a record.

## Decision

Each event carries an id created when the outbox row is written. The consumer claims it with
`INSERT INTO processed_events ... ON CONFLICT DO NOTHING` in the same transaction as its effects, and
returns without doing anything when the claim finds the row already there.

## Consequences

- A redelivery is a no-op.
- A failed handler rolls back its claim, so the event can be retried.
- The claim table grows with every event and needs its own retention policy.
