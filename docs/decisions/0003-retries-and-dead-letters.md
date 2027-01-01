# 0003. Bounded retries, then a dead letter topic

Status: accepted

## Context

Some failures clear themselves (a database blip, a timeout). Some never will (a malformed payload, an
empty shelf). Blocking a partition on either stops every order behind it.

## Decision

Retry four times with exponential backoff. Mark malformed payloads and insufficient stock as
non-retryable so they skip the retries. When retries are exhausted, publish the record to
`orders.placed.DLT`, copy it into a `dead_letters` table with the original coordinates and the
failure reason, and expose it for inspection and manual replay.

## Consequences

- One bad record cannot stall a partition.
- Nothing is dropped: the payload survives in both the topic and the table.
- Replay is manual, so an operator has to notice and act. That is deliberate: an automatic loop on a
  permanent failure is worse than a queue that waits.
