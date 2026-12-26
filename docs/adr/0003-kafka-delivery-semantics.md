# ADR 0003: At-least-once ingestion with de-duplication downstream

- Status: Accepted. Original entry: D6. Verified by integration and hard-kill tests.

## Decision

- **Producer:** idempotent, `acks=all`. Records that fail delivery or serialization go to the DLQ with
  the reason, the stage and the source coordinates.
- **Keys:** `customer_id`, so each customer's events stay in order within a partition.
- **Consumer:** commits synchronously after each processed batch, and flushes DLQ writes before the
  commit. This is at-least-once: a crash replays the batch and skips nothing.
- **De-duplication**, in layers: the consumer's bounded cache, Spark's state store keyed on
  `event_id`, and the warehouse upsert on `event_id`.

Exactly-once holds for the committed lake output and the warehouse, but not end to end through Kafka
transactions.

## Consequences

- No Kafka transactions are needed. Idempotent sinks are simpler and survive replays from any offset
  or from the DLQ.
- Kafka itself can hold duplicates, so every consumer must tolerate them.
