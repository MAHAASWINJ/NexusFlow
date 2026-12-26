# ADR 0005: Parquet without Delta Lake or Iceberg

- Status: Accepted. Original entry: D11.

## Decision

Plain Parquet, with Spark's file-sink commit log for the streams and dynamic partition overwrite for
the batch Gold tables.

## Consequences

- Committed streaming output is exactly-once and batch rebuilds are idempotent, with no extra dependency.
- Accepted costs: many small files in the streaming layers, non-atomic batch partition overwrites and
  no time travel.
- Revisit this if concurrent writers or row-level deletes (for example GDPR erasure) become requirements.
