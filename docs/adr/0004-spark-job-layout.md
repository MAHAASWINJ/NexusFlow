# ADR 0004: One Spark application, a checkpoint per query, Gold reads Silver

- Status: Accepted. Original entry: D10.

## Decision

- Six streaming queries (Bronze, Silver, Quarantine and three Gold) run in one application.
- Each query has its own checkpoint, so restarting one never rewinds another.
- If any query stops, the application stops and the supervisor restarts it.
- Gold queries read Silver files, not Kafka, so they inherit its validation and de-duplication.
- Window and de-duplication state lives in RocksDB, off the JVM heap.

## Consequences

- One JVM fits the 7 GB machine. The cost is that all six queries share its cores, which accounts
  for most of the remaining end-to-end latency (data-engineering.md).
- Python validation runs once per input partition. On Windows every Python task starts a worker
  process, so the input is coalesced first (ADR 0008).
