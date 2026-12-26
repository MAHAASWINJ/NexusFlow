# ADR 0008: Coalesce the Kafka input before Python validation

- Status: Accepted (U4). Measurements in data-engineering.md.

## Context

On a fixed slice of 20,400 records, validation took 1.9 s in plain Python but 49 s through Spark with
12 partitions. Each Kafka partition became a Python task, and on Windows every task starts a new
Python worker (about 3 s).

## Decision

Before `mapInPandas`, the input is coalesced to `VALIDATION_PARTITIONS` partitions. The default is
Spark's default parallelism, which is the number of cores Spark has.

## Consequences

- Median end-to-end latency fell from 96 s to 36.5 s (one run each), and the hard-kill recovery test
  still passes.
- The Python stage's parallelism is capped at the core count, which is all it can use anyway. On a
  cluster with more cores than Kafka partitions, the setting can be raised.
