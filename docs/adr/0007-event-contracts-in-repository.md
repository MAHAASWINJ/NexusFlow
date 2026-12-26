# ADR 0007: Event contracts as generated JSON Schema files, checked in CI

- Status: Accepted (U4).

## Context

Two event versions (v1 and v2) were normalized in code, but nothing stopped an incompatible change.

## Decision

`contracts/events/ecommerce-event.v<N>.json` (JSON Schema 2020-12) is generated from `schema.py`.
CI fails if the files are out of date, or if a published version changed in a way that breaks
existing readers: a new required field, a removed or narrowed value, or a closed object. There is no
schema registry server.

## Consequences

- Contracts are reviewed in pull requests like code, and nothing extra has to be deployed or kept
  highly available.
- Producers are not checked against the registry at runtime. Validation happens in the consumer and in
  Spark, which already route violations to the DLQ or Quarantine. A registry server (Confluent or Glue
  Schema Registry) would be the next step once several teams produce events.
