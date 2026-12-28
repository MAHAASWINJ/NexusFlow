# ADR 0001: Native runtime instead of Docker

- Status: Accepted (2026-12-26). Supersedes the container parts of D1, D3, D5, D7, D12 and D13 in `design-decisions.md`.
- Original entry: D14.

## Context

The development machine has 7 GB of RAM and a full C: drive. Docker Desktop's VM took 1.5-3.5 GB on its
own, hung or restarted under load, and finally could not start because C: had no room for its logs.
The project owner asked for the platform to run without Docker.

## Decision

Every component runs as a native process managed by `python -m nexusflow.stack` (init, up, down, status,
logs, and a restart-on-crash supervisor):

- PostgreSQL uses its own cluster directory.
- Kafka 3.9.1 is a checksum-verified release in `tools/kafka`.
- Spark is the pyspark package in `local[n]`.
- The lake is the local file system.
- `winutils.exe` is replaced by a 100-line Hadoop file-system class compiled at init.

The API image and the Compose form of the distributed profile, used only by CI, were removed on 2026-12-28.
GitHub's CI still starts its own PostgreSQL and Kafka service containers for the integration tests.

## Consequences

- The platform starts in about a minute and needs no admin rights.
- Windows quirks have to be handled in code:
  - Kafka cannot rename memory-mapped segments, so topics are never deleted, and stray partitions are
    set aside before a broker starts (ADR 0010).
  - Background processes get no SIGTERM, so services are hard-killed and recover from their logs and
    checkpoints, which the hard-kill tests exercise.
- CI checks Linux with the integration tests and a native quickstart from a fresh clone. The broker- and
  worker-kill tests have to be started by hand.
