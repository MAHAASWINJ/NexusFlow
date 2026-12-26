# ADR 0010: A distributed profile that runs on one machine

- Status: Accepted (U6).

## Decision

`nexusflow.stack` can run:

- 3 KRaft nodes, each both broker and controller, with replication 3, min.insync 2 and unclean leader
  election off;
- a Spark standalone master with 2 workers, built from pyspark's jars.

`deploy/compose/distributed.yml` runs the same topology on Linux. The broker-kill and worker-kill tests
run against both forms, and the Compose run is in CI. The single-broker, `local[1]` stack stays the
default.

## Consequences

- Replication, quorum, failover and task retry are tested for real. With the partition leader killed
  mid-stream, none of 30,000 records was lost or duplicated.
- It shows nothing about multi-machine throughput or network partitions, and the docs claim nothing
  about them.
- Windows needs a workaround. A partition that was hard-killed before Kafka wrote its topic id is moved
  aside before the broker starts, because a running broker on Windows cannot rename it.
