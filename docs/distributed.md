# Distributed profile

The default stack runs one Kafka broker and Spark in `local[1]`. The **distributed profile** runs the same
components as clusters, so replication, leader failover and executor loss are exercised:

| Component | Default stack | Distributed profile |
|---|---|---|
| Kafka | 1 KRaft broker (`127.0.0.1:19092`), replication 1 | 3 KRaft nodes, each broker + controller (`19192`, `19292`, `19392`; controllers on the next port); replication factor 3, `min.insync.replicas` 2, unclean leader election off, internal topics replicated 3 times |
| Spark | `local[1]` inside the driver | standalone master (`spark://127.0.0.1:17077`, UI `18080`) + 2 workers (1 core, 1 GB each); one 512 MB executor per worker |
| Producer | idempotent, `acks=all` | unchanged: with min.insync 2, an acknowledged write is on at least two brokers |

**What this is and is not.** All nodes run on one machine, as separate processes (native) or
containers (Compose). That tests the *distributed behaviour* — replication, quorum, failover, task
retry on another executor — but not the throughput of several machines, network partitions between
hosts, or disk failure. No throughput claims are made from it.

## Running it

Native (Windows or Linux; uses `tools/kafka` and pyspark's bundled jars, nothing extra to download):

```bash
python -m nexusflow.stack up kafka-cluster    # 3 brokers; storage is formatted on first start
python -m nexusflow.stack up spark-cluster    # master + 2 workers
python -m nexusflow.stack up distributed      # both
python -m nexusflow.stack down distributed
```

Linux with Docker ([`deploy/compose/distributed.yml`](../deploy/compose/distributed.yml), the same ports;
Spark nodes use [`docker/spark.Dockerfile`](../docker/spark.Dockerfile): Java 21 and Python 3.12 with
the pinned pyspark/pandas/pyarrow, so pandas UDFs run on the executors with the driver's Python version):

```bash
docker compose -f deploy/compose/distributed.yml up -d --build --wait
```

Pointing the platform at it (`.env`):

```bash
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19192,127.0.0.1:19292,127.0.0.1:19392
KAFKA_REPLICATION_FACTOR=3          # topics created by bootstrap/publish
KAFKA_MIN_INSYNC_REPLICAS=2
SPARK_MASTER=spark://127.0.0.1:17077
```

`ensure_topics` refuses `min.insync.replicas` greater than the replication factor (every `acks=all`
write would fail). With a standalone master, `build_spark` ships the Kafka connector jars to executors,
caps the application at 2 cores, and starts Python workers with `SPARK_EXECUTOR_PYTHON` (default: the
driver's interpreter). Checkpoints and the lake are on the local file system, which every node of a
one-machine cluster shares; on several machines they would need shared storage (S3 in the AWS
design, [aws.md](aws.md)).

## Failure tests

`tests/distributed/` (marker `distributed`) runs against either form: `NEXUSFLOW_CLUSTER=native`
(default) kills processes through `nexusflow.stack`, `NEXUSFLOW_CLUSTER=compose` kills containers.

| Test | What happens | Checked |
|---|---|---|
| `test_leader_kill_mid_stream_loses_and_duplicates_nothing` | 30,000 keyed records with an idempotent `acks=all` producer; after 10,000 are acknowledged, the leader of partition 0 is killed (no clean shutdown) and the remaining 20,000 are produced during the failover | 0 delivery errors; all 30,000 read back exactly once; a surviving broker leads; after restart the broker rejoins every ISR |
| `test_two_brokers_down_means_no_acknowledged_writes` | two of three brokers killed, 20 writes sent | none acknowledged (min.insync 2); after restart, full ISR and writes succeed again |
| `test_ensure_topics_uses_configured_replication` | min.insync 2 with replication 1 | rejected |
| `test_job_uses_both_workers` | 8-partition job with a pandas UDF | correct result; the application holds 2 cores, one executor per worker |
| `test_losing_a_worker_mid_job_still_gives_the_right_answer` | 16 tasks of 2 s each; worker 2 killed 12 s in | the driver records the lost executor, re-runs its tasks on the other worker; correct result; the master marks the worker dead; it re-registers after restart |

**Results, native on Windows (2026-12-26):** 5 passed in 342 s. After the leader was killed, the
remaining 20,000 records were acknowledged 12.9 s later (14.0 s in an earlier run). The Spark job
finished 210 s after it started, most of it on the one remaining executor (on Windows each task also
starts a Python worker); its run time without a kill was not measured separately. The same tests run in CI against the Compose cluster
(job "Distributed profile").

## Windows notes

- **Hard-killed brokers and stray partitions.** A partition killed before Kafka wrote its
  `partition.metadata` (topic id) is treated as stray on the next start, and Kafka renames its directory.
  On Windows the rename fails while the broker holds the files open, and the broker shuts down its log
  directory. Found by the first kill test. `nexusflow.stack` now moves such directories aside (into
  `data/cluster/kafka-N/set-aside`, never deleted) *before* starting a cluster broker, which is what
  Kafka would do itself on Linux; the replica is fetched again from the leader. This is only safe
  because cluster topics have 3 replicas, and is applied only to the cluster brokers.
- **Executor launch from pyspark's jars** needs `SPARK_SCALA_VERSION=2.13` (pyspark ships jars but no
  Spark build tree, which the launcher otherwise looks for). Spark needs at least 450 MB heap per JVM.
- **Memory.** 3 brokers (about 300 MB each), master and workers (about 150 MB each) and two executors
  do not fit next to the full stack on this 7 GB machine; Grafana, Prometheus, the flows worker and the
  streaming job were stopped while the tests ran.

## Not done

- The streaming job and the rest of the pipeline were not run end to end on the distributed profile
  (memory); the components they use were tested individually above. Configuration comparisons
  (local vs standalone, 1 vs 3 brokers) are part of the benchmarks ([benchmarks.md](benchmarks.md)).
- No multi-machine deployment; the AWS design uses managed services instead ([aws.md](aws.md)).
