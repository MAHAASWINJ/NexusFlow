# Design Decisions

Each entry records what was decided, why, and the trade-off accepted. Entries are added as phases
are implemented; nothing here describes a component that has not been built.

## D1. Reduced-scale local mode with Compose profiles

**Context.** The development machine has 7 GB RAM and a 3.3 GB Docker VM. The full stack needs an
estimated 4–4.5 GB.
**Decision.** Always-on core services (PostgreSQL, MinIO, Kafka, MLflow; later the API and UI) plus
`streaming` (generator, Spark) and `orchestration` (Airflow) profiles. Every service has a
`mem_limit`.
**Trade-off.** Airflow and streaming do not run together by default on this machine. On a host with
more memory, all profiles can be enabled at once.

## D2. Pinned versions, chosen for stability rather than novelty

Versions were checked against PyPI and the container registries on 2026-12-25. Where a new release
was only days old, the previous release was chosen.

| Component | Version | Note |
|---|---|---|
| Kafka | `apache/kafka:3.9.1` | KRaft mode, no ZooKeeper |
| Spark | 4.2.1 (`apache/spark:4.2.1-scala2.13-java17-python3-ubuntu`) | patch release of the current line |
| Airflow | 3.4.1 (`apache/airflow:3.4.1-python3.12`) | Airflow 2 is end-of-life |
| MLflow | 3.18.0 | 3.19.0 was 4 days old |
| Feast | 0.68.0 | constrains pandas to < 3 (resolved: 2.3.3) |
| dbt | dbt-core 1.12.x, dbt-postgres 1.11.x | |
| PostgreSQL | `postgres:16-alpine` | already cached locally |
| Python libraries | see `requirements/platform.lock.txt` | full resolved lock |

## D3. MinIO image source

**Context.** The official `minio/minio` image has been removed from Docker Hub and
`dl.min.io` binary downloads return HTTP 410; the Bitnami image is also unavailable.
**Decision.** Use Chainguard's MinIO build (`chainguard/minio`, MinIO RELEASE.2026-12-21), pinned by
image digest because only a `latest` tag is published.
**Trade-off.** Updating MinIO means deliberately changing the digest. The S3 API used by Spark,
MLflow and boto3 is unaffected.

## D4. Optional trust for TLS-inspecting antivirus or proxies

**Context.** On the development machine, Avast Web Shield re-signs HTTPS traffic. Windows trusts its
root, but Python and Java inside containers do not, so `pip install` during image builds failed.
**Decision.** Image builds copy any PEM files in `infra/certs/` (git-ignored, machine-specific) into
the system trust store via a Compose `additional_contexts` entry. The folder is empty on machines
without TLS inspection, and nothing changes there.
**Trade-off.** Users behind inspection must export their root certificate once (documented in
`infra/certs/README.md`). TLS verification is never disabled.

## D5. MLflow server configuration

- Backend store in PostgreSQL (`mlflow` database), artifacts in MinIO, proxied through the tracking
  server (`--serve-artifacts`) so training and serving code never holds storage credentials.
- `MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false`: the job executor serves MLflow's GenAI evaluation
  features, which NexusFlow does not use. With it enabled, the server exceeded 512 MiB and its worker
  was OOM-killed; without it the server idles at ~370 MiB (limit 768 MiB).

## D6. Kafka ingestion semantics (Phase 2, verified by integration tests)

- **Producer:** `enable.idempotence=true`, `acks=all`, LZ4 compression, librdkafka retries with
  backoff. Records that still fail delivery, or cannot be serialized, go to `ecommerce.dlq`.
  The producer does not validate: bad source data is preserved and rejected downstream, where the
  rejection is recorded with its reason.
- **Keys and ordering:** records are keyed by `customer_id`, so one customer's events keep their
  order within a partition (6 partitions per ingest topic).
- **Consumer:** manual synchronous commits after each processed batch, and DLQ writes flushed
  before the commit, giving at-least-once processing. A consumer killed between processing and
  commit replays that batch; nothing is skipped. Duplicate `event_id`s are dropped by a bounded
  in-memory cache (200,000 ids). The cache does not survive restarts, so Spark's state store and the
  warehouse upserts are the final de-duplication guard.
- **Dead-letter records** keep the original payload, every error, the processing stage
  (`produce`, `serialize`, `parse`, `validate`, `process`) and the source topic/partition/offset.
- **Replay:** a consumer group can be rewound to a timestamp (`reset_group_to_timestamp`), and DLQ
  records can be repaired and republished to their source topic (`replay_dlq`). Lakehouse replay
  follows with the streaming layer.

## D7. Kafka data directory

The `apache/kafka` image writes to `/tmp/kraft-combined-logs` unless `KAFKA_LOG_DIRS` is set, so a
mounted volume elsewhere is silently unused and every container recreation erased all topics. This
was found by recreating the container during development. `KAFKA_LOG_DIRS=/var/lib/kafka/data` now
points at the volume, and topics were verified to survive `docker compose up --force-recreate`.

## D8. IPv4 addresses for host access

On Windows, `localhost` resolves to `::1` first while Docker publishes ports on IPv4 only, which
cost about 2 s per new connection. Kafka advertises `127.0.0.1:19092` to host clients, and host-side
defaults in `nexusflow/config.py` use `127.0.0.1`.

## D9. Dashboard colours

At the project owner's request, the dashboard uses a dark theme built on black, green and red (see
`docs/implementation-plan.md` §7).

## D10. Spark job layout and checkpoints (Phase 3)

- One Spark application runs six streaming queries, each with its own checkpoint, so one query's
  failure or restart never rewinds another. Any query terminating stops the application, and the
  container restart policy brings it back from the checkpoints.
- Checkpoints live on a local Docker volume, not in MinIO: offset and commit logs rely on atomic
  renames, which S3-compatible storage does not provide.
- Gold streams read Silver (file stream source) rather than Kafka, so they inherit Silver's
  validation and de-duplication instead of repeating it.
- The RocksDB state store keeps de-duplication and window state off the JVM heap, which matters with
  a 768 MB driver.
- Connector jars (Kafka, S3A with the AWS SDK v2 bundle) are resolved at image build time; the
  container never downloads at runtime.

## D11. No table format (Delta Lake / Iceberg)

A table format would give atomic overwrites, compaction and time travel. It was not added: the
brief lists Parquet on MinIO, and the guarantees needed here (exactly-once committed batches,
idempotent batch rebuilds) are met by Spark's file-sink log and dynamic partition overwrite. The
accepted costs are many small files in the streaming layers and non-atomic batch partition
overwrites (both documented in `docs/data-engineering.md`).

## D12. Running on a 7 GB machine

During Phase 3 the Docker VM was pushed into swap three times and Docker Desktop hung or restarted;
once its port forwarding broke while containers stayed healthy. Mitigations: MLflow moved to an `ml`
profile (not needed until Phase 5), Spark runs `local[1]` with a 768 MB driver, and the lake reader
raises on connection errors (it originally returned an empty table, which briefly made a healthy Gold
table look empty).

## D13. Docker VM swap on a non-system drive

**Finding.** WSL 2 (and therefore Docker Desktop) keeps the VM's swap file under
`C:\Users\<user>\AppData\Local\Temp`. With C: full, the swap file could not grow past 0.04 GB, so the
VM had effectively no swap: whenever Spark and Kafka exceeded the VM's RAM, processes were killed and
Docker hung or restarted (the three failures in D12).
**Decision.** A user-level `%USERPROFILE%\.wslconfig` (template: `infra/wsl/wslconfig.example`) caps
the VM at 3.5 GB, puts 6 GB of swap on E: (`swapFile=E:\WSL\swap.vhdx`), returns idle page cache to
Windows (`autoMemoryReclaim=dropcache`) and keeps virtual disks sparse. No administrator rights are
needed; it takes effect after `wsl --shutdown`.
**Also trimmed:** Kafka heap 512 → 384 MB (container limit 900 → 700 MB) and a `GOMEMLIMIT` soft target
for MinIO (240 → 110 MB resident).
**Verified.** Core services plus Spark processing a 20,000-event burst: VM peak 2.3 GB used with
~1 GB available, 7 MB of swap touched, no restarts or OOM kills; all 19,883 records processed by
Bronze, Silver and quarantine.
**Trade-off.** Swap prevents crashes, not slowness: heavy swapping would be slow. Windows itself
still has little free RAM with the desktop apps open; it pages to its own page file on D:.

## D14. Native Windows runtime instead of Docker (supersedes the container parts of D1–D5, D7, D12, D13)

**Why.** On the 7 GB development machine Docker Desktop's VM took 1.5–3.5 GB on its own, hung or
restarted repeatedly under load, and finally could not start at all because the full C: drive left
no room for its logs. The project owner asked for the platform to run without Docker.

**What replaced what.**

| Was (container) | Now (native, no admin rights needed) |
|---|---|
| `postgres:16-alpine` | PostgreSQL 13.23 binaries already installed on the machine, with a separate cluster in `data/postgres` on port 15432 (`initdb` + `pg_ctl`), leaving the machine's own PostgreSQL service untouched |
| `apache/kafka:3.9.1` | Apache Kafka 3.9.1 release (SHA-512 verified) in `tools/kafka`, single KRaft node, Java 21 |
| MinIO + S3A | the local file system: `data/lake` (Bronze/Silver/Gold/quarantine) |
| Spark image + `spark-submit` | `pyspark==4.2.1` from the project venv, `local[1]` |
| MLflow tracking server | MLflow reading and writing the `mlflow` PostgreSQL database directly; artifacts in `data/mlartifacts` |
| Airflow | Prefect 3 (Airflow does not run natively on Windows; see D15) |
| `docker compose` profiles and restart policies | `python -m nexusflow.stack` (init / up / down / status / logs) with a supervisor that restarts crashed Python services |

**Spark on Windows without winutils.exe.** Hadoop's local file system shells out to `winutils.exe` to
read and set POSIX permissions. Instead of installing an unofficial native binary,
`infra/hadoop-windows` contains a 100-line Java class (`WindowsLocalFileSystem`) compiled locally by
`stack init`: permission and owner calls become no-ops and file statuses come from `java.io.File`;
every other operation keeps Hadoop's Java implementation. Checkpoints use Spark's
`FileSystemBasedCheckpointFileManager` so they go through the same class. A second Windows-only
code path in Spark (`chmod` on files registered through `spark.jars.packages`) is avoided by
downloading the four Kafka connector jars from Maven Central (SHA-1 verified) and putting them on
the driver class path.

**Stopping services.** Windows has no SIGTERM for background console processes, so `stack down`
terminates Kafka and Spark. Kafka recovers its log on the next start, and Spark resumes from its
checkpoints; the hard-kill recovery test exercises exactly this.

**Known Windows limitation.** Kafka on Windows can fail to delete or rename log segments that are
still memory-mapped (long-standing upstream issue). With 7-day retention and 1 GB segments it is
unlikely within a development session; if it happens, `stack status` shows Kafka stopped and its
log says why.

**Kept from the Docker phases.** All delivery and recovery semantics (D6, D10). Phase 3's
measurements were taken in Docker; the integration and recovery tests were re-run natively.

## D15. Prefect for orchestration (replaces Airflow)

Airflow cannot run natively on Windows, and the platform no longer uses containers (D14). Prefect 3
provides scheduling, retries, timeouts, parameterized backfills, run history and a UI natively, with
SQLite state under `data/prefect`. Details and the Airflow-to-Prefect mapping are in
`docs/warehouse-and-orchestration.md`.

## D16. API security without new dependencies

JWT via PyJWT (already a transitive dependency), scrypt from the standard library for passwords, and an
in-process sliding-window rate limiter. Libraries such as passlib or slowapi were not added: the
standard library covers the need, and fewer dependencies means fewer vulnerabilities to track. Internal
automation authenticates with short-lived service tokens minted from the same secret, so scripts and
tests did not need user accounts. Details: `docs/security.md`.
