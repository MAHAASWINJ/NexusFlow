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
