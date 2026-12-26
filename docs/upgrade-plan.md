# NexusFlow upgrade: audit and prioritized plan

Audit date: 2026-12-26. Baseline commit: `dddb36f` (Phase 9). This document is the starting point for
the production-grade upgrade; every later step updates the status columns below.

## 0. Progress

| Step | Status | Evidence |
|---|---|---|
| U1 Correctness + security | **Implemented and verified** | 7 unit + 8 integration security tests; regression suite green; `docs/security.md` |
| U2 CI/CD | **Implemented and verified** | 7 jobs green on GitHub Actions (run 51946560692); unit coverage 30 %, with integration 49 % |
| U3 Observability | **Implemented and verified** | `/metrics` from real sources; Prometheus (14 rules, 6 promtool tests) and Grafana (30 panels); 5 alerts fired on induced failures; `docs/observability.md` |
| U4 Data engineering | **Implemented and verified** | Contracts + compatibility gate (CI job *Event contracts*, 14 tests); lineage graph checked in CI (6 tests); latency probe p50 96 s → 36.5 s after the validation-partitioning fix (profiled: per-task Python worker start-up, not validation); streaming hard-kill recovery test re-run on the changed plan; `docs/data-engineering.md` |
| U5 MLOps | Implemented and verified, except independently generated evaluation sets (scenario slices of the held-out window instead) | configs/ml/*.toml; dataset hash/rows/time range in every run; promotion gates (metric floor, Brier, ECE, margin over champion); rollback CLI/API/dashboard with champion history; 3 fraud candidates selected on validation; 9 unit tests (reproducibility, gates, rollback, fingerprint, calibration) and 2 integration tests (online = offline features; API rollback); both models retrained and promoted through the gates (docs/ML_PIPELINE.md) |
| U6 Distributed | Implemented and verified on one machine (native processes; Compose in CI); the full pipeline was not run on it | 3 KRaft brokers (RF 3, min.insync 2) and Spark master + 2 workers in `nexusflow.stack` and deploy/compose/distributed.yml; 5 tests: leader kill mid-stream (30,000 records, 0 lost, 0 duplicated), two brokers down (no acknowledged writes), worker kill mid-job (correct result); docs/distributed.md |
| U9 AWS | Implemented but not fully verified: static checks only (fmt and checkov locally; validate and tflint in CI), never deployed; the application still needs S3 and MSK IAM support to run on it (docs/aws.md, gaps) | 8 modules, dev/prod, cost estimate (about $300 and $1,100 a month), scripts |
| U7 Dashboard | Implemented and verified | date ranges, chart → orders drill-down, Kafka throughput and Spark lag history (Prometheus), micro-batch duration, failure/recovery timeline, model version comparison with reliability curves; DevTools smoke test of all 17 routes (17/17 strict locally; in CI after the integration tests, screenshots uploaded); 6 integration tests for the new endpoints |
| U8 Benchmarks | Implemented and verified (single machine) | latency 3–4 runs per configuration (p50 95.9 s → 36.8 s); Spark local[1]/local[2]/standalone/no-coalesce; Kafka 1 vs 3 brokers × acks=1/all with CPU and memory sampling; failover (leader in 7.6 s); Phase 9 rerun (benchmarks.md §6–9) |
| U10 Docs | Implemented | ARCHITECTURE.md (7 views), 12 ADRs, upgrade-report.md, README |

## 1. What exists today (inventory)

| Area | Size | Tests |
|---|---|---|
| `nexusflow/` (events, kafka, warehouse, features, ml, monitoring, api, stack) | 4,111 lines Python | 49 unit tests (generator, validation, Spark transforms, ML features, drift) |
| `streaming/` (6 Spark queries, Gold batch) | 669 lines | hard-kill recovery integration test |
| `warehouse/dbt` | 21 models, 528 lines SQL | 59 dbt tests incl. point-in-time leakage check |
| `orchestration/` (Prefect) | 229 lines | retry test |
| `frontend/` (React, 18 pages) | 1,646 lines TS | none (verified by headless screenshots only) |
| `scripts/` (e2e, reliability), `benchmarks/` | 773 lines | e2e 11/11, reliability 4/4 |

### Feature status (classification required by the upgrade brief)

| Feature | Status |
|---|---|
| Kafka ingestion: idempotent producer, validating consumer, DLQ, replay | Implemented and verified |
| Spark streaming Bronze/Silver/Quarantine/Gold, watermark, late flags, checkpoints | Implemented and verified (hard-kill test) |
| Incremental idempotent warehouse load, dbt models and tests | Implemented and verified |
| Feast offline/online store, point-in-time training data | Implemented and verified |
| Purchase + fraud models, MLflow tracking/registry, champion/challenger | Implemented and verified |
| Drift (PSI/KS), prediction drift, live fraud performance | Implemented and verified (injected shift) |
| Data-quality checks and alerts | Implemented and verified |
| FastAPI service, live WebSocket feed, real-time scoring | Implemented and verified |
| React dashboard, loading/empty/error/disconnected states | Implemented and verified (automated DevTools smoke test since U7) |
| Prefect schedules, retries, backfill | Implemented; retries verified, backfill not run end to end |
| Schema evolution | Partially implemented (v1/v2 normalized in code; no registry or compatibility checks) |
| Data lineage | Partially implemented (dbt lineage only, not published) |
| Distributed execution (multi-broker Kafka, multi-worker Spark) | Implemented and verified on one machine (U6); single-broker default kept |
| Authentication, authorization, rate limiting, audit log | Implemented and verified (U1) |
| CI/CD | Implemented (U2) |
| Prometheus/Grafana observability | Implemented and verified (U3) |
| Cloud deployment / IaC | Implemented but not fully verified (U9: validated, never deployed) |
| Model rollback, promotion thresholds, calibration, dataset versioning | Implemented and verified (U5) |

## 2. Findings: gaps, debt and risks (by severity)

### High

1. **No security layer.** Every endpoint is anonymous, including state-changing ones:
   `POST /models/{name}/promote` (anyone can change the production model), `POST /monitoring/drift/run`,
   `/data-quality/run`, `/alerts/{id}/ack`, `/predict/fraud`. No rate limiting, no audit trail.
   CORS is restricted to localhost (good). One PostgreSQL role owns every database (no least privilege).
2. **No CI.** Lint, tests, dbt and the frontend build only run when someone remembers. No type checking
   (mypy is installed but unconfigured), no dependency vulnerability scanning, no coverage.
3. **"Exactly once" wording is too strong in places.** `README.md:54` and `docs/benchmarks.md` say
   "every record exactly once". The verified claim is narrower: each committed micro-batch is visible
   exactly once *to readers that honour Spark's commit log*; the DLQ copy is at-least-once; duplicates
   older than Silver's 15-minute window are removed by the warehouse upsert. `docs/data-engineering.md`
   states this correctly; the summaries must match it.

### Medium

4. **Single points of failure everywhere** (one broker, RF=1; Spark local mode) — acceptable for a demo,
   but the brief requires tested distributed execution.
5. **Observability is bespoke.** Metrics exist (stream progress, DQ, drift, predictions) but only as
   PostgreSQL tables read by the dashboard; nothing scrapes, retains or alerts on them independently of
   the application being monitored.
6. **Prediction path is serialized**: a process-wide lock around the Feast client caps fraud scoring at
   about 7.5 req/s regardless of concurrency; each prediction also does a synchronous INSERT.
7. **ML lifecycle gaps**: promotion compares one metric with no minimum threshold; no explicit rollback;
   training data is not versioned (a rerun cannot prove it saw the same rows); no calibration
   measurement for the fraud model; evaluation uses the same generator settings that produced training
   data (no independent scenarios).
8. **Schema evolution is implicit**: v2 handling lives in `validation.py`; there is no contract file, no
   compatibility check that would fail a breaking change before deployment.
9. **Quarantine query is the streaming bottleneck** (about 130 s per 20k-record micro-batch vs 30 s for
   Silver) and lags during backfills. *Resolved in U4: the cause was one Python worker start-up per Kafka
   partition in both queries; see data-engineering.md, "Validation partitioning".*

### Low

10. No automated frontend tests; no date-range filtering beyond fixed "last N days"; no drill-down from
    charts to records.
11. Prefect backfill flow exists but has never been executed end to end.
12. PostgreSQL 13 binaries are past end of life (chosen because they were already installed).

## 3. Constraints that shape the plan (measured, not assumed)

| Constraint | Consequence |
|---|---|
| **C: drive has 0 bytes free**; Docker Desktop cannot start | Linux containers cannot run on this machine. Container-based distributed tests will run in **GitHub Actions** (Linux runners, real multi-container clusters); local distributed mode runs as multiple native processes |
| **7 GB RAM, ~1.2 GB free** with desktop apps open | A 3-broker Kafka cluster + Spark master and 2 workers + Prometheus + Grafana will not all run beside the current stack; distributed and observability profiles will run with other profiles stopped, and that will be documented |
| **AWS CLI present, no verified credentials** (TLS inspection blocks it until `AWS_CA_BUNDLE` is set) | Terraform can be written and validated (`terraform validate`, `tflint`, `checkov`) without an account; **an actual AWS deployment needs your account and incurs cost**, so it will only be claimed if it is actually run |
| No Terraform, Prometheus, Grafana, trivy installed | Each is a verified download (official checksums) or runs in CI only |
| Single machine | Distributed execution will be described as "multi-process on one machine" (local) and "multi-container on one CI VM" (GitHub Actions) — never as multi-machine |

## 4. Prioritized plan

Order is by value and risk: correctness and security first (cheap, high impact), then automation, then
visibility, then new capabilities. Each step ends with tests and a commit; nothing existing is removed.

| # | Step | Main deliverables | Verification |
|---|---|---|---|
| U1 | **Correctness + security** | Fix exactly-once wording; JWT auth (PyJWT, already installed), roles admin/analyst/viewer/service, scrypt password hashing (stdlib), per-user and per-IP rate limiting, audit-log table, CORS and secrets from config, service tokens so internal callers keep working; dashboard login | automated security tests (401/403/429, token tampering, expiry, role escalation, audit rows); existing tests still pass |
| U2 | **CI/CD** | GitHub Actions: format + lint (ruff), mypy, unit tests with coverage, pip-audit and npm audit, frontend type-check/build, dbt parse/compile, integration tests against Kafka and PostgreSQL service containers, Docker image builds, gated deploy workflow; `scripts/ci.py` reproduces it locally | green workflow runs on GitHub (links in the docs) |
| U3 | **Observability** | `/metrics` (Prometheus format) from the API: request latency/errors, Kafka throughput, consumer lag, DLQ volume, Spark batch metrics, PostgreSQL health and slow queries, prediction and drift metrics, CPU/memory; Prometheus + Grafana provisioned dashboards and alert rules (lag, failures, DLQ spikes, API down, DQ failures, drift, abnormal predictions); native and container profiles | alerts fired by induced failures; dashboards screenshot with live values |
| U4 | **Data engineering** | Versioned event contracts (JSON Schema) as the schema registry, backward/forward compatibility checker in CI, configurable partitioning, end-to-end latency measurement, lineage graph (dbt manifest + pipeline stages), guarantees document rewritten layer by layer, Quarantine query optimisation | compatibility tests (a breaking change fails CI); latency numbers; existing recovery test |
| U5 | **MLOps** | Training config files and seeds, dataset versioning (row counts, time range and content hash logged with every run), configurable promotion thresholds, rollback command/API, calibration (Brier, reliability curve) and more fraud models, independently generated evaluation scenarios, training–serving consistency test (offline vs online features) | reproducibility test (same config → same metrics), rollback test, consistency test |
| U6 | **Distributed execution** | `distributed` profile: 3-broker KRaft cluster (RF 3, `min.insync.replicas` 2, `acks=all`), Spark standalone master + 2 workers, configurable partitions/parallelism, shared checkpoint storage; the same as Docker Compose for Linux; broker-kill and worker-kill tests | local multi-process tests + CI multi-container tests; claims limited to what ran |
| U7 | **Dashboard** | Date-range filters, drill-downs (chart → records), Kafka throughput/lag, Spark batch performance, pipeline run history, failure/recovery timeline, model version comparison; Playwright-free UI smoke tests via the existing DevTools approach in CI | automated UI checks + screenshots |
| U8 | **Benchmarks** | Framework extended: end-to-end latency, configuration comparison (`local[1]`/`local[2]`/standalone; 1 vs 3 brokers; `acks=1` vs `all`), recovery times, CPU/memory sampling; comparison with the Phase 9 baseline | raw results committed |
| U9 | **AWS (Terraform)** | Modules: S3 lake + Glue catalog, MSK (Serverless for dev), RDS PostgreSQL, ECS Fargate services, IAM least privilege, Secrets Manager, CloudWatch logs/alarms; dev and prod configurations; cost estimate; deploy and teardown scripts; SQS only if a concrete decoupling need appears | `validate`/`tflint`/`checkov` in CI; real deployment only with your account |
| U10 | **Architecture docs** | Component, data-flow, deployment, ER, ML-lifecycle, security and failure-recovery diagrams; ADRs (from `design-decisions.md`); API docs; runbook updates — kept current at every step | review against the code |

## 5. Decisions needed from the owner

1. **AWS**: deploy for real (needs an AWS account and costs money while running) or Terraform validated
   only?
2. **Downloads**: OK to download Terraform, Prometheus and Grafana (official releases, checksum-verified)
   to `E:\NexusFlow\tools`?
3. **Repository visibility**: CI minutes on private repositories are limited on the free plan; public
   repositories get unlimited Actions minutes and are what recruiters can see.
