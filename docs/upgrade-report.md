# Upgrade report: production-grade NexusFlow

> Report on version 2, kept as written. The `docker/` and `deploy/` folders it mentions were removed on 28 December 2026.

This is the final report on the upgrade brief ([upgrade-plan.md](upgrade-plan.md) has the audit and
the plan). It covers what changed, how each part was verified, what was measured, and what is still
missing.

Every feature is classified as one of:

- **Implemented and verified:** built, and tested or measured.
- **Implemented but not fully verified:** built, but only some of its behaviour is tested.
- **Partially implemented:** some of what was asked for exists.
- **Planned:** not built.

## 1. Architecture

The [README diagram](../README.md#architecture) gives the overview. [ARCHITECTURE.md](ARCHITECTURE.md)
adds seven views: components, one event end to end, deployments, the data model, the ML lifecycle,
security, and failure and recovery. Twelve ADRs in [adr/](adr/README.md) record the decisions, and
[lineage.md](lineage.md) is the generated table-level lineage (66 nodes, 99 edges).

## 2. Structure

```
nexusflow/        Python package: events, kafka, warehouse, features, ml, monitoring, api, stack, lineage
streaming/        Spark Structured Streaming and Gold batch jobs
warehouse/dbt/    dbt project (21 models, 59 tests)
orchestration/    Prefect flows
frontend/         React dashboard (18 pages) and its DevTools smoke test
configs/ml/       training configs                     contracts/events/  versioned JSON Schema contracts
infra/aws/        Terraform (8 modules, dev, prod)      infra/observability/  Prometheus, alerts, Grafana
deploy/compose/   distributed profile for Linux         docker/  API and Spark images
tests/            unit (89), integration (34), distributed (5), alert rules (promtool)
benchmarks/       benchmark suites and raw results      scripts/  local CI, e2e, reliability
docs/             architecture, ADRs, per-area documentation, runbook
```

## 3. Improvements

Each phase was committed and pushed separately, and CI ran on every push.

| Phase | What was added | Status |
|---|---|---|
| U1 Security | JWT sign-in, roles (viewer, analyst, admin, service), scrypt, rate limits, audit log, security headers and CSP; 15 security tests (7 unit, 8 integration) | Implemented and verified |
| U2 CI/CD | GitHub Actions: lint, mypy, unit and integration tests, coverage, pip-audit and npm audit, dashboard build, Docker image, approval-gated release; `scripts/ci.py` runs the same jobs locally | Implemented and verified |
| U3 Observability | Prometheus metrics from every component, 14 alert rules (unit-tested with promtool and verified against induced failures), generated Grafana dashboard | Implemented and verified |
| U4 Data engineering | versioned event contracts with a backward-compatibility gate in CI; generated lineage checked in CI; end-to-end latency probe; Python validation coalesced (latency p50 96 s → 37 s) | Implemented and verified |
| U5 MLOps | training configs and seeds, dataset versions, calibration (Brier, ECE, reliability curve), 3 fraud candidates selected on validation, scenario metrics, promotion gates, rollback with history (CLI, API, dashboard), training–serving consistency test | Implemented and verified, except that evaluation scenarios are slices of the held-out window, not independently generated sets |
| U6 Distributed | 3-broker KRaft cluster (RF 3, min.insync 2) and Spark standalone (master + 2 workers), natively and with Docker Compose; kill tests for a broker and a worker, run in CI | Implemented and verified on one machine; the full pipeline was not run on the profile |
| U7 Dashboard | date ranges, chart → orders drill-down, Kafka throughput and Spark lag history, batch durations, failure/recovery timeline, model version comparison; smoke test of every page in CI | Implemented and verified |
| U8 Benchmarks | repeated latency runs, configuration comparisons (Spark masters, Kafka brokers and acks), failover timings with CPU and memory sampling, baseline rerun | Implemented and verified (single machine) |
| U9 AWS | Terraform for S3 + Glue, MSK, RDS, ECS Fargate + ALB + WAF, IAM per service, Secrets Manager, KMS, CloudWatch; dev and prod; cost estimate; deploy and teardown scripts | Implemented but not fully verified: statically checked (fmt, validate, tflint, checkov), never deployed |
| U10 Documentation | architecture views, ADRs, this report, README | Implemented |

Defects found and fixed along the way (each in its commit):

- **Lineage:** `raw.load_manifest` had no declared writer, and dbt wrote Windows paths into the lineage file.
- **Topic creation:** `ensure_topics` broke when it created a topic for the first time (found by CI).
- **Windows Kafka:** a hard-killed broker failed its log directory over a partition without a topic id.
- **Compose Spark:** executors used the driver's Python path, and read another container's shuffle files.
- **Class weighting:** it miscalibrated both models.
- **Timeline sorting:** timestamps were compared as text.

## 4. Files

The upgrade touched 182 files: 104 added and 78 modified, about 15,500 lines (`git diff --stat dddb36f HEAD`).
The main new files:

| Area | Files |
|---|---|
| Contracts, lineage | `nexusflow/events/contracts.py`, `contracts/events/*.json`, `nexusflow/lineage.py`, `docs/lineage.md` |
| MLOps | `nexusflow/ml/config.py`, `dataset.py`, `lifecycle.py`, `configs/ml/*.toml` |
| Distributed | `nexusflow/stack.py` (cluster services), `deploy/compose/distributed.yml`, `docker/spark.Dockerfile`, `tests/distributed/` |
| Dashboard | `frontend/src/components/drilldown.tsx`, `frontend/scripts/ui-smoke.mjs`, changes to four pages and the chart components |
| AWS | `infra/aws/modules/*` (8), `infra/aws/envs/{dev,prod}`, `infra/aws/scripts/{deploy,teardown}.sh` |
| Benchmarks | `benchmarks/latency.py`, `benchmarks/compare.py`, `benchmarks/results/*.json` |
| Docs | `ARCHITECTURE.md`, `adr/` (13), `aws.md`, `distributed.md`, `upgrade-report.md` |

## 5. Test results (2026-12-26)

| Suite | Result |
|---|---|
| Unit (`tests/unit`) | 89 passed |
| Integration (`tests/integration`, running stack) | 34 tests. Those touched by this upgrade were re-run (MLOps 2, dashboard API 5, ML and API 4, hard-kill recovery 1) and passed; CI runs the suite against PostgreSQL and Kafka containers |
| Distributed (`tests/distributed`), native on Windows | 5 passed (342 s) |
| Distributed, Compose in CI | 5 passed (run of `9ca3e39`; all 11 CI jobs green). Two CI-only defects were found and fixed on the way: shuffle reads between containers and topic metadata timing |
| Dashboard smoke test, strict, against live data | 17/17 pages |
| dbt | 21 models, 59 data tests |
| Static | ruff, mypy (70 files), tsc, promtool rules, terraform fmt and validate, tflint, checkov (332 passed, 0 failed, 34 skipped with reasons) |

## 6. Benchmark comparison

Each configuration ran 3–4 times; the figures are medians, with ranges in
[benchmarks.md](benchmarks.md#6-end-to-end-latency-u4-repeated-in-u8). Everything ran on one 4-core
laptop with about 1 GB of free RAM.

| What | Result |
|---|---|
| End-to-end latency, producer → committed Silver (p50) | 95.9 s before U4, 36.8 s after (−62 %) |
| Spark batch, 150,876 records | `local[2]` 25.8 s; `local[1]` 30.6 s; standalone 2 workers 60.2 s; `local[2]` without coalesce 46.7 s |
| Kafka, 100,073 records at full load | 1 broker: 98,246/s (`acks=1`), 88,947/s (`acks=all`). 3 brokers, RF 3: 30,065/s (`acks=1`), 39,387/s (`acks=all`); 0 errors |
| Broker failover | new leader after 7.6 s; broker back in sync 8.2 s after restart; 0 errors |
| Phase 9 baseline rerun (same code) | 61.5 s vs 41.0 s. Generation was also 32 % slower, so the cause was machine load, not a regression. With the coalesce the job runs at more than twice the Phase 9 rate |

On one machine, the cluster configurations cost throughput: the brokers and workers share 4 cores.
They are there to prove failure behaviour, not speed.

## 7. Deployment

| Target | How | Status |
|---|---|---|
| Native, one machine | `python -m nexusflow.stack init` then `up all` ([runbook.md](runbook.md)) | running and verified |
| Distributed profile | `python -m nexusflow.stack up distributed`, or `docker compose -f deploy/compose/distributed.yml up -d --build` ([distributed.md](distributed.md)) | verified by the kill tests |
| API container | `docker/api.Dockerfile`, smoke-tested in CI | built in CI |
| AWS | `infra/aws/scripts/deploy.sh dev` ([aws.md](aws.md)) | never applied; the application gaps are listed there |

## 8. Security assessment

What is in place:

- **Access control:** authentication on every data endpoint, four roles with least privilege, and
  service tokens that can never get admin rights.
- **Credentials and abuse:** scrypt password hashing, rate limits on sign-in and on the API, and an
  audit log of every mutating request.
- **Browser:** security headers and a strict CSP.
- **Secrets:** kept out of the repository; `.env` is git-ignored and CI uses test-only values.
- **Dependencies:** audited in CI (pip-audit, npm audit). Downloads are checksum-verified, and TLS
  verification is never disabled.
- **AWS design:** private subnets, WAF, a KMS key for all data at rest, Secrets Manager (RDS manages
  its own password), and one IAM role per service. Checkov reports no unexplained findings.

Residual risks (accepted, documented in [security.md](security.md)):

- Tokens cannot be revoked before they expire (30 minutes).
- The rate limiter keeps its state in the API process.
- The WebSocket token travels in the query string.
- Local traffic is plain HTTP on the loopback interface.
- One PostgreSQL role serves all services, and the AWS design still uses a single master user.
- The Terraform state holds the generated application secrets, so the state bucket must be restricted.

## 9. Limitations

- **Scale:** everything runs on one 7 GB laptop. The distributed profile proves replication and
  failover, not scaling. Benchmark numbers are from this machine with about 1 GB of free RAM.
- **AWS:** designed and statically validated, never deployed. The application would still need S3
  lake paths and MSK IAM authentication, plus images for the streaming job and the flows worker.
- **Data:** it is synthetic, so the model scores are optimistic. Fraud scenarios are slices of the
  held-out window, not independently generated data.
- **Windows constraints:** Kafka topics are never deleted while a broker runs. `terraform validate`
  and tflint cannot run on the development machine because its antivirus intercepts local TLS, so
  they run only in CI.
- **CI coverage:** the UI test checks rendering and errors, not every interaction. In CI it runs
  against an empty warehouse.
