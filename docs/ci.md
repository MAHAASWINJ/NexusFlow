# CI/CD

## Continuous integration (`.github/workflows/ci.yml`)

Runs on every push to `main`, every pull request and on demand. Each job can be reproduced locally with
`python scripts/ci.py <job>` (the script runs the same commands).

| Job | What it checks | Local equivalent |
|---|---|---|
| Format and lint | `ruff format --check`, `ruff check` (pinned ruff 0.17.8) | `scripts/ci.py lint` |
| Type check | mypy over `nexusflow`, `streaming`, `orchestration`, `scripts`, `benchmarks` (on Linux; Windows-only code paths use `sys.platform` checks so both platforms type-check) | `scripts/ci.py typecheck` |
| Unit tests | 56 tests with coverage report (`coverage.xml` artifact) | `scripts/ci.py unit` |
| Dependency audit | `pip-audit` on the installed lock file; `npm audit --omit=dev --audit-level=high` | `scripts/ci.py audit` |
| Dashboard | `npm ci`, TypeScript check, production build | `scripts/ci.py frontend` |
| dbt | `dbt parse` (models, tests and sources compile) | `scripts/ci.py dbt` |
| Integration | PostgreSQL 16 and Kafka 3.9.1 as service containers; bootstrap, then `pytest -m integration` (Kafka pipeline, API security, warehouse; Spark-dependent tests skip) | `scripts/ci.py integration` with `stack up core` |
| Docker | builds `docker/api.Dockerfile` (dashboard + API, non-root user, health check) and smoke-tests the image | — (Docker cannot run on the development machine; see below) |

### Dependency audit policy

Known vulnerabilities fail the build. Exceptions are listed explicitly with a reason:

| Advisory | Package | Why accepted | Review |
|---|---|---|---|
| GHSA-rr9w-vmjp-9cg9 | pillow 13.0.0 | no fixed release exists; pillow is only pulled in by MLflow for plotting and never processes untrusted images | remove the exception when a fix ships |

Fixed during U2: `sqlparse` 0.5.4 → 0.6.1 (six advisories; required upgrading dbt-core 1.10 → 1.11.17,
verified with a full `dbt build`), `react-router-dom` 6 → 7.18.8 (open-redirect advisory).

## Deployment (`.github/workflows/deploy.yml`)

Version tags (`v*`) or a manual run publish the API image to GitHub Container Registry
(`ghcr.io/mahaaswinj/nexusflow-api`). The job runs in the **production** environment, which requires
the repository owner's approval before it starts. Infrastructure is described in `docs/aws.md`;
Terraform is validated in CI and applied by a person, never automatically.

## Why some checks only run in CI

The development machine cannot run Docker (its C: drive is full), so image builds and container-based
tests are verified only on GitHub's Linux runners. Everything else runs locally as well.
