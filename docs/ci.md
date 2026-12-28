# Continuous integration

## Continuous integration (`.github/workflows/ci.yml`)

Runs on every push to `main`, every pull request and on demand. Each job can be reproduced locally with
`python scripts/ci.py <job>` (the script runs the same commands).

| Job | What it checks | Local equivalent |
|---|---|---|
| Format and lint | `ruff format --check`, `ruff check` (pinned ruff 0.17.8) | `scripts/ci.py lint` |
| Type check | mypy over `nexusflow`, `streaming`, `orchestration`, `scripts`, `benchmarks` (on Linux; Windows-only code paths use `sys.platform` checks so both platforms type-check) | `scripts/ci.py typecheck` |
| Unit tests | `tests/unit` with coverage report (`coverage.xml` artifact) | `scripts/ci.py unit` |
| Dependency audit | `pip-audit` on the installed lock file; `npm audit --omit=dev --audit-level=high` | `scripts/ci.py audit` |
| Dashboard | `npm ci`, TypeScript check, production build | `scripts/ci.py frontend` |
| dbt | `dbt parse` (models, tests and sources compile) | `scripts/ci.py dbt` |
| Integration | PostgreSQL 16 and Kafka 3.9.1 as service containers; bootstrap, then `pytest -m integration` (Kafka pipeline, API security, warehouse; Spark-dependent tests skip) | `scripts/ci.py integration` with `stack up core` |
| macOS (`.github/workflows/macos.yml`) | unit tests; PostgreSQL, Kafka and Spark as native processes. A workflow and badge of its own: GitHub cancels a job that finds no free Mac within 15 minutes, which would mark the whole CI run as failed | — |
| Local services | installs SeaweedFS, OpenBao and Loki, and runs `scripts/verify_infrastructure.py` | the same script |

### Dependency audit policy

Known vulnerabilities fail the build. Exceptions are listed explicitly with a reason:

| Advisory | Package | Why accepted | Review |
|---|---|---|---|
| GHSA-rr9w-vmjp-9cg9 | pillow 13.0.0 | no fixed release exists; pillow is only pulled in by MLflow for plotting and never processes untrusted images | remove the exception when a fix ships |

Fixed during U2: `sqlparse` 0.5.4 → 0.6.1 (six advisories; required upgrading dbt-core 1.10 → 1.11.17,
verified with a full `dbt build`), `react-router-dom` 6 → 7.18.8 (open-redirect advisory).

## What CI does not run

- The broker- and worker-kill tests: `python -m nexusflow.stack up distributed`, then `pytest tests/distributed`
  ([distributed.md](distributed.md)).
- The checks on live data and with the local shop: `scripts/verify_live.py`, `scripts/verify_woocommerce.py`.
