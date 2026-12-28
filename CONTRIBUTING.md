# Contributing to NexusFlow

Thanks for helping. This guide covers the development setup, the standards a change must meet, and how
to propose it.

## Development environment

Follow [docs/LOCAL_SETUP.md](docs/LOCAL_SETUP.md). In short:

```bash
python -m venv .venv
.venv/bin/pip install -r requirements/platform.lock.txt      # Windows: .venv\Scripts\pip
python scripts/quickstart.py --synthetic                       # running platform with trained models
```

Type checking uses a separate tools environment, because mypy's dependencies conflict with dbt's:

```bash
python -m venv .venv-tools && .venv-tools/bin/pip install mypy==1.18.2 pip-audit
```

## Standards

- **Python 3.12**, formatted and linted with ruff (`ruff format`, `ruff check`; settings in
  `pyproject.toml`, line length 120), typed and checked with mypy.
- **TypeScript** for the dashboard, `tsc` clean. Build with `npm run build` in `frontend/`.
- **Match the surrounding code**: its naming, comment density and idioms. Comments explain *why*.
- **No new dependency without a reason.** Add it to `requirements/platform.in`, regenerate the lock
  with `python scripts/lock.py`, and say why in the pull request. Every dependency is audited in CI.
- **No secrets, personal paths or generated data in commits.** Configuration comes from environment
  variables (`.env.example` lists them); `data/`, `tools/` and build output are git-ignored.
- **Measured, never invented.** Performance numbers in docs come from `benchmarks/`, with raw results
  committed. Feature status follows the four labels in `docs/upgrade-report.md`.
- **Local and free.** No cloud account, paid service or proprietary server may become a requirement. Extra services
  are optional and fail visibly; they never fall back to something else.

## Tests

| Change | Run |
|---|---|
| Any Python change | `python scripts/ci.py` (lint, mypy, unit tests, audits, dashboard build, contracts, dbt parse, alert rules) |
| Kafka, Spark, warehouse, API or ML behaviour | `pytest tests/integration` with the stack running (`python -m nexusflow.stack up core streaming app`) |
| Distributed behaviour | `pytest tests/distributed` with `python -m nexusflow.stack up distributed` |
| Dashboard | `python scripts/ci.py ui` (every page in headless Chrome) |
| Object storage, OpenBao, Loki, log handling | `python scripts/verify_infrastructure.py --work <empty folder>` |

New behaviour needs a test that fails without it. A bug fix needs a test that reproduces the bug.

## Branches and commits

- Branch from `main`: `feature/<topic>`, `fix/<topic>` or `docs/<topic>`.
- One logical change per commit. The subject line is imperative and at most 72 characters
  ("Retry when the partition leader is unknown"), and the body explains why.
- Keep your own author identity; do not add co-author lines for tools.

## Pull requests

1. Open an issue first for anything larger than a small fix, so the approach can be agreed.
2. Fill in the pull request template: what changed, why, and how it was tested (commands and results).
3. CI must be green: lint, types, unit and integration tests, audits, dashboard build and smoke test,
   contracts, dbt, the local services and the distributed kill tests.
4. Update the docs that describe the behaviour you changed, in the same pull request.
5. A maintainer reviews; please respond to comments with changes or reasons.

## Reporting bugs

Open an issue with the **Bug report** template: what you ran, what you expected, what happened, the
relevant log lines (`python -m nexusflow.stack logs <service>`), and your OS, Python, Java and
PostgreSQL versions. **Security problems are not reported in public issues**: see
[SECURITY.md](SECURITY.md).

## Code of conduct

Participation is governed by the [Code of Conduct](CODE_OF_CONDUCT.md).
