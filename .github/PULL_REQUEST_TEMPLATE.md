## What and why

<!-- What changes, and the problem it solves. Link the issue: "Fixes #123". -->

## How it was tested

<!-- Commands you ran and their results. New behaviour needs a test that fails without it. -->

- [ ] `python scripts/ci.py` passes (lint, mypy, unit tests, audits, builds)
- [ ] integration, distributed or UI tests run where the change touches them (see CONTRIBUTING.md)

## Checklist

- [ ] Docs describing the changed behaviour are updated in this pull request
- [ ] No secrets, personal paths, generated data or model files are committed
- [ ] Performance claims, if any, come from `benchmarks/` with raw results included
- [ ] AWS code stays opt-in, read-only by default, and never falls back to local data on failure
