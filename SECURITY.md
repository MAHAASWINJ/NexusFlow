# Security policy

## Reporting a vulnerability

Please **do not open a public issue** for a security problem. Report it privately through GitHub's
**Security → Report a vulnerability** form on this repository (private vulnerability reporting). Include:

- what is affected (component, file or endpoint) and the version or commit;
- how to reproduce it, and what an attacker could achieve;
- any suggested fix.

You should get an acknowledgement within 7 days. Once a fix is ready, it is released and the advisory is
published, crediting you unless you prefer otherwise.

## Supported versions

Only the latest commit on `main` receives security fixes. There are no maintained release branches.

## What the project does, and expects from you

- **Local by default.** Every service binds to 127.0.0.1. Exposing the API or PostgreSQL to a network
  is your decision; do it only behind TLS and with the secrets changed.
- **Secrets live in `.env`**, created with random values by `python scripts/init_env.py` and ignored by
  Git. Never commit `.env`, `data/` (which holds the generated admin password) or Terraform state.
- **AWS credentials** come from the standard AWS chain (profile, SSO, environment or role), never from
  files in this repository. The AWS integrations are read-only, except an explicit `s3-sync` without
  `--dry-run`, and they never create or modify infrastructure. Use a least-privilege IAM identity.
- **API security**: JWT sign-in with four roles, scrypt password hashes, rate limits, an audit log of
  mutating requests, and strict security headers and CSP. Known limitations are listed in
  [docs/security.md](docs/security.md).
- **Supply chain**: dependencies are pinned in lock files and audited in CI (pip-audit, npm audit).
  Downloaded runtimes are checked against their publishers' checksums, and TLS verification is never
  disabled.

## Secret scanning

The repository and its full Git history were scanned before publication (2026-12-26). No credentials,
keys, tokens or passwords were found; test files use placeholder values only. If you find a secret,
report it privately as above.
