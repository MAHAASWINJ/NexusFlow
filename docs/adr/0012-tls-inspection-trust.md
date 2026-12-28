# ADR 0012: Trust a TLS-inspecting proxy explicitly; never disable verification

- Status: Accepted. Original entry: D4. It was written for Docker builds, but the principle still applies.

## Context

On the development machine, Avast re-signs HTTPS traffic.

## Decision

Each tool is pointed at the system trust store or at an exported root certificate:

- pip with `--use-feature=truststore`;
- Node with `--use-system-ca`;
- Docker builds with PEM files from the git-ignored `infra/certs`.

TLS verification is never turned off.

## Consequences

- Downloads stay verified: Kafka (SHA-512), the Spark connector jars (SHA-1), Terraform and the
  pinned packages.
- Terraform's provider plugins fail their local mTLS handshake under the inspection, so
  `terraform validate` and tflint run in CI only (the Terraform was removed on 28 December 2026).
