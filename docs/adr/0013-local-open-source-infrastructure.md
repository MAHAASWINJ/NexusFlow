# ADR 0013: local open-source services instead of AWS

- Status: Accepted (28 December 2026). Supersedes [0011](0011-aws-managed-services.md).

## Context

The owner wants the platform free, self-hostable and independent of any cloud account. The AWS design was never
deployed, and the S3 and MSK integrations were never tested against AWS.

## Decision

- Remove the AWS code, the Terraform and the deployment workflow.
- SeaweedFS as the optional S3-compatible store. MinIO was requested, but it is archived and has no Windows download.
- Loki plus a small Python worker for logs. Grafana's own agent (Alloy) would need several times the memory.
- OpenBao as an optional source of credentials. `.env` stays the default.
- No RabbitMQ, NATS or Keycloak: no component needs a task queue, a second event bus or single sign-on.

## Consequences

- Everything beyond the core is off by default and costs nothing until it is started.
- There is no ready-made way to run the platform on several machines.
- Loki and Grafana are AGPL-3.0. They are used unmodified as separate programs.
