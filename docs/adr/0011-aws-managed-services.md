# ADR 0011: AWS design on managed services, validated but not deployed

- Status: Superseded by [0013](0013-local-open-source-infrastructure.md) on 28 December 2026; the code was removed.
- Originally: Accepted (U9). The project owner chose "Terraform validated only".

## Decision

- S3 and Glue for the lake, MSK for Kafka and RDS PostgreSQL for the warehouse.
- ECS Fargate for the API (behind an ALB and WAF), the streaming job and the flows worker.
- Secrets Manager, one KMS key, and CloudWatch alarms.
- dev and prod call one `platform` module.
- CI runs `fmt`, `validate`, tflint and checkov. Nothing is applied.

Dev uses 2 small provisioned MSK brokers instead of MSK Serverless, whose base charge alone was about
eight times higher in the cost estimate.

## Consequences

- The infrastructure is reviewable and statically checked, but its behaviour on AWS is unverified.
- The application needs S3 lake paths and MSK IAM authentication before it can run there
  (docs/aws.md, "Gaps before a real deployment").
