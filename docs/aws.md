# AWS deployment (Terraform)

**Status: designed and statically validated, never deployed.** No AWS account was used. The Terraform
in [`infra/aws`](../infra/aws) is checked in CI with `terraform fmt`, `terraform validate` (dev and prod),
`tflint` (AWS ruleset) and `checkov`. Nothing here has been applied, so nothing about its runtime
behaviour on AWS is claimed.

## Mapping

| Local (native stack) | AWS | Module |
|---|---|---|
| Parquet lake on the data drive | S3 bucket (SSE-KMS, versioned, public access blocked, TLS-only policy, access logs, Bronze to IA/Glacier IR after 30/90 days) + Glue Data Catalog database and a crawler over `silver/` and `gold/` | `lake` |
| Kafka (1 broker, or the 3-broker distributed profile) | Amazon MSK, provisioned: dev 2 × `kafka.t3.small` (RF 2, min.insync 1), prod 3 × `kafka.m7g.large` over 3 AZs (RF 3, min.insync 2, unclean election off); IAM auth, TLS in transit, KMS at rest, broker logs to CloudWatch. MSK Serverless available as a switch | `kafka` |
| PostgreSQL (warehouse, MLflow, Feast) | RDS PostgreSQL 16: master password created and stored by RDS in Secrets Manager, encrypted storage, forced TLS, IAM auth enabled, Performance Insights, enhanced monitoring; prod Multi-AZ, 14-day backups, deletion protection, final snapshot | `database` |
| `.env` secrets | Secrets Manager (KMS): JWT signing key, initial admin password | `secrets` |
| API (uvicorn), Spark streaming job, Prefect flows | ECS Fargate services in private subnets; API behind an HTTPS ALB (TLS 1.3 policy, HTTP redirects, access logs) with WAF (AWS common, known-bad-inputs and anonymous-IP rule sets, per-IP rate limit); CPU target-tracking autoscaling; deployment circuit breaker with rollback; read-only root file systems, non-root user; images in ECR (immutable tags, scan on push, KMS) | `compute` |
| Prometheus alert rules | CloudWatch alarms to an encrypted SNS topic: API 5xx, p95 latency, unhealthy targets, streaming/flows task not running, streaming memory, RDS CPU and free storage, Kafka disk | `monitoring` |
| — | VPC over 2 (dev) or 3 (prod) AZs, NAT (one in dev, one per AZ in prod), S3 gateway endpoint, VPC flow logs, default security group without rules, one customer-managed KMS key with rotation | `network`, `platform` |

`envs/dev` and `envs/prod` call the same `platform` module with different sizes. SQS is not used:
Kafka already decouples producers and consumers, and no component needs a work queue.

### Least privilege

Each ECS service has its own task role:

| Permission | api | streaming | flows |
|---|---|---|---|
| MSK connect, describe, read topics, consumer groups | yes | yes | yes |
| MSK write / create topics | — | yes (DLQ) | yes (publish, replay) |
| S3 lake read | yes | yes | yes |
| S3 lake write | — | whole lake (Bronze to Gold, checkpoints) | `gold/` and `mlartifacts/` only |
| Glue start crawler | — | — | yes |

The execution role can read only the three secrets injected into the containers. The database and
MSK accept connections only from the tasks' security group, and the tasks reach only PostgreSQL and
Kafka inside the VPC, plus HTTPS for AWS APIs.

**Static checks (2026-12-26):** checkov 3.4.17, locally and in CI: 332 passed, 0 failed, 34 skipped.
Every skip is written inline next to the resource with its reason. Most are dev values that prod turns on through a variable
(deletion protection, Multi-AZ, 1-year log retention), plus the AWS default key-policy form. Other
exceptions: ALB access logs cannot use SSE-KMS, and WAF logging would need a Firehose stream.

## Cost estimate

Approximate monthly cost in **us-east-1**, from on-demand list prices as known in 2025, 730 hours a
month. It **excludes data transfer, request and LCU charges**, and the prices were not checked
against the current AWS price list. Treat it as an order of magnitude and check it with the AWS
Pricing Calculator or Infracost before deploying.

| Item | Unit price (assumed) | dev | prod |
|---|---|---|---|
| NAT gateway | $0.045/h each | 1 → $33 | 3 → $99 |
| Application Load Balancer | $0.0225/h (+ LCUs) | $16 | $16 |
| Fargate | $0.04048 per vCPU-h, $0.004445 per GB-h | API 0.5 vCPU/1 GB, streaming 2/4, flows 1/4 → $133 | API 2 × 0.5/1, streaming 4/8, flows 1/4 → $223 |
| MSK brokers | t3.small $0.0456/h; m7g.large $0.204/h | 2 × t3.small → $67 | 3 × m7g.large → $447 |
| MSK storage | $0.10 per GB-month | 2 × 20 GB → $4 | 3 × 100 GB → $30 |
| RDS PostgreSQL (20 GB gp3) | db.t4g.small $0.032/h; db.m7g.large $0.168/h (×2 Multi-AZ); gp3 $0.115 per GB-month | $26 | $250 |
| WAF (4 rules) | $5 per web ACL + $1 per rule | $9 | $9 |
| KMS, Secrets Manager (3), CloudWatch alarms (9), Glue crawler (daily) | $1 per key; $0.40 per secret; $0.10 per alarm; $0.44 per DPU-hour | about $6 | about $6 |
| CloudWatch Logs, S3 | $0.50 per GB ingested; $0.023 per GB-month | depends on volume (about $5 at a few GB) | depends on volume |
| **Total** | | **about $300 a month** | **about $1,100 a month** |

Two choices came from this estimate:

- **Dev uses 2 small provisioned brokers, not MSK Serverless.** Serverless was the first design.
  Its base charge alone ($0.75 per cluster-hour, about $550 a month, before partition-hours and
  storage) is about eight times the small provisioned cluster.
- **The Glue crawler runs daily, not hourly.** Every crawler run is billed for at least 10 minutes,
  and the lake gains one new date partition a day.

The largest prod items are the brokers and the Multi-AZ database. For a demonstration, run dev, and
tear it down after use (`teardown.sh`).

## Deploying (not done)

```bash
cp infra/aws/envs/dev/backend.hcl.example infra/aws/envs/dev/backend.hcl   # encrypted, versioned state bucket
cat > infra/aws/envs/dev/dev.tfvars <<'EOF'
certificate_arn = "arn:aws:acm:us-east-1:123456789012:certificate/..."
alarm_email     = "you@example.com"
streaming_image = "<account>.dkr.ecr.us-east-1.amazonaws.com/nexusflow-dev/streaming:<tag>"
flows_image     = "<account>.dkr.ecr.us-east-1.amazonaws.com/nexusflow-dev/flows:<tag>"
EOF
infra/aws/scripts/deploy.sh dev      # init, build and push the API image, plan, confirm, apply
infra/aws/scripts/teardown.sh dev    # plan -destroy, confirm by typing "destroy dev"
```

Both scripts stop unless the environment name is typed to confirm. Prod refuses a plain destroy:
deletion protection, a final snapshot and the retained lake bucket are deliberate.

Validate without an account (what CI does):

```bash
terraform -chdir=infra/aws/envs/dev init -backend=false && terraform -chdir=infra/aws/envs/dev validate
```

On the development machine this fails before validation. Avast's HTTPS scanning intercepts the local
TLS connection between Terraform and its provider plugins ("x509: certificate signed by unknown
authority" in the plugin handshake). Changing the antivirus configuration was not done here, so
`validate` and `tflint` are verified in CI only. `terraform fmt` and `checkov`, which need no plugins,
also run locally.

## Gaps before a real deployment

Done since this design was written (see [AWS_SETUP.md](AWS_SETUP.md)):

- **MSK IAM authentication**: implemented. `KAFKA_AUTH=aws-msk-iam` makes every Kafka client and Spark
  use SASL/OAUTHBEARER (botocore SigV4 tokens; AWS's `aws-msk-iam-auth` for Spark). Unit-tested, but
  not yet run against a real cluster.
- **S3**: `python -m nexusflow.aws s3-sync` copies lake layers to and from an existing bucket.

Still **not implemented**:

1. **Streaming straight to S3.** The streaming job and the Gold batch write to a local path
   (`lake_root`), synced to S3 afterwards. Writing directly needs `s3a://` paths, the `hadoop-aws`
   jars, and checkpoints on EFS (S3 has no atomic rename). The task definitions pass `LAKE_BUCKET`, but
   the code does not read it.
2. **Topic creation rights.** `python -m nexusflow.bootstrap` creates topics through the Kafka admin
   API, which needs `kafka-cluster:CreateTopic`. The flows role has it; other roles deliberately do not.
3. **Images.** Only the API image exists (`docker/api.Dockerfile`). The streaming job (Java +
   pyspark + project code) and the flows worker (Prefect, dbt, Feast, scikit-learn) need images.
   `docker/spark.Dockerfile` covers the Spark runtime but not the project code.
4. **MLflow artifacts** are on the local file system. On AWS they would go to the lake bucket
   (`mlartifacts/`, which the flows role may already write).
5. **Database bootstrap.** `python -m nexusflow.bootstrap`, the schemas and the first admin user would
   have to run as a one-off ECS task. The task definition for that is not written.
6. **Observability.** CloudWatch alarms cover what AWS publishes. Kafka consumer lag and the
   platform's own metrics (DLQ rate, drift, data quality) would need Prometheus (Amazon Managed
   Service for Prometheus) or CloudWatch custom metrics. Neither is defined.
