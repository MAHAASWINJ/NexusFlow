# What replaced AWS

Until 27 December 2026 the repository contained optional Amazon S3 and MSK integrations and a Terraform design that was
never deployed. All of it was removed on 28 December. The platform always ran locally without AWS; now nothing in it
refers to an AWS service. The old code is in the Git history at `4078dc2`.

```mermaid
flowchart LR
  SRC["Wikimedia (live)<br/>Shopify (optional)"] --> K[(Kafka)]
  K --> S["Spark<br/>Bronze · Silver · Gold"]
  S --> L[("data/lake<br/>or SeaweedFS")]
  L --> P[(PostgreSQL + dbt)] --> F[Feast] --> M[MLflow] --> A[FastAPI] --> U[React]
  PR[Prefect] -. schedules, retries .-> P & F & M
  LOG[service logs] --> W[log worker] --> LO[Loki] --> G[Grafana]
  A -- /metrics --> PM[Prometheus] --> G
  ENV[".env or OpenBao"] -. credentials .-> A & S
  L -. copies .-> O[("SeaweedFS")]
  M -. copies .-> O
```

| AWS service | Where it was used | Now | License | Needed? |
|---|---|---|---|---|
| S3 | lake sync, lake on S3, Terraform | local folder, or SeaweedFS ([why not MinIO](OBJECT_STORAGE.md#why-seaweedfs-and-not-minio)) | Apache-2.0 | optional |
| MSK | IAM login for Kafka clients, Terraform | the Apache Kafka that was already here; topics, contracts, offsets and dead-letter topic unchanged | Apache-2.0 | yes |
| Secrets Manager, KMS | Terraform only | `.env`, or OpenBao ([SECRETS.md](SECRETS.md)) | MPL-2.0 | optional |
| CloudWatch | Terraform only | Prometheus and Grafana (already here), plus Loki for logs ([observability.md](observability.md)) | Apache-2.0, AGPL-3.0 | optional |
| IAM | Terraform and MSK login | the platform's own users and roles, and separate PostgreSQL logins ([security.md](security.md)) | | yes |
| RDS, ECS, EFS, ALB, Glue | Terraform only | local PostgreSQL and processes started by `nexusflow.stack` | | yes |
| Step Functions | not used | Prefect, already here: retries, status, reruns | Apache-2.0 | yes |
| Lambda | not used | nothing to convert. Workers are supervised Python processes | | |
| SQS | not used | nothing. Kafka carries events, Prefect runs tasks, so RabbitMQ would have no job | | |
| EventBridge | not used | nothing. Kafka topics and Prefect schedules cover it, so NATS would have no job | | |

**Not added on purpose:** RabbitMQ, NATS and Keycloak. Each would be one more server on a machine with 7 GB of memory,
without a task that is not already done.

**What is left with "AWS" in its name:** writing the lake to an S3-compatible store from Spark needs Hadoop's S3 module,
which is built on Amazon's open-source Java library. It is downloaded only with `stack fetch --storage` and talks only
to `S3_ENDPOINT_URL`. The Python package `boto3` is gone.

| Removed | |
|---|---|
| Code | `nexusflow/aws`, the MSK login in the Kafka clients and in Spark |
| Infrastructure | `infra/aws` (Terraform), its CI job, `.github/workflows/deploy.yml` |
| Packages | `boto3`, `botocore`, `s3transfer`, `jmespath` |
| Settings | `KAFKA_AUTH`, `AWS_REGION`, `NEXUSFLOW_LAKE_S3_URI`, `NEXUSFLOW_LAKE_URI`, `NEXUSFLOW_S3_ENDPOINT_URL`, `NEXUSFLOW_MSK_CLUSTER_ARN` |
| Tests | `tests/unit/test_aws.py`: the MSK tests went with the code; the sync tests continue in `test_objectstore.py` |
