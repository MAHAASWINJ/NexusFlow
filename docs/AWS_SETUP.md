# AWS integrations (optional)

NexusFlow runs fully without AWS. The integrations below connect it to **AWS resources that already
exist**. They use the AWS SDK (boto3 and botocore), not mocks.
- Every AWS operation is printed with an `[AWS …]` prefix; local operations print `[local]`.
- No integration creates, modifies or deletes AWS infrastructure.
- A failed AWS call stops with an error saying what to fix. It is never silently replaced with local data.

| Integration | Status | What it does |
|---|---|---|
| Credentials and permission check | Implemented. Reaching AWS was verified from the development machine: AWS answered and rejected an invalid key, and the error was reported correctly | `python -m nexusflow.aws check`: STS identity; reachability of the configured bucket and MSK cluster (read-only) |
| Amazon S3 lake sync | Implemented and unit-tested against a fake S3 client; **not yet run against a real bucket** | `python -m nexusflow.aws s3-sync push\|pull --layers gold silver [--dry-run]` |
| Lake written directly to S3 | Implemented. Spark, the commit log, batch Gold and the readers were run against an S3-compatible server on this machine (13 of 13 checks); **not yet run against AWS** | `NEXUSFLOW_LAKE_URI=s3://bucket/prefix` |
| Amazon MSK with IAM authentication | Implemented: every Kafka client (producer, consumers, admin, API live feed, Spark source and sink). Token signing is unit-tested; **not yet run against a real cluster** | `KAFKA_AUTH=aws-msk-iam` |
| Infrastructure (Terraform) | Written and statically checked (fmt, validate, tflint, checkov in CI). **Never applied** | [aws.md](aws.md) |

## Credentials

The standard AWS credential chain is used:
- `AWS_PROFILE` or the default profile in `~/.aws`
- `aws sso login`
- `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
- an instance or ECS task role

Nothing in this repository holds credentials, and nothing should. Set the region with `AWS_REGION`.

Behind an HTTPS-inspecting proxy or antivirus (`CERTIFICATE_VERIFY_FAILED`), point botocore at a CA
bundle that includes the proxy's root. Do not disable TLS verification:

```bash
export AWS_CA_BUNDLE=/path/to/ca-bundle-including-proxy-root.pem
```

## 1. Check what is configured and reachable (read-only)

```bash
python -m nexusflow.aws check
```

```
[local] kafka_auth=none lake_s3_uri=s3://my-bucket/nexusflow msk_cluster_arn=set region=eu-west-1
[AWS STS] credentials OK: account ****1234, principal assumed-role/nexusflow-dev/...
[AWS S3] bucket my-bucket reachable; listing nexusflow OK (5 keys seen, max 5)
[AWS S3] write permission not tested (that would modify the bucket)
[AWS MSK] cluster nexusflow-dev state ACTIVE; IAM bootstrap: b-1.nexusflow....:9098,...
```

The exit code is 0 when everything configured is reachable, 1 when something failed, and 2 when there
are no usable credentials.

## 2. S3: sync the lake with an existing bucket

```bash
export NEXUSFLOW_LAKE_S3_URI=s3://my-existing-bucket/nexusflow    # in .env or the environment
python -m nexusflow.aws s3-sync push --layers gold --dry-run       # shows what would be uploaded
python -m nexusflow.aws s3-sync push --layers gold silver          # uploads new or changed files
python -m nexusflow.aws s3-sync pull --layers gold                 # downloads them into data/lake
```

How the sync behaves:
- **Which files move:** files whose size differs or that are missing on the other side. Nothing is
  ever deleted.
- **Bucket check:** the bucket must exist (`HeadBucket`), and NexusFlow never creates one.
- **Layers:** `bronze`, `silver`, `quarantine` and `gold` are mirrored under the prefix as
  `<prefix>/<layer>/...`.
- **Permissions needed:** `s3:ListBucket` on the bucket, `s3:PutObject` for push, `s3:GetObject` for
  pull, and `kms:GenerateDataKey`/`kms:Decrypt` if the bucket uses SSE-KMS.

## 3. S3: write the lake there directly

```bash
python -m nexusflow.stack fetch --aws                              # S3A jars for Spark, about 700 MB
export NEXUSFLOW_LAKE_URI=s3://my-existing-bucket/nexusflow        # in .env
export AWS_REGION=eu-north-1
python -m nexusflow.stack up core streaming
```

Bronze, Silver, quarantine and Gold then go to the bucket, and the warehouse load, dashboard and reconciliation read
them from there. Decide this before the first run: an existing `data/lake` is not moved. Start with empty
checkpoints, and do not point two installations at one prefix.

- **Checkpoints stay in `data/checkpoints`.** Losing them while keeping the bucket makes Spark start over next
  to data that is already there. Keep that directory on a disk that survives, for example EFS.
- **Permissions:** `s3:ListBucket`, `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload`, and the
  KMS actions if the bucket uses SSE-KMS.
- **Check it without AWS:** `scripts/verify_s3_lake.py` runs the real streaming queries against a local server.
- `NEXUSFLOW_S3_ENDPOINT_URL` selects other S3-compatible storage.

## 4. MSK: use Amazon MSK with IAM instead of local Kafka

```bash
export KAFKA_AUTH=aws-msk-iam
export AWS_REGION=eu-west-1
export KAFKA_BOOTSTRAP_SERVERS=b-1.mycluster....kafka.eu-west-1.amazonaws.com:9098,b-2...:9098
export NEXUSFLOW_MSK_CLUSTER_ARN=arn:aws:kafka:eu-west-1:123456789012:cluster/mycluster/...   # for `check`
export KAFKA_REPLICATION_FACTOR=3 KAFKA_MIN_INSYNC_REPLICAS=2
python -m nexusflow.stack fetch --aws        # AWS's MSK IAM login jar for Spark (checksum-verified)
python -m nexusflow.aws check
python -m nexusflow.bootstrap                # creates the platform's topics if missing (needs kafka-cluster:CreateTopic)
```

How it connects:
- **Python clients** (producer, consumers, admin, the API's live feed) use SASL/OAUTHBEARER over
  TLS. Each token is a SigV4-presigned `kafka-cluster:Connect` request, valid for 15 minutes and
  renewed automatically (`nexusflow/aws/msk.py`).
- **Spark** uses AWS's `IAMLoginModule`.
- **The cluster** must have IAM authentication enabled, and your identity needs the `kafka-cluster:*`
  actions for its topics and consumer groups. The per-service policies in
  `infra/aws/modules/compute/main.tf` are a least-privilege starting point.

To try MSK IAM without a cluster, `python -m nexusflow.aws msk-token` signs a token locally with your
credentials. It makes no network call, so it shows only that signing works.

## 5. Infrastructure

`infra/aws` holds Terraform for a complete deployment: VPC, S3 and Glue, MSK, RDS, ECS Fargate with
ALB and WAF, IAM, Secrets Manager, KMS and CloudWatch. It also has a cost estimate. It has **never
been applied**. Do not run `terraform apply` unless you intend to pay for the resources.
[aws.md](aws.md) describes it and what is still open.

## Local vs AWS at a glance

| Capability | Default (local) | With AWS configured |
|---|---|---|
| Event stream | Kafka on 127.0.0.1:19092 | Amazon MSK with IAM (`KAFKA_AUTH=aws-msk-iam`) |
| Lake storage | `data/lake` (Parquet) | written directly to S3 (`NEXUSFLOW_LAKE_URI`), or a copy via `s3-sync` |
| Credentials | none | the AWS credential chain |
| Infrastructure | `python -m nexusflow.stack` | yours. NexusFlow never creates any; Terraform is provided but not applied |
