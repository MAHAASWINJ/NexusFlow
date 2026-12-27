# The whole platform for one environment. envs/dev and envs/prod differ only in the variables they pass.

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

locals {
  account = data.aws_caller_identity.current.account_id
  region  = data.aws_region.current.region
}

# One customer-managed key for the lake, database, secrets, logs, Kafka and images, rotated yearly.
data "aws_iam_policy_document" "kms" {
  # checkov:skip=CKV_AWS_109:key policy: "*" means this key only, and the account root keeps control (AWS default)
  # checkov:skip=CKV_AWS_111:key policy: "*" means this key only
  # checkov:skip=CKV_AWS_356:key policy: "*" means this key only
  statement {
    sid       = "AccountAdministers"
    actions   = ["kms:*"]
    resources = ["*"]
    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${local.account}:root"]
    }
  }
  statement {
    sid       = "CloudWatchLogsEncrypt"
    actions   = ["kms:Encrypt*", "kms:Decrypt*", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:Describe*"]
    resources = ["*"]
    principals {
      type        = "Service"
      identifiers = ["logs.${local.region}.amazonaws.com"]
    }
    condition {
      test     = "ArnLike"
      variable = "kms:EncryptionContext:aws:logs:arn"
      values   = ["arn:aws:logs:${local.region}:${local.account}:log-group:*"]
    }
  }
  statement {
    sid       = "CloudWatchAlarmsPublish"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey*"]
    resources = ["*"]
    principals {
      type        = "Service"
      identifiers = ["cloudwatch.amazonaws.com"]
    }
  }
}

resource "aws_kms_key" "this" {
  description             = "NexusFlow ${var.environment}: lake, database, secrets, logs, Kafka"
  enable_key_rotation     = true
  deletion_window_in_days = var.environment == "prod" ? 30 : 7
  policy                  = data.aws_iam_policy_document.kms.json
}

resource "aws_kms_alias" "this" {
  name          = "alias/${var.name}"
  target_key_id = aws_kms_key.this.key_id
}

module "network" {
  source             = "../network"
  name               = var.name
  region             = local.region
  cidr               = var.vpc_cidr
  az_count           = var.az_count
  single_nat_gateway = var.single_nat_gateway
  kms_key_arn        = aws_kms_key.this.arn
  log_retention_days = var.log_retention_days
}

# Shared by the ECS tasks; the database and Kafka admit this group only.
resource "aws_security_group" "tasks" {
  name        = "${var.name}-tasks"
  description = "ECS tasks of the platform"
  vpc_id      = module.network.vpc_id
  tags        = { Name = "${var.name}-tasks" }
}

resource "aws_vpc_security_group_egress_rule" "tasks_https" {
  security_group_id = aws_security_group.tasks.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  description       = "AWS APIs, ECR and S3 over HTTPS"
}

resource "aws_vpc_security_group_egress_rule" "tasks_in_vpc" {
  for_each          = { postgres = 5432, kafka = 9098, efs = 2049 }
  security_group_id = aws_security_group.tasks.id
  cidr_ipv4         = module.network.vpc_cidr
  ip_protocol       = "tcp"
  from_port         = each.value
  to_port           = each.value
  description       = "${each.key} inside the VPC"
}

module "lake" {
  source             = "../lake"
  name               = var.name
  kms_key_arn        = aws_kms_key.this.arn
  force_destroy      = var.environment != "prod"
  log_retention_days = var.log_retention_days
}

module "kafka" {
  source                    = "../kafka"
  name                      = var.name
  vpc_id                    = module.network.vpc_id
  subnet_ids                = module.network.private_subnet_ids
  client_security_group_ids = [aws_security_group.tasks.id]
  serverless                = var.msk_serverless
  broker_instance_type      = var.msk_broker_instance_type
  broker_count              = var.msk_broker_count
  broker_volume_gb          = var.msk_broker_volume_gb
  kms_key_arn               = aws_kms_key.this.arn
  log_retention_days        = var.log_retention_days
}

module "database" {
  source                    = "../database"
  name                      = var.name
  vpc_id                    = module.network.vpc_id
  subnet_ids                = module.network.private_subnet_ids
  client_security_group_ids = [aws_security_group.tasks.id]
  kms_key_arn               = aws_kms_key.this.arn
  instance_class            = var.db_instance_class
  multi_az                  = var.db_multi_az
  backup_retention_days     = var.environment == "prod" ? 14 : 1
  deletion_protection       = var.environment == "prod"
  final_snapshot            = var.environment == "prod"
}

module "secrets" {
  source               = "../secrets"
  name                 = var.name
  kms_key_arn          = aws_kms_key.this.arn
  recovery_window_days = var.environment == "prod" ? 30 : 0
}

module "compute" {
  source                    = "../compute"
  name                      = var.name
  vpc_id                    = module.network.vpc_id
  public_subnet_ids         = module.network.public_subnet_ids
  private_subnet_ids        = module.network.private_subnet_ids
  task_security_group_id    = aws_security_group.tasks.id
  kms_key_arn               = aws_kms_key.this.arn
  log_retention_days        = var.log_retention_days
  logs_bucket               = module.lake.logs_bucket
  certificate_arn           = var.certificate_arn
  deletion_protection       = var.environment == "prod"
  kafka_bootstrap           = module.kafka.bootstrap_brokers_iam
  kafka_replication_factor  = module.kafka.replication_factor
  kafka_min_insync_replicas = module.kafka.min_insync_replicas
  msk_cluster_arn           = module.kafka.cluster_arn
  msk_cluster_name          = module.kafka.cluster_name
  lake_bucket               = module.lake.lake_bucket
  lake_bucket_arn           = module.lake.lake_bucket_arn
  glue_crawler_arn          = module.lake.glue_crawler_arn
  db_endpoint               = module.database.endpoint
  db_port                   = module.database.port
  db_secret_arn             = module.database.master_secret_arn
  jwt_secret_arn            = module.secrets.jwt_secret_arn
  admin_password_secret_arn = module.secrets.admin_password_secret_arn
  api_image                 = var.api_image
  streaming_image           = var.streaming_image
  flows_image               = var.flows_image
  api_desired_count         = var.api_desired_count
  api_max_count             = var.api_max_count
  streaming_cpu             = var.streaming_cpu
  streaming_memory          = var.streaming_memory
}

module "monitoring" {
  source                  = "../monitoring"
  name                    = var.name
  kms_key_arn             = aws_kms_key.this.arn
  alarm_email             = var.alarm_email
  alb_arn_suffix          = module.compute.alb_arn_suffix
  target_group_arn_suffix = module.compute.target_group_arn_suffix
  cluster_name            = module.compute.cluster_name
  service_names           = module.compute.service_names
  db_instance_id          = module.database.instance_id
  msk_provisioned         = !var.msk_serverless
  msk_cluster_name        = module.kafka.cluster_name
}
