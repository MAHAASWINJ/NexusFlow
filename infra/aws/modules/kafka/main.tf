# Amazon MSK, provisioned (dev: 2 small brokers; prod: 3 brokers over 3 AZs with the replication settings
# of the local distributed profile) or Serverless (no brokers to size, but its base charge alone is
# several times the small provisioned cluster; see docs/aws.md, cost).
# Clients authenticate with IAM (SASL/OAUTHBEARER on port 9098); all traffic is TLS.

locals {
  # 3 brokers: RF 3 / min.insync 2 (one broker may fail with no loss and no write outage).
  # 2 brokers (dev): RF 2 / min.insync 1 (no loss of acknowledged writes only while both are up).
  replication = var.serverless ? 3 : min(3, var.broker_count)
  min_insync  = local.replication - 1
}

resource "aws_security_group" "msk" {
  name        = "${var.name}-msk"
  description = "MSK brokers: IAM-authenticated TLS from the platform tasks only"
  vpc_id      = var.vpc_id
  tags        = { Name = "${var.name}-msk" }
}

resource "aws_vpc_security_group_ingress_rule" "msk_from_tasks" {
  for_each                     = toset(var.client_security_group_ids)
  security_group_id            = aws_security_group.msk.id
  referenced_security_group_id = each.value
  ip_protocol                  = "tcp"
  from_port                    = 9098
  to_port                      = 9098
  description                  = "Kafka (IAM auth, TLS) from platform tasks"
}

resource "aws_msk_serverless_cluster" "this" {
  count        = var.serverless ? 1 : 0
  cluster_name = var.name
  vpc_config {
    subnet_ids         = var.subnet_ids
    security_group_ids = [aws_security_group.msk.id]
  }
  client_authentication {
    sasl {
      iam {
        enabled = true
      }
    }
  }
}

resource "aws_msk_configuration" "this" {
  count             = var.serverless ? 0 : 1
  name              = "${var.name}-config"
  kafka_versions    = [var.kafka_version]
  server_properties = <<-PROPS
    auto.create.topics.enable=false
    default.replication.factor=${local.replication}
    min.insync.replicas=${local.min_insync}
    offsets.topic.replication.factor=${local.replication}
    transaction.state.log.replication.factor=${local.replication}
    transaction.state.log.min.isr=${local.min_insync}
    unclean.leader.election.enable=false
    num.partitions=6
    log.retention.hours=168
  PROPS
}

resource "aws_cloudwatch_log_group" "broker" {
  # checkov:skip=CKV_AWS_338:retention is a variable: 365 days in prod, 14 in dev
  count             = var.serverless ? 0 : 1
  name              = "/nexusflow/${var.name}/msk"
  retention_in_days = var.log_retention_days
  kms_key_id        = var.kms_key_arn
}

resource "aws_msk_cluster" "this" {
  count                  = var.serverless ? 0 : 1
  cluster_name           = var.name
  kafka_version          = var.kafka_version
  number_of_broker_nodes = var.broker_count
  enhanced_monitoring    = "PER_TOPIC_PER_BROKER"

  broker_node_group_info {
    instance_type   = var.broker_instance_type
    client_subnets  = var.subnet_ids
    security_groups = [aws_security_group.msk.id]
    storage_info {
      ebs_storage_info {
        volume_size = var.broker_volume_gb
      }
    }
    connectivity_info {
      public_access {
        type = "DISABLED"
      }
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.this[0].arn
    revision = aws_msk_configuration.this[0].latest_revision
  }

  client_authentication {
    unauthenticated = false
    sasl {
      iam = true
    }
  }

  encryption_info {
    encryption_at_rest_kms_key_arn = var.kms_key_arn
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  open_monitoring {
    prometheus {
      jmx_exporter {
        enabled_in_broker = true
      }
      node_exporter {
        enabled_in_broker = true
      }
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.broker[0].name
      }
    }
  }

  lifecycle {
    precondition {
      condition     = var.broker_count % length(var.subnet_ids) == 0
      error_message = "broker_count must be a multiple of the number of subnets (one AZ per subnet)."
    }
  }
}
