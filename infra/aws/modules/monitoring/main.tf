# CloudWatch alarms to an encrypted SNS topic: the cloud counterparts of the local Prometheus rules
# (infra/observability/alerts.yml) where AWS publishes the metric. Kafka consumer lag and the pipeline's
# own metrics (DLQ rate, drift, data quality) stay in Prometheus; see docs/aws.md.

resource "aws_sns_topic" "alarms" {
  name              = "${var.name}-alarms"
  kms_master_key_id = var.kms_key_arn
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alarm_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alarms.arn
  protocol  = "email"
  endpoint  = var.alarm_email
}

locals {
  actions = [aws_sns_topic.alarms.arn]
  alarms = {
    api-5xx = {
      namespace = "AWS/ApplicationELB", metric = "HTTPCode_Target_5XX_Count", stat = "Sum", threshold = 10
      dims      = { LoadBalancer = var.alb_arn_suffix }, op = "GreaterThanThreshold", periods = 2
      desc      = "API returned more than 10 server errors per minute for 2 minutes"
    }
    api-latency-p95 = {
      namespace = "AWS/ApplicationELB", metric = "TargetResponseTime", stat = "p95", threshold = 1
      dims      = { LoadBalancer = var.alb_arn_suffix }, op = "GreaterThanThreshold", periods = 5
      desc      = "API p95 latency above 1 s for 5 minutes"
    }
    api-unhealthy-targets = {
      namespace = "AWS/ApplicationELB", metric = "UnHealthyHostCount", stat = "Maximum", threshold = 0
      dims      = { LoadBalancer = var.alb_arn_suffix, TargetGroup = var.target_group_arn_suffix }
      op        = "GreaterThanThreshold", periods = 3
      desc      = "An API task is failing its health check"
    }
    streaming-not-running = {
      namespace = "ECS/ContainerInsights", metric = "RunningTaskCount", stat = "Minimum", threshold = 1
      dims      = { ClusterName = var.cluster_name, ServiceName = var.service_names["streaming"] }
      op        = "LessThanThreshold", periods = 3
      desc      = "The Spark streaming job is not running"
    }
    flows-not-running = {
      namespace = "ECS/ContainerInsights", metric = "RunningTaskCount", stat = "Minimum", threshold = 1
      dims      = { ClusterName = var.cluster_name, ServiceName = var.service_names["flows"] }
      op        = "LessThanThreshold", periods = 5
      desc      = "The Prefect flows worker is not running"
    }
    streaming-memory = {
      namespace = "AWS/ECS", metric = "MemoryUtilization", stat = "Maximum", threshold = 90
      dims      = { ClusterName = var.cluster_name, ServiceName = var.service_names["streaming"] }
      op        = "GreaterThanThreshold", periods = 5
      desc      = "Streaming task memory above 90 %"
    }
    db-cpu = {
      namespace = "AWS/RDS", metric = "CPUUtilization", stat = "Average", threshold = 80
      dims      = { DBInstanceIdentifier = var.db_instance_id }, op = "GreaterThanThreshold", periods = 10
      desc      = "PostgreSQL CPU above 80 % for 10 minutes"
    }
    db-free-storage = {
      namespace = "AWS/RDS", metric = "FreeStorageSpace", stat = "Minimum", threshold = 5 * 1024 * 1024 * 1024
      dims      = { DBInstanceIdentifier = var.db_instance_id }, op = "LessThanThreshold", periods = 1
      desc      = "PostgreSQL has less than 5 GB free"
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "this" {
  for_each                  = local.alarms
  alarm_name                = "${var.name}-${each.key}"
  alarm_description         = each.value.desc
  namespace                 = each.value.namespace
  metric_name               = each.value.metric
  dimensions                = each.value.dims
  statistic                 = startswith(each.value.stat, "p") ? null : each.value.stat
  extended_statistic        = startswith(each.value.stat, "p") ? each.value.stat : null
  period                    = 60
  evaluation_periods        = each.value.periods
  threshold                 = each.value.threshold
  comparison_operator       = each.value.op
  treat_missing_data        = each.key == "streaming-not-running" || each.key == "flows-not-running" ? "breaching" : "notBreaching"
  alarm_actions             = local.actions
  ok_actions                = local.actions
  insufficient_data_actions = []
}

resource "aws_cloudwatch_metric_alarm" "msk_disk" {
  count               = var.msk_provisioned ? 1 : 0
  alarm_name          = "${var.name}-kafka-disk"
  alarm_description   = "A Kafka broker's data volume is more than 80 % full"
  namespace           = "AWS/Kafka"
  metric_name         = "KafkaDataLogsDiskUsed"
  dimensions          = { "Cluster Name" = var.msk_cluster_name }
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 80
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = local.actions
  ok_actions          = local.actions
}
