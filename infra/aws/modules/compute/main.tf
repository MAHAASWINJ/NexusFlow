# ECS Fargate: the API behind an HTTPS load balancer (with WAF), the Spark streaming job and the Prefect
# flows worker. Each service has its own task role with only the permissions it uses.

data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

locals {
  account = data.aws_caller_identity.current.account_id
  region  = data.aws_region.current.region
  # MSK resource ARNs include a cluster UUID that is only known after creation: match it with *.
  msk_topic = "arn:aws:kafka:${local.region}:${local.account}:topic/${var.msk_cluster_name}/*"
  msk_group = "arn:aws:kafka:${local.region}:${local.account}:group/${var.msk_cluster_name}/*"
  common_env = [
    { name = "KAFKA_BOOTSTRAP_SERVERS", value = var.kafka_bootstrap },
    { name = "KAFKA_REPLICATION_FACTOR", value = tostring(var.kafka_replication_factor) },
    { name = "KAFKA_MIN_INSYNC_REPLICAS", value = tostring(var.kafka_min_insync_replicas) },
    { name = "POSTGRES_HOST", value = var.db_endpoint },
    { name = "POSTGRES_PORT", value = tostring(var.db_port) },
    { name = "POSTGRES_USER", value = "nexusflow" },
    { name = "KAFKA_AUTH", value = "aws-msk-iam" },
    { name = "AWS_REGION", value = local.region },
    # Checkpoints and model artifacts must outlive a task: a streaming job that lost its checkpoints would
    # start again at the first offset, next to a lake that already holds those records.
    { name = "NEXUSFLOW_DATA_DIR", value = "/data" },
    { name = "NEXUSFLOW_LAKE_URI", value = "s3://${var.lake_bucket}" },
    { name = "TMPDIR", value = "/tmp" },
  ]
  common_secrets = [
    { name = "POSTGRES_PASSWORD", valueFrom = "${var.db_secret_arn}:password::" },
    { name = "JWT_SECRET", valueFrom = var.jwt_secret_arn },
  ]
  services = {
    api = {
      image   = var.api_image
      cpu     = var.api_cpu
      memory  = var.api_memory
      command = null
      port    = 18000
      desired = var.api_desired_count
      env     = [{ name = "LIVE_FEED_ENABLED", value = "true" }]
      secrets = [{ name = "ADMIN_PASSWORD", valueFrom = var.admin_password_secret_arn }]
    }
    streaming = {
      image   = var.streaming_image
      cpu     = var.streaming_cpu
      memory  = var.streaming_memory
      command = ["python", "-m", "streaming.jobs.stream_events"]
      port    = null
      desired = 1 # one driver: Structured Streaming checkpoints allow a single writer per query
      env     = [{ name = "SPARK_MASTER", value = "local[${var.streaming_cpu / 1024}]" }]
      secrets = []
    }
    flows = {
      image   = var.flows_image
      cpu     = var.flows_cpu
      memory  = var.flows_memory
      command = ["python", "-m", "orchestration.serve"]
      port    = null
      desired = 1
      env     = []
      secrets = []
    }
  }
}

# ---------------------------------------------------------------- images and logs

resource "aws_ecr_repository" "this" {
  for_each             = toset(["api", "streaming", "flows"])
  name                 = "${var.name}/${each.key}"
  image_tag_mutability = "IMMUTABLE"
  image_scanning_configuration {
    scan_on_push = true
  }
  encryption_configuration {
    encryption_type = "KMS"
    kms_key         = var.kms_key_arn
  }
}

resource "aws_ecr_lifecycle_policy" "this" {
  for_each   = aws_ecr_repository.this
  repository = each.value.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the newest 20 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 20 }
      action       = { type = "expire" }
    }]
  })
}

resource "aws_cloudwatch_log_group" "service" {
  # checkov:skip=CKV_AWS_338:retention is a variable: 365 days in prod, 14 in dev
  for_each          = local.services
  name              = "/nexusflow/${var.name}/${each.key}"
  retention_in_days = var.log_retention_days
  kms_key_id        = var.kms_key_arn
}

resource "aws_ecs_cluster" "this" {
  name = var.name
  setting {
    name  = "containerInsights"
    value = "enhanced"
  }
}

# ---------------------------------------------------------------- IAM

data "aws_iam_policy_document" "ecs_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account]
    }
  }
}

# Execution role: pull images, write logs, read the secrets injected into the containers.
resource "aws_iam_role" "execution" {
  name               = "${var.name}-ecs-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy_attachment" "execution" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

data "aws_iam_policy_document" "execution_secrets" {
  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [var.db_secret_arn, var.jwt_secret_arn, var.admin_password_secret_arn]
  }
  statement {
    actions   = ["kms:Decrypt"]
    resources = [var.kms_key_arn]
  }
}

resource "aws_iam_role_policy" "execution_secrets" {
  name   = "read-injected-secrets"
  role   = aws_iam_role.execution.id
  policy = data.aws_iam_policy_document.execution_secrets.json
}

data "aws_iam_policy_document" "task" {
  for_each = local.services

  statement {
    sid       = "KafkaConnect"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [var.msk_cluster_arn]
  }
  statement {
    sid = "KafkaRead"
    actions = [
      "kafka-cluster:DescribeTopic", "kafka-cluster:ReadData",
      "kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup",
    ]
    resources = [local.msk_topic, local.msk_group]
  }
  dynamic "statement" {
    # the streaming job writes the DLQ; the flows worker publishes events, creates topics and replays
    for_each = each.key == "api" ? [] : [1]
    content {
      sid       = "KafkaWrite"
      actions   = ["kafka-cluster:WriteData", "kafka-cluster:CreateTopic", "kafka-cluster:WriteDataIdempotently"]
      resources = [local.msk_topic, var.msk_cluster_arn]
    }
  }
  statement {
    sid       = "LakeList"
    actions   = ["s3:ListBucket"]
    resources = [var.lake_bucket_arn]
  }
  statement {
    sid       = "LakeRead"
    actions   = ["s3:GetObject"]
    resources = ["${var.lake_bucket_arn}/*"]
  }
  dynamic "statement" {
    # only the streaming job writes the lake (and its checkpoints); flows write Gold batch tables
    for_each = each.key == "api" ? [] : [1]
    content {
      sid       = "LakeWrite"
      actions   = ["s3:PutObject", "s3:DeleteObject"]
      resources = each.key == "streaming" ? ["${var.lake_bucket_arn}/*"] : ["${var.lake_bucket_arn}/gold/*", "${var.lake_bucket_arn}/mlartifacts/*"]
    }
  }
  statement {
    sid       = "DataVolume"
    actions   = ["elasticfilesystem:ClientMount", "elasticfilesystem:ClientWrite"]
    resources = [aws_efs_file_system.data.arn]
  }
  statement {
    sid       = "LakeKey"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
    resources = [var.kms_key_arn]
  }
  dynamic "statement" {
    for_each = each.key == "flows" ? [1] : []
    content {
      sid       = "Catalog"
      actions   = ["glue:StartCrawler", "glue:GetCrawler"]
      resources = [var.glue_crawler_arn]
    }
  }
}

resource "aws_iam_role" "task" {
  for_each           = local.services
  name               = "${var.name}-${each.key}-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy" "task" {
  for_each = local.services
  name     = "${each.key}-permissions"
  role     = aws_iam_role.task[each.key].id
  policy   = data.aws_iam_policy_document.task[each.key].json
}

# ---------------------------------------------------------------- shared data volume

resource "aws_efs_file_system" "data" {
  creation_token = "${var.name}-data"
  encrypted      = true
  kms_key_id     = var.kms_key_arn
  tags           = { Name = "${var.name}-data" }
}

resource "aws_efs_access_point" "data" {
  file_system_id = aws_efs_file_system.data.id
  posix_user {
    uid = 10001
    gid = 10001
  }
  root_directory {
    path = "/nexusflow"
    creation_info {
      owner_uid   = 10001
      owner_gid   = 10001
      permissions = "750"
    }
  }
}

resource "aws_security_group" "efs" {
  name        = "${var.name}-efs"
  description = "Data volume: NFS from the platform's tasks only"
  vpc_id      = var.vpc_id
  tags        = { Name = "${var.name}-efs" }
}

resource "aws_vpc_security_group_ingress_rule" "efs" {
  security_group_id            = aws_security_group.efs.id
  referenced_security_group_id = var.task_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 2049
  to_port                      = 2049
  description                  = "NFS from ECS tasks"
}

resource "aws_efs_mount_target" "data" {
  count           = length(var.private_subnet_ids)
  file_system_id  = aws_efs_file_system.data.id
  subnet_id       = var.private_subnet_ids[count.index]
  security_groups = [aws_security_group.efs.id]
}

# ---------------------------------------------------------------- tasks and services

resource "aws_ecs_task_definition" "this" {
  for_each                 = local.services
  family                   = "${var.name}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = each.value.cpu
  memory                   = each.value.memory
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task[each.key].arn
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }
  volume {
    name = "tmp"
  }
  volume {
    name = "data"
    efs_volume_configuration {
      file_system_id     = aws_efs_file_system.data.id
      transit_encryption = "ENABLED"
      authorization_config {
        access_point_id = aws_efs_access_point.data.id
        iam             = "ENABLED"
      }
    }
  }
  container_definitions = jsonencode([{
    name                   = each.key
    image                  = each.value.image
    command                = each.value.command
    essential              = true
    readonlyRootFilesystem = true
    user                   = "10001"
    environment            = concat(local.common_env, each.value.env)
    secrets                = concat(local.common_secrets, each.value.secrets)
    portMappings           = each.value.port == null ? [] : [{ containerPort = each.value.port, protocol = "tcp" }]
    mountPoints            = [{ sourceVolume = "tmp", containerPath = "/tmp" }, { sourceVolume = "data", containerPath = "/data" }]
    linuxParameters        = { initProcessEnabled = true }
    healthCheck = each.value.port == null ? null : {
      command     = ["CMD-SHELL", "python -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:${each.value.port}/health', timeout=4)\""]
      interval    = 30
      timeout     = 5
      retries     = 3
      startPeriod = 60
    }
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.service[each.key].name
        awslogs-region        = local.region
        awslogs-stream-prefix = each.key
      }
    }
  }])
}

resource "aws_ecs_service" "this" {
  for_each               = local.services
  name                   = each.key
  cluster                = aws_ecs_cluster.this.id
  task_definition        = aws_ecs_task_definition.this[each.key].arn
  desired_count          = each.value.desired
  launch_type            = "FARGATE"
  enable_execute_command = false
  propagate_tags         = "SERVICE"
  # one streaming driver at a time: stop the old task before starting the new one
  deployment_minimum_healthy_percent = each.key == "streaming" ? 0 : 100
  deployment_maximum_percent         = each.key == "streaming" ? 100 : 200

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [var.task_security_group_id]
    assign_public_ip = false
  }

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  dynamic "load_balancer" {
    for_each = each.key == "api" ? [1] : []
    content {
      target_group_arn = aws_lb_target_group.api.arn
      container_name   = "api"
      container_port   = 18000
    }
  }

  depends_on = [aws_lb_listener.https, aws_efs_mount_target.data]
}

resource "aws_appautoscaling_target" "api" {
  service_namespace  = "ecs"
  resource_id        = "service/${aws_ecs_cluster.this.name}/${aws_ecs_service.this["api"].name}"
  scalable_dimension = "ecs:service:DesiredCount"
  min_capacity       = var.api_desired_count
  max_capacity       = var.api_max_count
}

resource "aws_appautoscaling_policy" "api_cpu" {
  name               = "${var.name}-api-cpu"
  service_namespace  = aws_appautoscaling_target.api.service_namespace
  resource_id        = aws_appautoscaling_target.api.resource_id
  scalable_dimension = aws_appautoscaling_target.api.scalable_dimension
  policy_type        = "TargetTrackingScaling"
  target_tracking_scaling_policy_configuration {
    target_value = 60
    predefined_metric_specification {
      predefined_metric_type = "ECSServiceAverageCPUUtilization"
    }
  }
}

# ---------------------------------------------------------------- load balancer

resource "aws_security_group" "alb" {
  name        = "${var.name}-alb"
  description = "Public HTTPS entry point"
  vpc_id      = var.vpc_id
  tags        = { Name = "${var.name}-alb" }
}

resource "aws_vpc_security_group_ingress_rule" "alb_https" {
  # checkov:skip=CKV_AWS_260:public HTTPS endpoint by design (WAF in front)
  security_group_id = aws_security_group.alb.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  description       = "HTTPS from the internet"
}

resource "aws_vpc_security_group_ingress_rule" "alb_http" {
  # checkov:skip=CKV_AWS_260:only redirects to HTTPS
  security_group_id = aws_security_group.alb.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 80
  to_port           = 80
  description       = "HTTP, redirected to HTTPS"
}

resource "aws_vpc_security_group_egress_rule" "alb_to_api" {
  security_group_id            = aws_security_group.alb.id
  referenced_security_group_id = var.task_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 18000
  to_port                      = 18000
  description                  = "to the API tasks"
}

resource "aws_vpc_security_group_ingress_rule" "api_from_alb" {
  security_group_id            = var.task_security_group_id
  referenced_security_group_id = aws_security_group.alb.id
  ip_protocol                  = "tcp"
  from_port                    = 18000
  to_port                      = 18000
  description                  = "API from the load balancer"
}

resource "aws_lb" "this" {
  # checkov:skip=CKV2_AWS_20:HTTP listener exists only to redirect to HTTPS
  # checkov:skip=CKV_AWS_150:deletion protection is a variable: on in prod, off in dev
  name                       = var.name
  load_balancer_type         = "application"
  internal                   = false
  subnets                    = var.public_subnet_ids
  security_groups            = [aws_security_group.alb.id]
  drop_invalid_header_fields = true
  enable_deletion_protection = var.deletion_protection
  access_logs {
    bucket  = var.logs_bucket
    prefix  = "alb"
    enabled = true
  }
}

resource "aws_lb_target_group" "api" {
  name        = "${var.name}-api"
  port        = 18000
  protocol    = "HTTP" # TLS ends at the load balancer; the target is inside the private subnet
  target_type = "ip"
  vpc_id      = var.vpc_id
  health_check {
    path                = "/health"
    matcher             = "200"
    interval            = 15
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
  deregistration_delay = 30
}

resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.this.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = var.certificate_arn
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api.arn
  }
}

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.this.arn
  port              = 80
  protocol          = "HTTP"
  default_action {
    type = "redirect"
    redirect {
      port        = "443"
      protocol    = "HTTPS"
      status_code = "HTTP_301"
    }
  }
}

# ---------------------------------------------------------------- WAF

resource "aws_wafv2_web_acl" "this" {
  # checkov:skip=CKV2_AWS_31:WAF logging needs a Firehose stream; CloudWatch metrics are enabled instead
  name  = var.name
  scope = "REGIONAL"
  default_action {
    allow {}
  }
  rule {
    name     = "aws-common"
    priority = 1
    override_action {
      none {}
    }
    statement {
      managed_rule_group_statement {
        vendor_name = "AWS"
        name        = "AWSManagedRulesCommonRuleSet"
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "aws-common"
      sampled_requests_enabled   = true
    }
  }
  rule {
    name     = "aws-known-bad-inputs"
    priority = 2
    override_action {
      none {}
    }
    statement {
      managed_rule_group_statement {
        vendor_name = "AWS"
        name        = "AWSManagedRulesKnownBadInputsRuleSet"
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "aws-known-bad-inputs"
      sampled_requests_enabled   = true
    }
  }
  rule {
    # Tor exits and anonymising VPNs are blocked; hosting-provider ranges only counted, because API
    # automation legitimately runs from cloud IPs.
    name     = "aws-anonymous-ip"
    priority = 3
    override_action {
      none {}
    }
    statement {
      managed_rule_group_statement {
        vendor_name = "AWS"
        name        = "AWSManagedRulesAnonymousIpList"
        rule_action_override {
          name = "HostingProviderIPList"
          action_to_use {
            count {}
          }
        }
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "aws-anonymous-ip"
      sampled_requests_enabled   = true
    }
  }
  rule {
    name     = "rate-limit-per-ip"
    priority = 4
    action {
      block {}
    }
    statement {
      rate_based_statement {
        limit              = var.waf_rate_limit_per_5min
        aggregate_key_type = "IP"
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "rate-limit-per-ip"
      sampled_requests_enabled   = true
    }
  }
  visibility_config {
    cloudwatch_metrics_enabled = true
    metric_name                = var.name
    sampled_requests_enabled   = true
  }
}

resource "aws_wafv2_web_acl_association" "this" {
  resource_arn = aws_lb.this.arn
  web_acl_arn  = aws_wafv2_web_acl.this.arn
}
