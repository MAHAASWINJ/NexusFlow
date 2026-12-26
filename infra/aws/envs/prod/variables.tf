# prod: three AZs, a NAT gateway per AZ, provisioned MSK (3 brokers, RF 3, min.insync 2), Multi-AZ
# PostgreSQL with deletion protection and 14-day backups, at least two API tasks.

variable "region" {
  type    = string
  default = "us-east-1" # the region the cost estimate in docs/aws.md is priced for
}

variable "vpc_cidr" {
  type    = string
  default = "10.50.0.0/16"
}

variable "az_count" {
  type    = number
  default = 3
}

variable "single_nat_gateway" {
  type    = bool
  default = false
}

variable "log_retention_days" {
  type    = number
  default = 365
}

variable "msk_serverless" {
  type    = bool
  default = false
}

variable "msk_broker_instance_type" {
  type    = string
  default = "kafka.m7g.large"
}

variable "msk_broker_count" {
  type    = number
  default = 3
}

variable "msk_broker_volume_gb" {
  type    = number
  default = 100
}

variable "db_instance_class" {
  type    = string
  default = "db.m7g.large"
}

variable "db_multi_az" {
  type    = bool
  default = true
}

variable "certificate_arn" {
  description = "ACM certificate ARN for the API's domain (required to apply)"
  type        = string
}

variable "alarm_email" {
  type    = string
  default = ""
}

variable "api_image" {
  description = "API image in ECR, by immutable tag or digest"
  type        = string
}

variable "streaming_image" {
  type = string
}

variable "flows_image" {
  type = string
}

variable "api_desired_count" {
  type    = number
  default = 2
}

variable "api_max_count" {
  type    = number
  default = 6
}

variable "streaming_cpu" {
  type    = number
  default = 4096
}

variable "streaming_memory" {
  type    = number
  default = 8192
}
