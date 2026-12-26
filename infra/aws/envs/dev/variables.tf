# dev: smallest sensible footprint. One NAT gateway, 2 small MSK brokers, single-AZ db.t4g.small, one API task.

variable "region" {
  type    = string
  default = "us-east-1" # the region the cost estimate in docs/aws.md is priced for
}

variable "vpc_cidr" {
  type    = string
  default = "10.40.0.0/16"
}

variable "az_count" {
  type    = number
  default = 2
}

variable "single_nat_gateway" {
  type    = bool
  default = true
}

variable "log_retention_days" {
  type    = number
  default = 14
}

variable "msk_serverless" {
  description = "MSK Serverless instead of brokers: simpler, but about 8x the cost of 2 x kafka.t3.small"
  type        = bool
  default     = false
}

variable "msk_broker_instance_type" {
  type    = string
  default = "kafka.t3.small"
}

variable "msk_broker_count" {
  type    = number
  default = 2
}

variable "msk_broker_volume_gb" {
  type    = number
  default = 20
}

variable "db_instance_class" {
  type    = string
  default = "db.t4g.small"
}

variable "db_multi_az" {
  type    = bool
  default = false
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
  default = 1
}

variable "api_max_count" {
  type    = number
  default = 2
}

variable "streaming_cpu" {
  type    = number
  default = 2048
}

variable "streaming_memory" {
  type    = number
  default = 4096
}
