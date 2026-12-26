variable "name" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "public_subnet_ids" {
  type = list(string)
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "task_security_group_id" {
  type = string
}

variable "kms_key_arn" {
  type = string
}

variable "log_retention_days" {
  type = number
}

variable "logs_bucket" {
  type = string
}

variable "certificate_arn" {
  description = "ACM certificate for the load balancer's HTTPS listener"
  type        = string
}

variable "deletion_protection" {
  type = bool
}

variable "waf_rate_limit_per_5min" {
  description = "Requests per client IP per 5 minutes before WAF blocks (on top of the API's own limits)"
  type        = number
  default     = 2000
}

variable "kafka_bootstrap" {
  type = string
}

variable "kafka_replication_factor" {
  type = number
}

variable "kafka_min_insync_replicas" {
  type = number
}

variable "msk_cluster_arn" {
  type = string
}

variable "msk_cluster_name" {
  type = string
}

variable "lake_bucket" {
  type = string
}

variable "lake_bucket_arn" {
  type = string
}

variable "glue_crawler_arn" {
  type = string
}

variable "db_endpoint" {
  type = string
}

variable "db_port" {
  type = number
}

variable "db_secret_arn" {
  type = string
}

variable "jwt_secret_arn" {
  type = string
}

variable "admin_password_secret_arn" {
  type = string
}

variable "api_image" {
  type = string
}

variable "streaming_image" {
  type = string
}

variable "flows_image" {
  type = string
}

variable "api_cpu" {
  type    = number
  default = 512
}

variable "api_memory" {
  type    = number
  default = 1024
}

variable "api_desired_count" {
  type = number
}

variable "api_max_count" {
  type = number
}

variable "streaming_cpu" {
  type    = number
  default = 2048
}

variable "streaming_memory" {
  type    = number
  default = 4096
}

variable "flows_cpu" {
  type    = number
  default = 1024
}

variable "flows_memory" {
  type    = number
  default = 4096
}
