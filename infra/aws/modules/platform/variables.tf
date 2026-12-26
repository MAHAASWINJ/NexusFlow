variable "name" {
  description = "Name prefix, e.g. nexusflow-dev"
  type        = string
}

variable "environment" {
  type = string
  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "environment must be dev or prod."
  }
}

variable "vpc_cidr" {
  type = string
}

variable "az_count" {
  type = number
}

variable "single_nat_gateway" {
  type = bool
}

variable "log_retention_days" {
  type = number
}

variable "msk_serverless" {
  type = bool
}

variable "msk_broker_instance_type" {
  type    = string
  default = "kafka.m7g.large"
}

variable "msk_broker_count" {
  type = number
}

variable "msk_broker_volume_gb" {
  type = number
}

variable "db_instance_class" {
  type = string
}

variable "db_multi_az" {
  type = bool
}

variable "certificate_arn" {
  type = string
}

variable "alarm_email" {
  type    = string
  default = ""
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

variable "api_desired_count" {
  type = number
}

variable "api_max_count" {
  type = number
}

variable "streaming_cpu" {
  type = number
}

variable "streaming_memory" {
  type = number
}
