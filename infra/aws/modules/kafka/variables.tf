variable "name" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "subnet_ids" {
  description = "Private subnets, one per AZ"
  type        = list(string)
}

variable "client_security_group_ids" {
  description = "Security groups allowed to connect (the ECS tasks)"
  type        = list(string)
}

variable "serverless" {
  description = "MSK Serverless (dev) instead of a provisioned cluster (prod)"
  type        = bool
}

variable "kafka_version" {
  type    = string
  default = "3.9.x"
}

variable "broker_count" {
  type    = number
  default = 3
}

variable "broker_instance_type" {
  type    = string
  default = "kafka.m7g.large"
}

variable "broker_volume_gb" {
  type    = number
  default = 100
}

variable "kms_key_arn" {
  type = string
}

variable "log_retention_days" {
  type = number
}
