variable "name" {
  description = "Name prefix for every resource"
  type        = string
}

variable "region" {
  type = string
}

variable "cidr" {
  type    = string
  default = "10.40.0.0/16"
}

variable "az_count" {
  description = "Availability zones used (MSK provisioned with 3 brokers needs 3)"
  type        = number
  default     = 2
  validation {
    condition     = var.az_count >= 2 && var.az_count <= 3
    error_message = "az_count must be 2 or 3."
  }
}

variable "single_nat_gateway" {
  description = "One NAT gateway for all AZs (cheaper, but an AZ failure cuts private egress)"
  type        = bool
}

variable "kms_key_arn" {
  type = string
}

variable "log_retention_days" {
  type = number
}
