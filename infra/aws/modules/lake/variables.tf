variable "name" {
  type = string
}

variable "kms_key_arn" {
  type = string
}

variable "force_destroy" {
  description = "Allow terraform destroy to delete non-empty buckets (dev only)"
  type        = bool
  default     = false
}

variable "log_retention_days" {
  type = number
}

variable "crawler_schedule" {
  description = "Glue crawler schedule (cron expression), or null to run it on demand"
  type        = string
  # Daily: Silver and Gold gain a new date partition per day, and every crawler run is billed for at
  # least 10 minutes, so an hourly schedule would cost about 24 times as much for nothing new.
  default = "cron(15 2 * * ? *)"
}
