variable "name" {
  type = string
}

variable "kms_key_arn" {
  type = string
}

variable "alarm_email" {
  description = "Address subscribed to the alarm topic (empty: no subscription)"
  type        = string
  default     = ""
}

variable "alb_arn_suffix" {
  type = string
}

variable "target_group_arn_suffix" {
  type = string
}

variable "cluster_name" {
  type = string
}

variable "service_names" {
  type = map(string)
}

variable "db_instance_id" {
  type = string
}

variable "msk_provisioned" {
  type = bool
}

variable "msk_cluster_name" {
  type = string
}
