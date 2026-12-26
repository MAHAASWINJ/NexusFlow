output "api_url" {
  description = "Point a DNS name covered by the certificate at this load balancer"
  value       = "https://${module.compute.alb_dns_name}"
}

output "lake_bucket" {
  value = module.lake.lake_bucket
}

output "glue_database" {
  value = module.lake.glue_database
}

output "kafka_bootstrap_iam" {
  value = module.kafka.bootstrap_brokers_iam
}

output "database_endpoint" {
  value = module.database.endpoint
}

output "database_secret_arn" {
  value = module.database.master_secret_arn
}

output "ecr_repositories" {
  value = module.compute.ecr_repositories
}

output "ecs_cluster" {
  value = module.compute.cluster_name
}

output "alarm_topic_arn" {
  value = module.monitoring.alarm_topic_arn
}
