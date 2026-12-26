output "cluster_arn" {
  value = var.serverless ? aws_msk_serverless_cluster.this[0].arn : aws_msk_cluster.this[0].arn
}

output "cluster_name" {
  value = var.name
}

output "bootstrap_brokers_iam" {
  description = "Bootstrap servers for IAM authentication (port 9098)"
  value = (var.serverless ? aws_msk_serverless_cluster.this[0].bootstrap_brokers_sasl_iam
  : aws_msk_cluster.this[0].bootstrap_brokers_sasl_iam)
}

output "replication_factor" {
  value = local.replication
}

output "min_insync_replicas" {
  value = local.min_insync
}

output "security_group_id" {
  value = aws_security_group.msk.id
}
