output "jwt_secret_arn" {
  value = aws_secretsmanager_secret.jwt.arn
}

output "admin_password_secret_arn" {
  value = aws_secretsmanager_secret.admin.arn
}
