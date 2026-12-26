# Application secrets in Secrets Manager. Values are generated here, so they exist in Terraform state:
# the state bucket must be encrypted and access-restricted (see envs/*/backend.hcl.example).
# Rotation: the JWT key is not rotated automatically, because rotating it signs every user out; rotate
# it deliberately by tainting random_password.jwt and redeploying the API.

resource "random_password" "jwt" {
  length  = 64
  special = false
}

resource "random_password" "admin" {
  length  = 24
  special = true
}

resource "aws_secretsmanager_secret" "jwt" {
  # checkov:skip=CKV2_AWS_57:rotation would sign out every user; rotated deliberately (see header)
  name                    = "${var.name}/jwt-secret"
  description             = "HS256 signing key for API tokens (JWT_SECRET)"
  kms_key_id              = var.kms_key_arn
  recovery_window_in_days = var.recovery_window_days
}

resource "aws_secretsmanager_secret_version" "jwt" {
  secret_id     = aws_secretsmanager_secret.jwt.id
  secret_string = random_password.jwt.result
}

resource "aws_secretsmanager_secret" "admin" {
  # checkov:skip=CKV2_AWS_57:bootstrap password for the first admin user; changed through the API after first sign-in
  name                    = "${var.name}/admin-password"
  description             = "Initial password of the dashboard admin user (ADMIN_PASSWORD)"
  kms_key_id              = var.kms_key_arn
  recovery_window_in_days = var.recovery_window_days
}

resource "aws_secretsmanager_secret_version" "admin" {
  secret_id     = aws_secretsmanager_secret.admin.id
  secret_string = random_password.admin.result
}
