# NexusFlow on AWS, prod environment. Validate only unless you mean to deploy (see docs/aws.md):
#   terraform -chdir=infra/aws/envs/prod init -backend=false && terraform -chdir=infra/aws/envs/prod validate
terraform {
  required_version = ">= 1.9"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
  # Remote state in an encrypted, versioned S3 bucket: terraform init -backend-config=backend.hcl
  backend "s3" {}
}

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      Project     = "nexusflow"
      Environment = "prod"
      ManagedBy   = "terraform"
    }
  }
}

module "platform" {
  source      = "../../modules/platform"
  name        = "nexusflow-prod"
  environment = "prod"

  vpc_cidr                 = var.vpc_cidr
  az_count                 = var.az_count
  single_nat_gateway       = var.single_nat_gateway
  log_retention_days       = var.log_retention_days
  msk_serverless           = var.msk_serverless
  msk_broker_instance_type = var.msk_broker_instance_type
  msk_broker_count         = var.msk_broker_count
  msk_broker_volume_gb     = var.msk_broker_volume_gb
  db_instance_class        = var.db_instance_class
  db_multi_az              = var.db_multi_az
  certificate_arn          = var.certificate_arn
  alarm_email              = var.alarm_email
  api_image                = var.api_image
  streaming_image          = var.streaming_image
  flows_image              = var.flows_image
  api_desired_count        = var.api_desired_count
  api_max_count            = var.api_max_count
  streaming_cpu            = var.streaming_cpu
  streaming_memory         = var.streaming_memory
}
