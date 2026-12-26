#!/usr/bin/env bash
# Deploy NexusFlow to AWS (dev or prod). Not run by CI and never run without an explicit confirmation.
#
#   infra/aws/scripts/deploy.sh dev            # plan, show it, ask, apply
#
# Needs: AWS credentials for the target account, terraform >= 1.9, docker, and
#   infra/aws/envs/<env>/backend.hcl   (from backend.hcl.example: encrypted, versioned state bucket)
#   infra/aws/envs/<env>/<env>.tfvars  (certificate_arn, alarm_email, streaming_image, flows_image)
# The API image is built from docker/api.Dockerfile and pushed to the environment's ECR repository.
# Images for the streaming job and the flows worker are not built here (see docs/aws.md, "Gaps").
set -euo pipefail

ENV="${1:?usage: deploy.sh dev|prod}"
[[ "$ENV" == dev || "$ENV" == prod ]] || { echo "environment must be dev or prod" >&2; exit 2; }
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
DIR="$ROOT/infra/aws/envs/$ENV"
TFVARS="$DIR/$ENV.tfvars"
[[ -f "$DIR/backend.hcl" ]] || { echo "missing $DIR/backend.hcl (copy backend.hcl.example)" >&2; exit 2; }
[[ -f "$TFVARS" ]] || { echo "missing $TFVARS" >&2; exit 2; }

ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
REGION="$(aws configure get region || echo eu-central-1)"
echo "Target: account $ACCOUNT, region $REGION, environment $ENV"

terraform -chdir="$DIR" init -input=false -backend-config=backend.hcl

# First apply creates the ECR repositories; the API image needs them before its service can start.
TAG="$(git -C "$ROOT" rev-parse --short=12 HEAD)"
REPO="$ACCOUNT.dkr.ecr.$REGION.amazonaws.com/nexusflow-$ENV/api"
if aws ecr describe-repositories --repository-names "nexusflow-$ENV/api" >/dev/null 2>&1; then
  aws ecr get-login-password | docker login --username AWS --password-stdin "${REPO%%/*}"
  docker build -f "$ROOT/docker/api.Dockerfile" -t "$REPO:$TAG" "$ROOT"
  docker push "$REPO:$TAG"
else
  echo "ECR repository does not exist yet: the first apply creates it; run this script again to push the API image."
fi

PLAN="$DIR/$ENV-$TAG.tfplan"
terraform -chdir="$DIR" plan -input=false -var-file="$TFVARS" -var "api_image=$REPO:$TAG" -out="$PLAN"

read -r -p "Apply this plan to $ENV in account $ACCOUNT? Type the environment name to continue: " answer
[[ "$answer" == "$ENV" ]] || { echo "not confirmed; nothing applied"; rm -f "$PLAN"; exit 1; }
terraform -chdir="$DIR" apply -input=false "$PLAN"
rm -f "$PLAN"
terraform -chdir="$DIR" output
