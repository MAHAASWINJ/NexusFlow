#!/usr/bin/env bash
# Destroy a NexusFlow environment. Irreversible for dev (buckets are force-destroyed, secrets deleted
# immediately). Prod is protected: deletion protection on the database and load balancer, a final
# database snapshot, 30-day secret recovery and non-force-destroyed buckets; it stops at those on purpose.
#
#   infra/aws/scripts/teardown.sh dev
set -euo pipefail

ENV="${1:?usage: teardown.sh dev|prod}"
[[ "$ENV" == dev || "$ENV" == prod ]] || { echo "environment must be dev or prod" >&2; exit 2; }
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
DIR="$ROOT/infra/aws/envs/$ENV"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"

if [[ "$ENV" == prod ]]; then
  cat <<'MSG'
Prod refuses a plain destroy: the database and load balancer have deletion protection and the lake
bucket is not force-destroyed. To remove prod deliberately:
  1. set deletion_protection to false for the database and load balancer (modules/platform) and apply;
  2. empty or retain the lake bucket (its data is the system of record);
  3. run this script again.
MSG
fi

terraform -chdir="$DIR" init -input=false -backend-config=backend.hcl
terraform -chdir="$DIR" plan -destroy -input=false -var-file="$DIR/$ENV.tfvars" -var "api_image=unused" -out="$DIR/destroy.tfplan"
read -r -p "DESTROY $ENV in account $ACCOUNT? Type 'destroy $ENV' to continue: " answer
[[ "$answer" == "destroy $ENV" ]] || { echo "not confirmed; nothing destroyed"; rm -f "$DIR/destroy.tfplan"; exit 1; }
terraform -chdir="$DIR" apply -input=false "$DIR/destroy.tfplan"
rm -f "$DIR/destroy.tfplan"
