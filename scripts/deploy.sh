#!/usr/bin/env bash
# Deploys the template. It creates resources that can incur charges: requires CONFIRM_SPEND=yes.
set -euo pipefail
REGION="${REGION:-us-east-1}"
STACK="${STACK:-athena-duckdb-bench}"
SNAPSHOT="${GBIF_SNAPSHOT:-2026-11-01}"
MAX_DPU="${DUCKDB_MAX_DPU:-32}"
CREATE_DUCK_WG="${CREATE_DUCKDB_WG:-true}"
HERE="$(cd "$(dirname "$0")/.." && pwd)"

if [[ "${CONFIRM_SPEND:-}" != "yes" ]]; then
  echo "This deployment creates resources in AWS. Run with CONFIRM_SPEND=yes $0" >&2
  exit 2
fi

aws cloudformation deploy \
  --region "$REGION" \
  --stack-name "$STACK" \
  --template-file "$HERE/template.yaml" \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides GbifSnapshot="$SNAPSHOT" DuckDbMaxDpu="$MAX_DPU" CreateDuckDbWorkgroup="$CREATE_DUCK_WG" \
  --tags project=athena-duckdb-bench

aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
  --query "Stacks[0].Outputs" --output table
