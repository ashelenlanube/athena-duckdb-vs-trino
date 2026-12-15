#!/usr/bin/env bash
# Deletes everything the demo creates. Does not touch the public GBIF bucket.
set -euo pipefail
REGION="${REGION:-us-east-1}"
STACK="${STACK:-athena-duckdb-bench}"
WG_CLI="athena-bench-duck-${REGION}"

if aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" >/dev/null 2>&1; then
  BUCKET="$(aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
    --query "Stacks[0].Outputs[?OutputKey=='ResultsBucketName'].OutputValue" --output text)"
  if [[ -n "$BUCKET" && "$BUCKET" != "None" ]]; then
    echo "Emptying s3://$BUCKET (v3 results)..."
    aws s3 rm "s3://$BUCKET" --recursive --region "$REGION"
  fi
  echo "Deleting stack $STACK..."
  aws cloudformation delete-stack --region "$REGION" --stack-name "$STACK"
  aws cloudformation wait stack-delete-complete --region "$REGION" --stack-name "$STACK"
else
  echo "Stack $STACK does not exist."
fi

# DuckDB workgroup created with the CLI (if the fallback was used).
if aws athena get-work-group --region "$REGION" --work-group "$WG_CLI" >/dev/null 2>&1; then
  echo "Deleting workgroup $WG_CLI..."
  aws athena delete-work-group --region "$REGION" --work-group "$WG_CLI" --recursive-delete-option
fi

echo "Done. Left behind (no cost): the AWSServiceRoleForAmazonAthena service-linked role and"
echo "the DuckDB managed query results, which Athena deletes on its own after 24 h."
echo "Check: aws athena list-work-groups --region $REGION --query \"WorkGroups[?starts_with(Name,'athena-bench')]\""
