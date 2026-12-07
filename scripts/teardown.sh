#!/usr/bin/env bash
# Borra todo lo que crea la demo. No toca el bucket público de GBIF.
set -euo pipefail
REGION="${REGION:-us-east-1}"
STACK="${STACK:-athena-duckdb-bench}"
WG_CLI="athena-bench-duck-${REGION}"

if aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" >/dev/null 2>&1; then
  BUCKET="$(aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
    --query "Stacks[0].Outputs[?OutputKey=='ResultsBucketName'].OutputValue" --output text)"
  if [[ -n "$BUCKET" && "$BUCKET" != "None" ]]; then
    echo "Vaciando s3://$BUCKET (resultados de v3)..."
    aws s3 rm "s3://$BUCKET" --recursive --region "$REGION"
  fi
  echo "Borrando stack $STACK..."
  aws cloudformation delete-stack --region "$REGION" --stack-name "$STACK"
  aws cloudformation wait stack-delete-complete --region "$REGION" --stack-name "$STACK"
else
  echo "Stack $STACK no existe."
fi

# Workgroup DuckDB creado por CLI (si se usó la alternativa).
if aws athena get-work-group --region "$REGION" --work-group "$WG_CLI" >/dev/null 2>&1; then
  echo "Borrando workgroup $WG_CLI..."
  aws athena delete-work-group --region "$REGION" --work-group "$WG_CLI" --recursive-delete-option
fi

echo "Listo. Quedan (sin costo): el service-linked role AWSServiceRoleForAmazonAthena y los"
echo "resultados administrados de DuckDB, que Athena borra solo a las 24 h."
echo "Verifica: aws athena list-work-groups --region $REGION --query \"WorkGroups[?starts_with(Name,'athena-bench')]\""
