#!/usr/bin/env bash
# Read-only checks before deploying. Creates no resources.
set -euo pipefail
REGION="${REGION:-us-east-1}"
SNAPSHOT="${GBIF_SNAPSHOT:-2026-11-01}"

echo "1) AWS CLI version (must be released after 2026-12-01 for DuckDB):"
aws --version

echo "2) Is DuckDB listed among the engine versions in ${REGION}?"
aws athena list-engine-versions --region "$REGION" \
  --query "EngineVersions[].SelectedEngineVersion" --output text | tr '\t' '\n' | grep -x "DuckDB" \
  || { echo "   DuckDB NOT available in ${REGION}"; exit 1; }

echo "3) Available GBIF snapshots (pick one for GbifSnapshot):"
aws s3 ls --no-sign-request "s3://gbif-open-data-us-east-1/occurrence/" | tail -n 5

echo "4) Does snapshot ${SNAPSHOT} exist?"
# No "| head": closing the pipe early sends SIGPIPE to aws and, with pipefail, a false "does not exist".
FOUND=$(aws s3api list-objects-v2 --no-sign-request --bucket gbif-open-data-us-east-1 \
  --prefix "occurrence/${SNAPSHOT}/occurrence.parquet/" --max-items 3 \
  --query "Contents[].Key" --output text 2>/dev/null || true)
if [ -z "$FOUND" ] || [ "$FOUND" = "None" ]; then
  echo "   Does not exist: use one from the list above"; exit 1
fi
echo "$FOUND" | tr '\t' '\n' | grep -vx 'None' | sed 's/^/   /'

echo "5) Athena service-linked role for DuckDB:"
aws iam get-role --role-name AWSServiceRoleForAmazonAthena --query Role.Arn --output text 2>/dev/null \
  || echo "   Does not exist yet: Athena creates it with the DuckDB workgroup (requires iam:CreateServiceLinkedRole)."

echo "6) boto3 supports DuckDB:"
python3 -c "import boto3" 2>/dev/null \
  || { echo "   boto3 not installed: pip install -U -r bench/requirements.txt"; exit 1; }
python3 -c "import boto3;c=boto3.client('athena',region_name='$REGION');m=c.meta.service_model.shape_for('QueryExecutionStatistics').members;print('   ok' if 'DpuConsumedInMillis' in m else '   UPGRADE boto3: pip install -U -r bench/requirements.txt')"
