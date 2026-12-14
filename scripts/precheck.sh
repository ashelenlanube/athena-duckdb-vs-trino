#!/usr/bin/env bash
# Comprobaciones de solo lectura antes de desplegar. No crea recursos.
set -euo pipefail
REGION="${REGION:-us-east-1}"
SNAPSHOT="${GBIF_SNAPSHOT:-2026-11-01}"

echo "1) Versión de AWS CLI (debe ser posterior al 1-dic-2026 para DuckDB):"
aws --version

echo "2) ¿DuckDB aparece en las versiones de motor de ${REGION}?"
aws athena list-engine-versions --region "$REGION" \
  --query "EngineVersions[].SelectedEngineVersion" --output text | tr '\t' '\n' | grep -x "DuckDB" \
  || { echo "   DuckDB NO disponible en ${REGION}"; exit 1; }

echo "3) Snapshots de GBIF disponibles (elige uno para GbifSnapshot):"
aws s3 ls --no-sign-request "s3://gbif-open-data-us-east-1/occurrence/" | tail -n 5

echo "4) ¿Existe el snapshot ${SNAPSHOT}?"
# Sin "| head": cortar la tubería provoca SIGPIPE en aws y, con pipefail, un falso "No existe".
FOUND=$(aws s3api list-objects-v2 --no-sign-request --bucket gbif-open-data-us-east-1 \
  --prefix "occurrence/${SNAPSHOT}/occurrence.parquet/" --max-items 3 \
  --query "Contents[].Key" --output text 2>/dev/null || true)
if [ -z "$FOUND" ] || [ "$FOUND" = "None" ]; then
  echo "   No existe: usa uno de la lista anterior"; exit 1
fi
echo "$FOUND" | tr '\t' '\n' | grep -vx 'None' | sed 's/^/   /'

echo "5) Service-linked role de Athena para DuckDB:"
aws iam get-role --role-name AWSServiceRoleForAmazonAthena --query Role.Arn --output text 2>/dev/null \
  || echo "   No existe todavía: Athena lo crea al crear el workgroup DuckDB (requiere iam:CreateServiceLinkedRole)."

echo "6) boto3 apto para DuckDB:"
python3 -c "import boto3" 2>/dev/null \
  || { echo "   boto3 no instalado: pip install -U -r bench/requirements.txt"; exit 1; }
python3 -c "import boto3;c=boto3.client('athena',region_name='$REGION');m=c.meta.service_model.shape_for('QueryExecutionStatistics').members;print('   ok' if 'DpuConsumedInMillis' in m else '   ACTUALIZA boto3: pip install -U -r bench/requirements.txt')"
