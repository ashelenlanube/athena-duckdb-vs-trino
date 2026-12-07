#!/usr/bin/env bash
# Alternativa si CloudFormation rechaza el workgroup DuckDB (desplegar con CREATE_DUCKDB_WG=false).
# Comando basado en el ejemplo de CLI de la documentación de AWS. Exige CONFIRM_SPEND=yes.
# NOTA: la doc usa la clave "Classification"; el modelo del SDK usa "Name". Se usa "Name" y,
# si la API lo rechaza, se reintenta con "Classification".
set -euo pipefail
REGION="${REGION:-us-east-1}"
WG="athena-bench-duck-${REGION}"
MAX_DPU="${DUCKDB_MAX_DPU:-32}"
[[ "${CONFIRM_SPEND:-}" == "yes" ]] || { echo "Ejecuta con CONFIRM_SPEND=yes $0" >&2; exit 2; }

cfg() {
  cat <<JSON
{
  "EngineVersion": { "SelectedEngineVersion": "DuckDB" },
  "PublishCloudWatchMetricsEnabled": false,
  "ManagedQueryResultsConfiguration": { "Enabled": true },
  "EngineConfiguration": {
    "Classifications": [{ "$1": "athena-execution-properties",
      "Properties": { "min-dpu-count": "1", "max-dpu-count": "${MAX_DPU}" } }]
  }
}
JSON
}

aws athena create-work-group --region "$REGION" --name "$WG" \
    --tags Key=project,Value=athena-duckdb-bench --configuration "$(cfg Name)" \
  || aws athena create-work-group --region "$REGION" --name "$WG" \
    --tags Key=project,Value=athena-duckdb-bench --configuration "$(cfg Classification)"

aws athena get-work-group --region "$REGION" --work-group "$WG" \
  --query "WorkGroup.Configuration.EngineVersion.EffectiveEngineVersion" --output text
