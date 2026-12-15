#!/usr/bin/env bash
# Optional CLI fallback for the DuckDB workgroup (deploy with CREATE_DUCKDB_WG=false).
# The CloudFormation template creates it without errors, so this is normally not needed.
# Based on the CLI example in the AWS documentation. Requires CONFIRM_SPEND=yes.
# NOTE: the docs use the key "Classification"; the SDK model uses "Name". "Name" is tried
# first and, if the API rejects it, the call is retried with "Classification".
set -euo pipefail
REGION="${REGION:-us-east-1}"
WG="athena-bench-duck-${REGION}"
MAX_DPU="${DUCKDB_MAX_DPU:-32}"
[[ "${CONFIRM_SPEND:-}" == "yes" ]] || { echo "Run with CONFIRM_SPEND=yes $0" >&2; exit 2; }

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
