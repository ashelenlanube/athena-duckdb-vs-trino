# athena-duckdb-vs-trino

**Amazon Athena powered by DuckDB vs Athena engine version 3 (Trino)**

Compares the time and cost of the **same queries** on both Amazon Athena engines,
over the public **GBIF Species Occurrences** dataset (AWS Open Data, Parquet, `us-east-1`).

> **Status:** validated on AWS. The template was deployed to `us-east-1` with CloudFormation
> without errors, and both suites ran on both engines (December 2026). See `demo-report.md`.
> Results are not included: run the benchmark to get your own.
> The cost tables in this README are **estimates, not measurements**.
> Technical facts checked against the official AWS documentation on 2026-12-05.

## ⚠️ Before you start

- **The DuckDB Preview is billed:** 0.35 USD per DPU-hour, per millisecond, with a 100 ms minimum. Athena v3 charges 5 USD per TB scanned, with a 10 MB minimum.
- **Only 5 Regions:** `us-east-1`, `us-east-2`, `us-west-2`, `eu-west-1` and `ap-northeast-1`. This demo only works in `us-east-1`, because the GBIF bucket lives there and DuckDB does not read S3 across Regions. The template enforces this with a rule.
- **`read_parquet('s3://...')` uses a single worker** (4 DPU at most). That is why the demo registers a **Hive table in Glue** and queries it by name: this lets DuckDB Scales spread the work across several workers.
- **`BytesScannedCutoffPerQuery` does not stop DuckDB.** The DuckDB guardrail is `max-dpu-count` (32 by default) plus the script timeout (300 s), which cancels the query.
- **Do not use Lake Formation** on the table location: DuckDB does not support it.
- **This is a Preview.** AWS recommends not using it in production until general availability (GA).

## Architecture

```
                ┌────────── your machine ───────────┐
                │ bench/bench.py (boto3)            │
                └──────┬───────────────────┬────────┘
     StartQueryExecution│                   │StartQueryExecution
                        ▼                   ▼
   ┌────────────────────────────┐ ┌─────────────────────────────┐
   │ WG athena-bench-duck-…     │ │ WG athena-bench-trino-…     │
   │ Engine: DuckDB             │ │ Engine: Athena engine v3    │
   │ max-dpu-count = 32         │ │ BytesScannedCutoff = 200GiB │
   │ managed query results      │ │ results → S3 (expire 1d)    │
   └──────────────┬─────────────┘ └──────────────┬──────────────┘
                  └──────────┬───────────────────┘
                             ▼
             Glue Data Catalog: gbif_bench.occurrence (Hive/Parquet)
                             ▼
     s3://gbif-open-data-us-east-1/occurrence/<snapshot>/occurrence.parquet/
```

## Contents

| Path | What it is |
|---|---|
| `template.yaml` | CloudFormation: v3 results bucket, Glue database and table, two workgroups and an IAM policy meant to be minimal (not attached to anyone, untested) |
| `queries/duckdb/`, `queries/trino/` | The 4 base queries, in each engine's dialect |
| `queries/large/` | Suite of queries over 100 GB (Q5, Q6) with the same layout |
| `queries/dialect-pitfalls.sql` | Silent differences between the engines (`5/2`, `regexp_replace`, `concat`…). Not part of the benchmark |
| `bench/bench.py` | Runs the queries, waits for billing metrics, computes the cost and writes a CSV |
| `tests/test_bench.py` | Offline tests: mocked client and `Stubber` validation against the Athena API model |
| `scripts/precheck.sh` | Read-only checks before deploying |
| `scripts/deploy.sh` | Deployment. Requires `CONFIRM_SPEND=yes` |
| `scripts/create-duckdb-workgroup-cli.sh` | Optional CLI fallback for the DuckDB workgroup. Not needed with CloudFormation |
| `scripts/teardown.sh` | Deletes everything the demo creates |
| `sample-output/results.sample.csv` | **Fake data**: only shows the CSV format |
| `demo-report.md` | Validation evidence: what was confirmed on AWS and what was tested locally |

### The queries

| # | What it measures | Dialect difference |
|---|---|---|
| Q1 | `COUNT(*)` grouped by kingdom | None |
| Q2 | Distinct species (approximate) per year | `approx_count_distinct` (DuckDB) / `approx_distinct` (Trino) |
| Q3 | Filter, aggregation and top 20 countries | None. The division uses `CAST(... AS DOUBLE)` so both engines return the same value |
| Q4 | Approximate median per family | `approx_quantile` (DuckDB) / `approx_percentile` (Trino) |

### Large suite: queries over 100 GB (`queries/large/`)

Q1–Q4 scan between 0.2 and 28 GB, below the "100 GB or more" where AWS says DuckDB is
up to 2x faster and 50% cheaper. The `large` suite tests that claim at scale.

Per-column sizes are **estimated** from the Parquet footers of 40 randomly chosen files
in the `2026-11-01` snapshot (272 GB, 10,346 files, ~3.7 billion rows). The estimates for Q2 and Q3
match what was measured (±10%).

| # | What it measures | Heavy columns | Estimated scan |
|---|---|---|---|
| Q5 | Per-dataset profile: approximate distinct `occurrenceid`, `catalognumber` and `locality` | occurrenceid, catalognumber, locality, lat/lon | ~133 GB |
| Q6 | High-cardinality aggregation: 1-degree cell × `scientificname`, top 100 | occurrenceid, locality, lat/lon, scientificname | ~127 GB |

```bash
python bench/bench.py --suite large --runs 3                                  # plan, free
python bench/bench.py --suite large --runs 3 --yes-i-accept-charges --out results/results-large.csv
```

- **You must redeploy** (`deploy.sh`) so the Glue table gets the new columns. Only the table is updated.
- The default timeout rises to 900 s for `large` and `all`. Both queries fit under the v3 200 GiB cutoff.
- The summary includes scanned GB (median) and warns if any `large` query scans less than 100 GB.
- **Estimated cost (NOT measured):** v3 ≈ 0.6 USD per query, about 3.6 USD for 3 runs. DuckDB, extrapolating from the measured Q3 (28 GB ≈ 0.04 USD), ≈ 0.2 USD per query, about 1.2 USD for 3 runs.
- `--suite all` runs all six queries.

## Requirements

- An AWS account with permissions for CloudFormation, Athena, Glue, S3 and IAM (to create the policy and the `AWSServiceRoleForAmazonAthena` service-linked role).
- AWS CLI and SDK released **on or after December 1, 2026**.
- Python 3.10 or later and `pip install -r bench/requirements.txt` (boto3 1.44.19 or later). With an older boto3, Athena silently drops `DpuConsumedInMillis`. The script detects this and stops.

## Steps

```bash
git clone https://github.com/ashelenlanube/athena-duckdb-vs-trino.git
cd athena-duckdb-vs-trino
export REGION=us-east-1

# 0. Local tests (free, no AWS)
python -m unittest discover -s tests -v

# 1. Read-only checks: engine available, GBIF snapshot, SLR, boto3
GBIF_SNAPSHOT=2026-11-01 ./scripts/precheck.sh

# 2. Deploy (creates resources; the queries are what cost money)
CONFIRM_SPEND=yes GBIF_SNAPSHOT=2026-11-01 ./scripts/deploy.sh
#   Optional: create the DuckDB workgroup with the CLI instead of CloudFormation:
#   CONFIRM_SPEND=yes CREATE_DUCKDB_WG=false ./scripts/deploy.sh
#   CONFIRM_SPEND=yes ./scripts/create-duckdb-workgroup-cli.sh

# 3. Show the plan (does not call AWS)
python bench/bench.py --runs 3

# 4. Run for real (billed)
python bench/bench.py --runs 3 --warmup 1 --yes-i-accept-charges --out results/results.csv

# 5. Clean up
./scripts/teardown.sh
```

About step 4:
- **Engine order alternates on every round**, so neither engine benefits from the S3 cache.
- **Query Result Reuse is disabled on v3** for every query: runs are always cold.
- **Billing metrics are read at the end.** `DpuConsumedInMillis` takes about 2 minutes to appear, so the script waits up to `--stats-wait` (240 s) per query.
- The validated runs used administrator credentials. The `BenchRunnerPolicyArn` output is a policy written to be the minimum needed for `bench.py`, but nobody has run the benchmark with only that policy. If you try it, expect possible `AccessDenied` errors and adjust it.

## Estimated cost of a full run (NOT measured)

Assumptions, none measured: 4 queries × 3 runs = 12 executions per engine (plus 4 warm-up runs with `--warmup 1`), and each query reads only the few columns it uses, between 5 and 40 GB of Parquet.

| Item | Calculation | Estimate |
|---|---|---|
| Athena v3 | 12 × (5–40 GB) × 5 USD/TB | **≈ 0.29 – 2.34 USD** |
| Athena DuckDB | 12 × (4–32 DPU × 5–30 s) × 0.35 USD/DPU-h | **≈ 0.02 – 1.12 USD** |
| Glue (catalog requests), S3 (v3 results, expire after 1 day) | Few requests | < 0.05 USD |
| CloudWatch | Metrics disabled on both workgroups | 0 |
| **Estimated total** | | **≈ 0.35 – 3.50 USD** |

**Actual cost of this run** (base suite, 3 runs plus 1 warm-up, 2026-12-12): about 1.39 USD in Athena, within the estimated range.

**Guardrail ceiling** (a worst case, not an estimate): v3 ≤ 12 × 200 GiB × 5 USD/TB ≈ 11.72 USD, and DuckDB ≤ 12 × 32 DPU × 300 s ≈ 11.20 USD. `python bench/bench.py` computes it in plan mode.

Unconfirmed points:
- **Billing of failed or cancelled DuckDB queries:** AWS does not document it. The script computes the cost anyway and notes it in `cost_note`.
- **100 ms minimum with several DPU:** it is unclear how it applies. The script uses `max(DPU-ms, DpuCount × 100 ms)`.
- **The "up to 2x faster and 50% cheaper on queries of 100 GB or more" figure** is an AWS claim with no published benchmark. This demo does **not** reproduce it: it uses a different dataset, different queries and a different scale.

## Cleanup

`./scripts/teardown.sh` does the following:
1. Empties the v3 results bucket.
2. Deletes the stack: workgroups (`RecursiveDeleteOption: true`), Glue database and table, bucket and policy.
3. Deletes the DuckDB workgroup if you created it with the CLI.

After teardown:
- **The public GBIF bucket is not touched.**
- **Two things remain, at no cost:** the `AWSServiceRoleForAmazonAthena` service-linked role and the DuckDB managed query results, which Athena deletes on its own after 24 hours.

To check that nothing is left:
```bash
aws cloudformation describe-stacks --stack-name athena-duckdb-bench --region us-east-1   # should fail: the stack does not exist
aws athena list-work-groups --region us-east-1 --query "WorkGroups[?starts_with(Name,'athena-bench')]"   # should return []
```

## Validated on AWS

Confirmed on a real deployment in `us-east-1` (December 2026). Details in `demo-report.md`.

1. **DuckDB workgroup in CloudFormation:** the template creates it with `SelectedEngineVersion: DuckDB` and the `athena-execution-properties` classification, without errors.
2. **Classification key:** the CLI example in the announcement uses `"Classification"`, but the boto3 1.44.19 model rejects it and requires `"Name"`. The template uses `Name` and it works.
3. **GBIF schema:** checked on 2026-12-13 against the Parquet footer of the `2026-11-01` snapshot. `gbifid` is `string` in the Parquet, not `bigint`.
4. **Multiple DuckDB workers:** with the Glue table, queries used 32, 60 and up to 120 DPU depending on `max-dpu-count`. The table only declares scalar columns, so the array columns in the GBIF Parquet are never read.
5. **Billed cost:** reconciled with Cost Explorer. Round 1 (base suite, `--warmup 1`, 2026-12-12) billed 0.48 USD in DPU-hours and 0.90 USD in TB scanned. The v3 figure matches the `bench.py` estimate × 4/3 (the warm-up run is billed but not recorded), and DuckDB comes out 5% above it. Rounds 2–4 (large suite at 32, 60 and 124 DPU, no warm-up, 2026-12-14) billed 4.60 and 11.37 USD, which match the sum of the three rounds' estimates. Total Athena cost: about 17.36 USD.

## Still unverified

1. **100 ms minimum with several DPU:** how AWS applies it. `bench.py` uses `max(DPU-ms, DpuCount × 100 ms)`.
2. **Billing of failed or cancelled DuckDB queries:** AWS does not document it.
3. **`BenchRunnerPolicy`:** the benchmark has not been run with only this policy. The validated runs used administrator credentials.
4. **`athena:GetQueryResultStream` permission:** cfn-lint does not recognize it yet. The demo does not need it and it is not in the policy.

## License

The code and documentation in this repository are released under the [MIT License](LICENSE).

The license does not cover the GBIF data. This repository does not include any GBIF data: the queries read it from the public AWS Open Data bucket. Each GBIF dataset carries its own license (CC0, CC BY or CC BY-NC), and GBIF asks you to cite the data if you publish results based on it. See the [GBIF terms of use](https://www.gbif.org/terms) and [citation guidelines](https://www.gbif.org/citation-guidelines).
