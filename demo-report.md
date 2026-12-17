# demo-report.md — Validation evidence

Two levels of evidence:

1. **AWS validation (December 2026):** the template was deployed to `us-east-1` with CloudFormation without errors, and both suites ran on both engines.
2. **Local validation (2026-12-05):** syntax, lint, and tests with a mocked client and `Stubber`, before the first deployment.

## AWS validation (December 2026)

Confirmed on a real deployment in `us-east-1`:
- **CloudFormation creates the DuckDB workgroup** with `SelectedEngineVersion: DuckDB` and the `athena-execution-properties` classification using the `Name` key. The CLI fallback (`scripts/create-duckdb-workgroup-cli.sh`) was not needed.
- **The GBIF schema and the `2026-11-01` snapshot** match the Glue table (checked against the Parquet footer on 2026-12-13; `gbifid` is `string`, not `bigint`).
- **The Hive table in Glue enables several DuckDB workers:** queries used 32 DPU with `max-dpu-count` 32, 60 DPU with 60, and up to 120 DPU with 124.
- **The array columns in the GBIF Parquet do not limit scaling:** the table only declares scalar columns, so they are never read.
- **`DpuConsumedInMillis` and `DpuCount` are published** and `bench.py` collects them.
- **Base suite (Q1–Q4) and large suite (Q5–Q6)** completed on both engines.
- **The `bench.py` cost estimates match the bill** (Cost Explorer): v3 matched exactly on both dates. DuckDB matched exactly for the large suite and came out 5% above the estimate for the base suite. The base suite estimate must be multiplied by 4/3, because the warm-up run is billed but not recorded. Total Athena cost: about 17.36 USD.

Not confirmed by the deployment:
- **`BenchRunnerPolicy`:** the runs used an IAM user with `AdministratorAccess` (checked in CloudTrail). The stack created the policy, but it was never attached to anyone, so it is untested.

Results are not included in the repository.

## Local validation (2026-12-05)

### Commands run and exact result

```
$ python3 -m py_compile bench/bench.py tests/test_bench.py
exit=0
$ cfn-lint --regions us-east-1 -- template.yaml   (cfn-lint 1.61.0)
exit=0
$ python -m unittest discover -s tests   (boto3 1.44.19)
Ran 21 tests in 0.028s
OK
$ python3 -m unittest discover -s tests   (system boto3 1.34.46)
Ran 21 tests in 0.021s
OK (skipped=1)
$ shellcheck scripts/*.sh   (ShellCheck 0.12.0 via npx)
exit=0
$ bash -n scripts/*.sh
exit=0
$ which aws
(not installed: AWS could not be called from the CLI on this machine)
```

The suite has since grown to 26 tests with the large suite.

Additional checks:
- `python3 bench/bench.py` (without `--yes-i-accept-charges`): prints the plan and exits with 0 without creating an AWS client. A test guarantees this (`test_plan_mode_never_creates_client`).
- `./scripts/deploy.sh` and `./scripts/create-duckdb-workgroup-cli.sh` without `CONFIRM_SPEND=yes`: exit with code 2 without calling AWS.
- CLI script JSON validated against `CreateWorkGroup` in the boto3 1.44.19 model: valid with the `"Name"` key. With `"Classification"` (the published CLI example) it fails with: `Unknown parameter in Configuration.EngineConfiguration.Classifications[0]: "Classification", must be one of: Name, Properties`.

### What the tests cover
- **Costs:** the two official examples from the pricing page (4 DPU × 2 s = 0.0007778 USD and 0.25 DPU × 1 s = 0.0000243 USD), the 10 MB minimum and rounding up to the MB on v3, and that failed v3 queries cost 0.
- **Queries:** one pair per engine, the right dialect in Q2 and Q4, no `;` or `read_parquet`, and all of them use the Glue table.
- **Full flow:** waiting for `DpuConsumedInMillis`, alternating engine order, Result Reuse disabled only on v3, warm-up runs not recorded, timeout with `StopQueryExecution`, metrics that never arrive, the wrong engine on a workgroup, and the CSV with its summary.
- **Stubber:** requests and responses validated against the official Athena API model (needs boto3 1.44.19 or later; skipped with 1.34.46).
- **SDK version:** with an old boto3, the script stops before running anything.

### Fixes that came out of local validation
1. cfn-lint flagged `athena:GetQueryResultStream` as an unknown action (W3037). The demo does not use it, so it was removed from the policy.
2. A test caught a `;` inside a comment in Q3. The comment was changed.
3. boto3 1.34.46 does not know `DpuCount` or `DpuConsumedInMillis` and would silently drop them. `require_duckdb_aware_sdk()` and `boto3>=1.44.19` in requirements were added.

## Still unverified
- That `BenchRunnerPolicy` is enough to run `bench.py`.
- How the 100 ms minimum applies with several DPU.
- Billing of failed or cancelled DuckDB queries.
