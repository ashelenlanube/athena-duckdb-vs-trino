#!/usr/bin/env python3
"""Compares Athena powered by DuckDB (Preview) against Athena engine version 3 (Trino).

Runs the same queries (queries/duckdb/*.sql and queries/trino/*.sql) N times on each
workgroup, waits for Athena to publish DpuConsumedInMillis / DataScannedInBytes,
computes the estimated cost and writes a CSV.

SAFE BY DEFAULT: without --yes-i-accept-charges it only prints the plan and does NOT call AWS.

Prices (us-east-1, AWS Price List 2026-12-01):
  DuckDB: 0.35 USD per DPU-hour, billed per millisecond, 100 ms minimum.
  v3:     5.00 USD per TB scanned, 10 MB minimum, rounded up to the MB.
"""
from __future__ import annotations

import argparse
import csv
import math
import statistics
import sys
import time
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Callable, Optional

DUCKDB_USD_PER_DPU_HOUR = 0.35
TRINO_USD_PER_TB = 5.00
MB = 1024 ** 2
TB = 1024 ** 4
TRINO_MIN_BYTES = 10 * MB
DUCKDB_MIN_MS = 100

TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED"}
ENGINES = ("duckdb", "trino")


# ---------------------------------------------------------------- costs (pure)

def trino_cost_usd(data_scanned_bytes: Optional[int], state: str) -> Optional[float]:
    """v3 On-Demand. Failed queries are not billed (Athena pricing documentation)."""
    if state == "FAILED":
        return 0.0
    if data_scanned_bytes is None:
        return None
    billed = max(TRINO_MIN_BYTES, math.ceil(data_scanned_bytes / MB) * MB)
    return billed / TB * TRINO_USD_PER_TB


def duckdb_cost_usd(dpu_consumed_ms: Optional[float], dpu_count: Optional[float]) -> Optional[float]:
    """DuckDB Preview. DpuConsumedInMillis is read as DPU-milliseconds.

    UNVERIFIED: how the 100 ms minimum applies with several DPU. This uses
    max(DPU-ms, DpuCount * 100 ms); without DpuCount, max(DPU-ms, 100) (Athena pricing documentation).
    Billing of failed or cancelled DuckDB queries is not documented by AWS: the cost is computed anyway.
    """
    if dpu_consumed_ms is None:
        return None
    floor = (dpu_count or 1) * DUCKDB_MIN_MS
    billed_ms = max(float(dpu_consumed_ms), float(floor))
    return billed_ms / 3_600_000 * DUCKDB_USD_PER_DPU_HOUR


# ---------------------------------------------------------------- model

@dataclass
class Run:
    engine: str
    query: str
    run: int
    workgroup: str
    query_execution_id: str = ""
    state: str = ""
    error: str = ""
    client_wall_ms: Optional[int] = None
    engine_execution_ms: Optional[int] = None
    total_execution_ms: Optional[int] = None
    queue_ms: Optional[int] = None
    data_scanned_bytes: Optional[int] = None
    dpu_count: Optional[float] = None
    dpu_consumed_ms: Optional[float] = None
    cost_usd: Optional[float] = None
    cost_note: str = ""
    finished_at: float = field(default=0.0, repr=False)


CSV_FIELDS = [f for f in Run.__dataclass_fields__ if f != "finished_at"]


SUITES = ("base", "large", "all")
LARGE_SCAN_BYTES = 100 * 10 ** 9   # threshold of the AWS claim ("100 GB or more")
DEFAULT_TIMEOUT_S = {"base": 300, "large": 900, "all": 900}


def suite_dirs(queries_dir: Path, suite: str) -> list[Path]:
    """base = queries/ (Q1-Q4, 0.2-28 GB); large = queries/large/ (Q5-Q6, >100 GB)."""
    return {"base": [queries_dir], "large": [queries_dir / "large"],
            "all": [queries_dir, queries_dir / "large"]}[suite]


def load_suite(queries_dir: Path, suite: str, only: Optional[set[str]] = None) -> dict[str, dict[str, str]]:
    out: dict[str, dict[str, str]] = {}
    for d in suite_dirs(queries_dir, suite):
        # In "all", --only may empty one of the two folders: only the final result must be non-empty.
        out.update(load_queries(d, only, allow_empty=True))
    if not out:
        raise SystemExit("No queries to run.")
    return out


def load_queries(queries_dir: Path, only: Optional[set[str]] = None,
                 allow_empty: bool = False) -> dict[str, dict[str, str]]:
    """Returns {name: {"duckdb": sql, "trino": sql}}; requires the pair in both engines."""
    out: dict[str, dict[str, str]] = {}
    duck = {p.stem: p for p in sorted((queries_dir / "duckdb").glob("*.sql"))}
    trino = {p.stem: p for p in sorted((queries_dir / "trino").glob("*.sql"))}
    if set(duck) != set(trino):
        raise SystemExit(f"Queries do not match between engines: {sorted(set(duck) ^ set(trino))}")
    for name in sorted(duck):
        if only and name.split("_")[0] not in only and name not in only:
            continue
        out[name] = {"duckdb": duck[name].read_text().strip(), "trino": trino[name].read_text().strip()}
    if not out and not allow_empty:
        raise SystemExit("No queries to run.")
    return out


# ---------------------------------------------------------------- execution

class Bench:
    def __init__(self, client, workgroups: dict[str, str], database: str, *,
                 query_timeout_s: int = 300, poll_s: float = 2.0, stats_wait_s: int = 240,
                 sleep: Callable[[float], None] = time.sleep, now: Callable[[], float] = time.monotonic,
                 log: Callable[[str], None] = lambda m: print(m, file=sys.stderr)):
        self.c = client
        self.wg = workgroups
        self.db = database
        self.query_timeout_s = query_timeout_s
        self.poll_s = poll_s
        self.stats_wait_s = stats_wait_s
        self.sleep = sleep
        self.now = now
        self.log = log

    def check_workgroups(self) -> None:
        expected = {"duckdb": "DuckDB", "trino": "Athena engine version 3"}
        for engine, name in self.wg.items():
            wg = self.c.get_work_group(WorkGroup=name)["WorkGroup"]
            eff = wg.get("Configuration", {}).get("EngineVersion", {}).get("EffectiveEngineVersion")
            if eff != expected[engine]:
                raise SystemExit(f"Workgroup {name} uses '{eff}', expected '{expected[engine]}'.")

    def execute(self, r: Run, sql: str) -> Run:
        kwargs = dict(QueryString=sql, WorkGroup=r.workgroup,
                      QueryExecutionContext={"Catalog": "AwsDataCatalog", "Database": self.db})
        if r.engine == "trino":
            # No result cache: compare cold runs (Query Result Reuse). DuckDB does not support it.
            kwargs["ResultReuseConfiguration"] = {"ResultReuseByAgeConfiguration": {"Enabled": False}}
        t0 = self.now()
        r.query_execution_id = self.c.start_query_execution(**kwargs)["QueryExecutionId"]
        while True:
            qe = self.c.get_query_execution(QueryExecutionId=r.query_execution_id)["QueryExecution"]
            r.state = qe["Status"]["State"]
            if r.state in TERMINAL:
                r.error = qe["Status"].get("StateChangeReason", "") if r.state != "SUCCEEDED" else ""
                break
            if self.now() - t0 > self.query_timeout_s:
                # Spend guardrail: DuckDB allows up to 60 min per query.
                self.c.stop_query_execution(QueryExecutionId=r.query_execution_id)
                r.state, r.error = "CANCELLED", f"client timeout ({self.query_timeout_s}s)"
                break
            self.sleep(self.poll_s)
        r.client_wall_ms = int((self.now() - t0) * 1000)
        r.finished_at = self.now()
        return r

    def collect_stats(self, r: Run) -> Run:
        """DpuConsumedInMillis takes ~2 min to appear after SUCCEEDED (Athena documentation)."""
        deadline = max(r.finished_at + self.stats_wait_s, self.now() + 20)
        while True:
            qe = self.c.get_query_execution(QueryExecutionId=r.query_execution_id)["QueryExecution"]
            st = qe.get("Statistics", {})
            r.engine_execution_ms = st.get("EngineExecutionTimeInMillis")
            r.total_execution_ms = st.get("TotalExecutionTimeInMillis")
            r.queue_ms = st.get("QueryQueueTimeInMillis")
            r.data_scanned_bytes = st.get("DataScannedInBytes")
            r.dpu_count = st.get("DpuCount")
            r.dpu_consumed_ms = st.get("DpuConsumedInMillis")
            ready = r.dpu_consumed_ms is not None if r.engine == "duckdb" else r.data_scanned_bytes is not None
            if ready or self.now() >= deadline:
                break
            self.sleep(10)
        if r.engine == "duckdb":
            r.cost_usd = duckdb_cost_usd(r.dpu_consumed_ms, r.dpu_count)
            r.cost_note = "estimated: DPU-ms x 0.35/DPU-h"
            if r.state != "SUCCEEDED":
                r.cost_note += "; billing of failed/cancelled queries not documented"
        else:
            r.cost_usd = trino_cost_usd(r.data_scanned_bytes, r.state)
            r.cost_note = "estimated: TB scanned x 5.00 (min 10 MB)"
        if r.cost_usd is None:
            r.cost_note = "metrics not published in time; increase --stats-wait"
        return r

    def run_all(self, queries: dict[str, dict[str, str]], runs: int, warmup: int = 0) -> list[Run]:
        results: list[Run] = []
        for i in range(-warmup, runs):
            for name, sql in queries.items():
                # Alternate the engine order on every round so neither is favored.
                order = ENGINES if i % 2 == 0 else ENGINES[::-1]
                for engine in order:
                    r = Run(engine=engine, query=name, run=i, workgroup=self.wg[engine])
                    self.execute(r, sql[engine])
                    self.log(f"[{engine:6}] {name} run={i} {r.state} {r.client_wall_ms} ms")
                    if i >= 0:
                        results.append(r)
        self.log("Waiting for billing metrics (DuckDB takes ~2 min to publish them)...")
        for r in results:
            self.collect_stats(r)
        return results


# ---------------------------------------------------------------- output

def write_csv(results: list[Run], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        w.writeheader()
        for r in results:
            row = asdict(r)
            row.pop("finished_at")
            w.writerow(row)


def summarize(results: list[Run]) -> str:
    lines = [f"{'query':32} {'engine':7} {'ok/n':>5} {'median ms':>11} {'med GB':>7} {'USD total':>10}"]
    keys = sorted({(r.query, r.engine) for r in results})
    small_large = []
    for q, e in keys:
        rs = [r for r in results if r.query == q and r.engine == e]
        ok = [r for r in rs if r.state == "SUCCEEDED"]
        med = statistics.median([r.engine_execution_ms or r.client_wall_ms for r in ok]) if ok else float("nan")
        scanned = [r.data_scanned_bytes for r in ok if r.data_scanned_bytes is not None]
        gb = statistics.median(scanned) / 10 ** 9 if scanned else float("nan")
        cost = sum(r.cost_usd or 0 for r in rs)
        lines.append(f"{q:32} {e:7} {len(ok):>2}/{len(rs):<2} {med:>11.0f} {gb:>7.1f} {cost:>10.5f}")
        if "_large_" in q and scanned and statistics.median(scanned) < LARGE_SCAN_BYTES:
            small_large.append(f"{q} ({e}: {gb:.1f} GB)")
    lines.append(f"Estimated TOTAL USD (Athena only; S3/Glue extra): {sum(r.cost_usd or 0 for r in results):.4f}")
    if small_large:
        lines.append("WARNING: large suite queries scanned less than 100 GB: " + ", ".join(small_large))
    return "\n".join(lines)


def plan(queries: dict[str, dict[str, str]], runs: int, warmup: int, args) -> str:
    n = len(queries) * (runs + warmup)
    worst_duck = n * int(args.max_dpu) * (args.query_timeout / 3600) * DUCKDB_USD_PER_DPU_HOUR
    worst_trino = n * args.trino_cutoff_bytes / TB * TRINO_USD_PER_TB
    return (
        "PLAN MODE (AWS was not called). To run for real, add --yes-i-accept-charges.\n"
        f"  Region: {args.region} | DB: {args.database} | Suite: {args.suite} | Timeout: {args.query_timeout}s\n"
        f"  Workgroups: duckdb={args.duck_wg} trino={args.trino_wg}\n"
        f"  Queries: {', '.join(queries)}\n"
        f"  Executions: {n} per engine ({runs} measured + {warmup} warm-up)\n"
        f"  Theoretical ceiling (guardrails, NOT an estimate): DuckDB <= {worst_duck:.2f} USD "
        f"({args.max_dpu} DPU x {args.query_timeout}s), v3 <= {worst_trino:.2f} USD (bytes cutoff).\n"
        "  Realistic estimate: see README (large suite: ~130 GB per query, ~0.6 USD per run on v3)."
    )


def make_client(region: str):
    import boto3  # deferred import: plan mode and the tests do not need boto3
    client = boto3.client("athena", region_name=region)
    require_duckdb_aware_sdk(client)
    return client


def require_duckdb_aware_sdk(client) -> None:
    """An old boto3 silently drops DpuConsumedInMillis, so there would never be a DuckDB cost."""
    members = client.meta.service_model.shape_for("QueryExecutionStatistics").members
    if "DpuConsumedInMillis" not in members:
        import botocore
        raise SystemExit(f"botocore {botocore.__version__} does not know DpuConsumedInMillis. "
                         "Upgrade: pip install -U -r bench/requirements.txt")


def main(argv: Optional[list[str]] = None, client_factory=make_client) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--region", default="us-east-1")
    p.add_argument("--duck-wg", default="athena-bench-duck-us-east-1")
    p.add_argument("--trino-wg", default="athena-bench-trino-us-east-1")
    p.add_argument("--database", default="gbif_bench")
    p.add_argument("--queries-dir", type=Path, default=Path(__file__).resolve().parent.parent / "queries")
    p.add_argument("--suite", choices=SUITES, default="base",
                   help="base: Q1-Q4 (0.2-28 GB). large: Q5-Q6 (>100 GB each). all: all six")
    p.add_argument("--only", help="comma-separated list, e.g. q1,q3")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--warmup", type=int, default=0)
    p.add_argument("--query-timeout", type=int, default=None,
                   help="seconds; then StopQueryExecution (default 300 for base, 900 for large/all)")
    p.add_argument("--stats-wait", type=int, default=240, help="maximum seconds to wait for metrics")
    p.add_argument("--max-dpu", default="32", help="only used for the ceiling in plan mode")
    p.add_argument("--trino-cutoff-bytes", type=int, default=214748364800)
    p.add_argument("--out", type=Path, default=Path("results/results.csv"))
    p.add_argument("--yes-i-accept-charges", action="store_true",
                   help="run on AWS. The DuckDB Preview and Athena v3 are billed.")
    args = p.parse_args(argv)

    only = set(args.only.split(",")) if args.only else None
    queries = load_suite(args.queries_dir, args.suite, only)
    if args.query_timeout is None:
        args.query_timeout = DEFAULT_TIMEOUT_S[args.suite]
    if args.runs < 1:
        p.error("--runs must be >= 1")

    if not args.yes_i_accept_charges:
        print(plan(queries, args.runs, args.warmup, args))
        return 0

    bench = Bench(client_factory(args.region), {"duckdb": args.duck_wg, "trino": args.trino_wg},
                  args.database, query_timeout_s=args.query_timeout, stats_wait_s=args.stats_wait)
    bench.check_workgroups()
    results = bench.run_all(queries, args.runs, args.warmup)
    write_csv(results, args.out)
    print(summarize(results))
    print(f"CSV: {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
