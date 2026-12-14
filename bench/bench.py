#!/usr/bin/env python3
"""Compara Athena powered by DuckDB (Preview) contra Athena engine version 3 (Trino).

Ejecuta las mismas consultas (queries/duckdb/*.sql y queries/trino/*.sql) N veces en
cada workgroup, espera a que Athena publique DpuConsumedInMillis / DataScannedInBytes,
calcula el costo estimado y escribe un CSV.

SEGURO POR DEFECTO: sin --yes-i-accept-charges solo imprime el plan y NO llama a AWS.

Precios (us-east-1, AWS Price List 2026-12-01):
  DuckDB: 0.35 USD por DPU-hora, por milisegundo, mínimo 100 ms.
  v3:     5.00 USD por TB escaneado, mínimo 10 MB, redondeo al MB.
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


# ---------------------------------------------------------------- costos (puros)

def trino_cost_usd(data_scanned_bytes: Optional[int], state: str) -> Optional[float]:
    """v3 On-Demand. Las consultas fallidas no se cobran (documentación de precios de Athena)."""
    if state == "FAILED":
        return 0.0
    if data_scanned_bytes is None:
        return None
    billed = max(TRINO_MIN_BYTES, math.ceil(data_scanned_bytes / MB) * MB)
    return billed / TB * TRINO_USD_PER_TB


def duckdb_cost_usd(dpu_consumed_ms: Optional[float], dpu_count: Optional[float]) -> Optional[float]:
    """DuckDB Preview. DpuConsumedInMillis se interpreta como DPU-milisegundos.

    NO VERIFICADO: cómo aplica el mínimo de 100 ms cuando hay varias DPU. Aquí se usa
    max(DPU-ms, DpuCount * 100 ms); si no hay DpuCount, max(DPU-ms, 100) (documentación de precios de Athena).
    El cobro de consultas fallidas o canceladas en DuckDB está [NO ENCONTRADO]: se calcula igual.
    """
    if dpu_consumed_ms is None:
        return None
    floor = (dpu_count or 1) * DUCKDB_MIN_MS
    billed_ms = max(float(dpu_consumed_ms), float(floor))
    return billed_ms / 3_600_000 * DUCKDB_USD_PER_DPU_HOUR


# ---------------------------------------------------------------- modelo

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
LARGE_SCAN_BYTES = 100 * 10 ** 9   # umbral de la afirmación de AWS ("100 GB o más")
DEFAULT_TIMEOUT_S = {"base": 300, "large": 900, "all": 900}


def suite_dirs(queries_dir: Path, suite: str) -> list[Path]:
    """base = queries/ (Q1-Q4, 0.2-28 GB); large = queries/large/ (Q5-Q6, >100 GB)."""
    return {"base": [queries_dir], "large": [queries_dir / "large"],
            "all": [queries_dir, queries_dir / "large"]}[suite]


def load_suite(queries_dir: Path, suite: str, only: Optional[set[str]] = None) -> dict[str, dict[str, str]]:
    out: dict[str, dict[str, str]] = {}
    for d in suite_dirs(queries_dir, suite):
        # En "all", --only puede vaciar una de las dos carpetas: solo se exige algo al final.
        out.update(load_queries(d, only, allow_empty=True))
    if not out:
        raise SystemExit("No hay consultas que ejecutar.")
    return out


def load_queries(queries_dir: Path, only: Optional[set[str]] = None,
                 allow_empty: bool = False) -> dict[str, dict[str, str]]:
    """Devuelve {nombre: {"duckdb": sql, "trino": sql}}; exige el par en ambos motores."""
    out: dict[str, dict[str, str]] = {}
    duck = {p.stem: p for p in sorted((queries_dir / "duckdb").glob("*.sql"))}
    trino = {p.stem: p for p in sorted((queries_dir / "trino").glob("*.sql"))}
    if set(duck) != set(trino):
        raise SystemExit(f"Las consultas no coinciden entre motores: {sorted(set(duck) ^ set(trino))}")
    for name in sorted(duck):
        if only and name.split("_")[0] not in only and name not in only:
            continue
        out[name] = {"duckdb": duck[name].read_text().strip(), "trino": trino[name].read_text().strip()}
    if not out and not allow_empty:
        raise SystemExit("No hay consultas que ejecutar.")
    return out


# ---------------------------------------------------------------- ejecución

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
                raise SystemExit(f"El workgroup {name} usa '{eff}', se esperaba '{expected[engine]}'.")

    def execute(self, r: Run, sql: str) -> Run:
        kwargs = dict(QueryString=sql, WorkGroup=r.workgroup,
                      QueryExecutionContext={"Catalog": "AwsDataCatalog", "Database": self.db})
        if r.engine == "trino":
            # Sin caché de resultados: comparar corridas frías (Query Result Reuse). DuckDB no lo soporta.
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
                # Guardrail de gasto: DuckDB permite hasta 60 min por consulta.
                self.c.stop_query_execution(QueryExecutionId=r.query_execution_id)
                r.state, r.error = "CANCELLED", f"timeout de cliente ({self.query_timeout_s}s)"
                break
            self.sleep(self.poll_s)
        r.client_wall_ms = int((self.now() - t0) * 1000)
        r.finished_at = self.now()
        return r

    def collect_stats(self, r: Run) -> Run:
        """DpuConsumedInMillis tarda ~2 min en aparecer tras SUCCEEDED (documentación de Athena)."""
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
            r.cost_note = "estimado: DPU-ms x 0.35/DPU-h"
            if r.state != "SUCCEEDED":
                r.cost_note += "; cobro de fallidas/canceladas NO ENCONTRADO"
        else:
            r.cost_usd = trino_cost_usd(r.data_scanned_bytes, r.state)
            r.cost_note = "estimado: TB escaneado x 5.00 (min 10 MB)"
        if r.cost_usd is None:
            r.cost_note = "métricas no publicadas a tiempo; sube --stats-wait"
        return r

    def run_all(self, queries: dict[str, dict[str, str]], runs: int, warmup: int = 0) -> list[Run]:
        results: list[Run] = []
        for i in range(-warmup, runs):
            for name, sql in queries.items():
                # Alterna el orden de motores en cada vuelta para no favorecer a ninguno.
                order = ENGINES if i % 2 == 0 else ENGINES[::-1]
                for engine in order:
                    r = Run(engine=engine, query=name, run=i, workgroup=self.wg[engine])
                    self.execute(r, sql[engine])
                    self.log(f"[{engine:6}] {name} run={i} {r.state} {r.client_wall_ms} ms")
                    if i >= 0:
                        results.append(r)
        self.log("Esperando métricas de facturación (DuckDB tarda ~2 min en publicarlas)...")
        for r in results:
            self.collect_stats(r)
        return results


# ---------------------------------------------------------------- salida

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
    lines = [f"{'consulta':32} {'motor':7} {'ok/n':>5} {'mediana ms':>11} {'GB med':>7} {'USD total':>10}"]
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
    lines.append(f"TOTAL estimado USD (solo Athena; S3/Glue aparte): {sum(r.cost_usd or 0 for r in results):.4f}")
    if small_large:
        lines.append("AVISO: consultas de la suite large por debajo de 100 GB escaneados: " + ", ".join(small_large))
    return "\n".join(lines)


def plan(queries: dict[str, dict[str, str]], runs: int, warmup: int, args) -> str:
    n = len(queries) * (runs + warmup)
    worst_duck = n * int(args.max_dpu) * (args.query_timeout / 3600) * DUCKDB_USD_PER_DPU_HOUR
    worst_trino = n * args.trino_cutoff_bytes / TB * TRINO_USD_PER_TB
    return (
        "MODO PLAN (no se llamó a AWS). Para ejecutar de verdad añade --yes-i-accept-charges.\n"
        f"  Región: {args.region} | DB: {args.database} | Suite: {args.suite} | Timeout: {args.query_timeout}s\n"
        f"  Workgroups: duckdb={args.duck_wg} trino={args.trino_wg}\n"
        f"  Consultas: {', '.join(queries)}\n"
        f"  Ejecuciones: {n} por motor ({runs} medidas + {warmup} de calentamiento)\n"
        f"  Tope teórico (guardrails, NO estimación): DuckDB <= {worst_duck:.2f} USD "
        f"({args.max_dpu} DPU x {args.query_timeout}s), v3 <= {worst_trino:.2f} USD (corte por bytes).\n"
        "  Estimación realista: ver README (suite large: ~130 GB por consulta, ~0.6 USD por corrida en v3)."
    )


def make_client(region: str):
    import boto3  # import diferido: el modo plan y los tests no necesitan boto3
    client = boto3.client("athena", region_name=region)
    require_duckdb_aware_sdk(client)
    return client


def require_duckdb_aware_sdk(client) -> None:
    """Un boto3 antiguo descarta en silencio DpuConsumedInMillis y nunca habría costo DuckDB."""
    members = client.meta.service_model.shape_for("QueryExecutionStatistics").members
    if "DpuConsumedInMillis" not in members:
        import botocore
        raise SystemExit(f"botocore {botocore.__version__} no conoce DpuConsumedInMillis. "
                         "Actualiza: pip install -U -r bench/requirements.txt")


def main(argv: Optional[list[str]] = None, client_factory=make_client) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--region", default="us-east-1")
    p.add_argument("--duck-wg", default="athena-bench-duck-us-east-1")
    p.add_argument("--trino-wg", default="athena-bench-trino-us-east-1")
    p.add_argument("--database", default="gbif_bench")
    p.add_argument("--queries-dir", type=Path, default=Path(__file__).resolve().parent.parent / "queries")
    p.add_argument("--suite", choices=SUITES, default="base",
                   help="base: Q1-Q4 (0.2-28 GB). large: Q5-Q6 (>100 GB cada una). all: las seis")
    p.add_argument("--only", help="lista separada por comas, p. ej. q1,q3")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--warmup", type=int, default=0)
    p.add_argument("--query-timeout", type=int, default=None,
                   help="segundos; luego StopQueryExecution (por defecto 300 en base, 900 en large/all)")
    p.add_argument("--stats-wait", type=int, default=240, help="segundos máximos esperando métricas")
    p.add_argument("--max-dpu", default="32", help="solo para el cálculo del tope en modo plan")
    p.add_argument("--trino-cutoff-bytes", type=int, default=214748364800)
    p.add_argument("--out", type=Path, default=Path("results/results.csv"))
    p.add_argument("--yes-i-accept-charges", action="store_true",
                   help="ejecuta en AWS. La Preview de DuckDB y Athena v3 se cobran.")
    args = p.parse_args(argv)

    only = set(args.only.split(",")) if args.only else None
    queries = load_suite(args.queries_dir, args.suite, only)
    if args.query_timeout is None:
        args.query_timeout = DEFAULT_TIMEOUT_S[args.suite]
    if args.runs < 1:
        p.error("--runs debe ser >= 1")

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
