"""Offline tests for bench/bench.py. None of them call AWS.

python -m unittest discover -s tests -v
The Stubber test needs boto3/botocore installed (it validates the calls against the
official Athena API model); it is skipped if they are missing.
"""
import csv
import io
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "bench"))
import bench  # noqa: E402

QUERIES = ROOT / "queries"


class Clock:
    def __init__(self):
        self.t = 0.0

    def now(self):
        return self.t

    def sleep(self, s):
        self.t += s


class FakeAthena:
    """Fake Athena: queries take `polls` polls and DuckDB publishes DPU late."""

    def __init__(self, polls=2, dpu_ms_delay=1, hang=False, fail=None):
        self.polls, self.dpu_ms_delay, self.hang, self.fail = polls, dpu_ms_delay, hang, fail or set()
        self.q, self.calls, self.n = {}, [], 0

    def get_work_group(self, WorkGroup):
        eff = "DuckDB" if "duck" in WorkGroup else "Athena engine version 3"
        return {"WorkGroup": {"Configuration": {"EngineVersion": {"EffectiveEngineVersion": eff}}}}

    def start_query_execution(self, **kw):
        self.calls.append(("start", kw))
        self.n += 1
        qid = f"q{self.n}"
        self.q[qid] = {"wg": kw["WorkGroup"], "gets": 0, "sql": kw["QueryString"]}
        return {"QueryExecutionId": qid}

    def stop_query_execution(self, QueryExecutionId):
        self.calls.append(("stop", QueryExecutionId))
        self.q[QueryExecutionId]["stopped"] = True
        return {}

    def get_query_execution(self, QueryExecutionId):
        q = self.q[QueryExecutionId]
        q["gets"] += 1
        duck = "duck" in q["wg"]
        if q.get("stopped"):
            state = "CANCELLED"
        elif self.hang or q["gets"] <= self.polls:
            state = "RUNNING"
        else:
            state = "FAILED" if any(f in q["sql"] for f in self.fail) else "SUCCEEDED"
        stats = {"EngineExecutionTimeInMillis": 1500, "TotalExecutionTimeInMillis": 1800,
                 "QueryQueueTimeInMillis": 50, "DataScannedInBytes": 50 * 1024 ** 3}
        if duck and q["gets"] > self.polls + 1 + self.dpu_ms_delay:
            stats.update(DpuCount=4.0, DpuConsumedInMillis=8000.0)
        return {"QueryExecution": {"Status": {"State": state, "StateChangeReason": "boom"},
                                   "Statistics": stats}}


def make(fake, **kw):
    clk = Clock()
    b = bench.Bench(fake, {"duckdb": "athena-bench-duck-us-east-1", "trino": "athena-bench-trino-us-east-1"},
                    "gbif_bench", sleep=clk.sleep, now=clk.now, log=lambda m: None, **kw)
    return b, clk


class CostTests(unittest.TestCase):
    def test_trino_minimum_10mb(self):
        self.assertAlmostEqual(bench.trino_cost_usd(1, "SUCCEEDED"), 10 * 1024 ** 2 / 1024 ** 4 * 5)

    def test_trino_rounds_up_to_mb(self):
        self.assertAlmostEqual(bench.trino_cost_usd(20 * 1024 ** 2 + 1, "SUCCEEDED"), 21 * 1024 ** 2 / 1024 ** 4 * 5)

    def test_trino_one_tb(self):
        self.assertAlmostEqual(bench.trino_cost_usd(1024 ** 4, "SUCCEEDED"), 5.0)

    def test_trino_failed_is_free(self):
        self.assertEqual(bench.trino_cost_usd(10 ** 12, "FAILED"), 0.0)

    def test_duckdb_pricing_page_example(self):
        # Official pricing example: 4 DPU x 2 s = 8000 DPU-ms -> 0.0007778 USD
        self.assertAlmostEqual(bench.duckdb_cost_usd(8000, 4), 0.0007778, places=7)

    def test_duckdb_small_lookup_example(self):
        # 0.25 DPU x 1 s = 250 DPU-ms -> 0.0000243 USD
        self.assertAlmostEqual(bench.duckdb_cost_usd(250, 0.25), 0.0000243, places=7)

    def test_duckdb_minimum_100ms(self):
        self.assertAlmostEqual(bench.duckdb_cost_usd(10, None), 100 / 3_600_000 * 0.35)

    def test_missing_metrics(self):
        self.assertIsNone(bench.duckdb_cost_usd(None, None))
        self.assertIsNone(bench.trino_cost_usd(None, "SUCCEEDED"))


class QueryFileTests(unittest.TestCase):
    def test_pairs_and_dialects(self):
        qs = bench.load_queries(QUERIES)
        self.assertEqual(len(qs), 4)
        q2, q4 = qs["q2_species_per_year"], qs["q4_median_individualcount"]
        self.assertIn("approx_count_distinct", q2["duckdb"])
        self.assertIn("approx_distinct(", q2["trino"])
        self.assertIn("approx_quantile", q4["duckdb"])
        self.assertIn("approx_percentile", q4["trino"])
        for pair in qs.values():
            for sql in pair.values():
                self.assertNotIn(";", sql, "Athena: a single statement and no ';'")
                self.assertNotIn("read_parquet", sql, "read_parquet limits DuckDB to 1 worker")
                self.assertIn("gbif_bench.occurrence", sql)

    def test_only_filter(self):
        self.assertEqual(list(bench.load_queries(QUERIES, {"q3"})), ["q3_top_countries"])


class LargeSuiteTests(unittest.TestCase):
    def test_large_pairs_and_dialects(self):
        qs = bench.load_suite(QUERIES, "large")
        self.assertEqual(sorted(qs), ["q5_large_dataset_profile", "q6_large_grid_taxa"])
        for pair in qs.values():
            self.assertIn("approx_count_distinct(", pair["duckdb"])
            self.assertNotIn("approx_count_distinct(", pair["trino"])
            self.assertIn("approx_distinct(", pair["trino"])
            for sql in pair.values():
                self.assertNotIn(";", sql)
                self.assertNotIn("read_parquet", sql)
                self.assertIn("gbif_bench.occurrence", sql)
                self.assertIn("occurrenceid", sql, "the heaviest column (~54 GB) pushes the scan above 100 GB")

    def test_large_columns_declared_in_glue_table(self):
        template = (ROOT / "template.yaml").read_text()
        for col in ("datasetkey", "occurrenceid", "catalognumber", "scientificname", "locality"):
            self.assertIn(f"{{ Name: {col}, Type: string }}", template)

    def test_suites(self):
        self.assertEqual(len(bench.load_suite(QUERIES, "base")), 4)
        self.assertEqual(len(bench.load_suite(QUERIES, "all")), 6)
        self.assertEqual(list(bench.load_suite(QUERIES, "all", {"q5"})), ["q5_large_dataset_profile"])
        with self.assertRaises(SystemExit):
            bench.load_suite(QUERIES, "large", {"q1"})

    def test_large_default_timeout_in_plan(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            bench.main(["--suite", "large"], client_factory=lambda r: None)
        self.assertIn("Suite: large | Timeout: 900s", buf.getvalue())

    def test_summary_warns_when_large_query_scans_under_100gb(self):
        b, _ = make(FakeAthena())  # FakeAthena reports 50 GiB scanned
        res = b.run_all(bench.load_suite(QUERIES, "large", {"q5"}), runs=1)
        self.assertIn("WARNING", bench.summarize(res))
        for r in res:
            r.data_scanned_bytes = 130 * 10 ** 9
        self.assertNotIn("WARNING", bench.summarize(res))


class BenchFlowTests(unittest.TestCase):
    def test_full_run(self):
        fake = FakeAthena()
        b, _ = make(fake)
        b.check_workgroups()
        res = b.run_all(bench.load_queries(QUERIES), runs=2)
        self.assertEqual(len(res), 4 * 2 * 2)
        self.assertTrue(all(r.state == "SUCCEEDED" for r in res))
        duck = [r for r in res if r.engine == "duckdb"]
        trino = [r for r in res if r.engine == "trino"]
        self.assertTrue(all(r.dpu_consumed_ms == 8000.0 for r in duck), "waited for DpuConsumedInMillis")
        self.assertTrue(all(abs(r.cost_usd - 0.0007778) < 1e-6 for r in duck))
        self.assertTrue(all(abs(r.cost_usd - 50 / 1024 * 5) < 1e-9 for r in trino))
        starts = [kw for op, kw in fake.calls if op == "start"]
        for kw in starts:
            reuse = "ResultReuseConfiguration" in kw
            self.assertEqual(reuse, "trino" in kw["WorkGroup"], "reuse disabled only and always on v3")
            self.assertEqual(kw["QueryExecutionContext"]["Database"], "gbif_bench")
        # engine order alternates between rounds
        self.assertIn("duck", starts[0]["WorkGroup"])
        self.assertIn("trino", starts[8]["WorkGroup"])

    def test_warmup_not_recorded(self):
        b, _ = make(FakeAthena())
        res = b.run_all(bench.load_queries(QUERIES, {"q1"}), runs=1, warmup=1)
        self.assertEqual(len(res), 2)
        self.assertTrue(all(r.run == 0 for r in res))

    def test_timeout_stops_query(self):
        fake = FakeAthena(hang=True)
        b, _ = make(fake, query_timeout_s=10, poll_s=2)
        r = b.execute(bench.Run("duckdb", "q1", 0, "athena-bench-duck-us-east-1"), "SELECT 1")
        self.assertEqual(r.state, "CANCELLED")
        self.assertIn(("stop", r.query_execution_id), fake.calls)

    def test_failed_trino_costs_zero(self):
        fake = FakeAthena(fail={"approx_distinct("})
        b, _ = make(fake)
        res = b.run_all(bench.load_queries(QUERIES, {"q2"}), runs=1)
        t = next(r for r in res if r.engine == "trino")
        self.assertEqual((t.state, t.cost_usd, t.error), ("FAILED", 0.0, "boom"))

    def test_metrics_never_arrive(self):
        fake = FakeAthena(dpu_ms_delay=10 ** 6)
        b, _ = make(fake, stats_wait_s=30)
        res = b.run_all(bench.load_queries(QUERIES, {"q1"}), runs=1)
        d = next(r for r in res if r.engine == "duckdb")
        self.assertIsNone(d.cost_usd)
        self.assertIn("--stats-wait", d.cost_note)

    def test_wrong_engine_aborts(self):
        b, _ = make(FakeAthena())
        b.wg["duckdb"] = "athena-bench-trino-us-east-1"
        with self.assertRaises(SystemExit):
            b.check_workgroups()

    def test_csv_and_summary(self):
        b, _ = make(FakeAthena())
        res = b.run_all(bench.load_queries(QUERIES, {"q1"}), runs=1)
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "r.csv"
            bench.write_csv(res, p)
            rows = list(csv.DictReader(p.open()))
        self.assertEqual(len(rows), 2)
        self.assertEqual(set(rows[0]), set(bench.CSV_FIELDS))
        self.assertIn("Estimated TOTAL USD", bench.summarize(res))


class SafeDefaultTests(unittest.TestCase):
    def test_plan_mode_never_creates_client(self):
        def boom(region):
            raise AssertionError("must not create an AWS client without --yes-i-accept-charges")
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = bench.main(["--runs", "3"], client_factory=boom)
        self.assertEqual(rc, 0)
        self.assertIn("PLAN MODE", buf.getvalue())

    def test_confirmed_mode_uses_factory(self):
        fake = FakeAthena(polls=0, dpu_ms_delay=0)
        with tempfile.TemporaryDirectory() as d, redirect_stdout(io.StringIO()):
            orig = bench.time.sleep
            bench.time.sleep = lambda s: None
            try:
                rc = bench.main(["--yes-i-accept-charges", "--only", "q1", "--runs", "1",
                                 "--out", str(Path(d) / "o.csv")], client_factory=lambda r: fake)
            finally:
                bench.time.sleep = orig
            self.assertEqual(rc, 0)
            self.assertTrue((Path(d) / "o.csv").exists())


try:
    import boto3
    from botocore.stub import Stubber, ANY
except ImportError:  # pragma: no cover
    boto3 = None


def _sdk_knows_duckdb():
    if boto3 is None:
        return False
    c = boto3.client("athena", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")
    return "DpuConsumedInMillis" in c.meta.service_model.shape_for("QueryExecutionStatistics").members


@unittest.skipIf(boto3 is None, "boto3 not installed")
class SdkVersionGuardTests(unittest.TestCase):
    def test_guard_matches_model(self):
        c = boto3.client("athena", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")
        if _sdk_knows_duckdb():
            bench.require_duckdb_aware_sdk(c)  # does not abort
        else:
            with self.assertRaises(SystemExit):
                bench.require_duckdb_aware_sdk(c)


@unittest.skipUnless(_sdk_knows_duckdb(), "boto3 without DuckDB fields (requires >= 1.44.19)")
class StubberShapeTests(unittest.TestCase):
    """Validates that the requests and the fields read exist in the official Athena model."""

    def test_api_shapes(self):
        c = boto3.client("athena", region_name="us-east-1",
                         aws_access_key_id="x", aws_secret_access_key="x")
        s = Stubber(c)
        s.add_response("get_work_group",
                       {"WorkGroup": {"Name": "athena-bench-duck-us-east-1",
                                      "Configuration": {"EngineVersion": {"SelectedEngineVersion": "DuckDB",
                                                                          "EffectiveEngineVersion": "DuckDB"}}}},
                       {"WorkGroup": "athena-bench-duck-us-east-1"})
        s.add_response("start_query_execution", {"QueryExecutionId": "11111111-1111-1111-1111-111111111111"},
                       {"QueryString": ANY, "WorkGroup": "athena-bench-duck-us-east-1",
                        "QueryExecutionContext": {"Catalog": "AwsDataCatalog", "Database": "gbif_bench"}})
        s.add_response("get_query_execution",
                       {"QueryExecution": {"Status": {"State": "SUCCEEDED"},
                                           "Statistics": {"EngineExecutionTimeInMillis": 900}}},
                       {"QueryExecutionId": ANY})
        s.add_response("get_query_execution",
                       {"QueryExecution": {"Status": {"State": "SUCCEEDED"},
                                           "Statistics": {"EngineExecutionTimeInMillis": 900,
                                                          "TotalExecutionTimeInMillis": 1000,
                                                          "QueryQueueTimeInMillis": 20,
                                                          "DataScannedInBytes": 123456,
                                                          "DpuCount": 4.0,
                                                          "DpuConsumedInMillis": 3600}}},
                       {"QueryExecutionId": ANY})
        s.add_response("start_query_execution", {"QueryExecutionId": "22222222-2222-2222-2222-222222222222"},
                       {"QueryString": ANY, "WorkGroup": "athena-bench-trino-us-east-1",
                        "QueryExecutionContext": {"Catalog": "AwsDataCatalog", "Database": "gbif_bench"},
                        "ResultReuseConfiguration": {"ResultReuseByAgeConfiguration": {"Enabled": False}}})
        s.add_response("stop_query_execution", {}, {"QueryExecutionId": ANY})
        with s:
            b = bench.Bench(c, {"duckdb": "athena-bench-duck-us-east-1",
                                "trino": "athena-bench-trino-us-east-1"}, "gbif_bench",
                            sleep=lambda x: None, log=lambda m: None)
            b.wg = {"duckdb": "athena-bench-duck-us-east-1"}
            b.check_workgroups()
            r = b.execute(bench.Run("duckdb", "q1", 0, "athena-bench-duck-us-east-1"), "SELECT 1")
            b.collect_stats(r)
            self.assertEqual(r.dpu_consumed_ms, 3600)
            clk = Clock()
            b2 = bench.Bench(c, {}, "gbif_bench", query_timeout_s=-1, sleep=clk.sleep, now=clk.now,
                             log=lambda m: None)
            # immediate timeout: start + stop, no get (validates the v3 start and stop shapes)
            b2.c.get_query_execution = lambda **k: {"QueryExecution": {"Status": {"State": "RUNNING"}}}
            r2 = b2.execute(bench.Run("trino", "q1", 0, "athena-bench-trino-us-east-1"), "SELECT 1")
            self.assertEqual(r2.state, "CANCELLED")
            s.assert_no_pending_responses()


if __name__ == "__main__":
    unittest.main()
