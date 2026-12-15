-- Q4: approximate percentile per family
-- DuckDB: approx_quantile  |  Trino (v3): approx_percentile
SELECT family,
       COUNT(*) AS n,
       approx_percentile(individualcount, 0.5) AS p50_individualcount
FROM gbif_bench.occurrence
WHERE individualcount IS NOT NULL AND family IS NOT NULL
GROUP BY family
ORDER BY n DESC
LIMIT 50
