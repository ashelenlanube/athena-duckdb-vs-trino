-- Q1: simple aggregation over one column (cheap columnar scan)
SELECT kingdom, COUNT(*) AS n
FROM gbif_bench.occurrence
GROUP BY kingdom
ORDER BY n DESC
