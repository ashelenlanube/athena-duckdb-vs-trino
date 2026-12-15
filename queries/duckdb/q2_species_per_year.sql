-- Q2: approximate distinct per year (the function has a different name in each engine)
-- DuckDB: approx_count_distinct  |  Trino (v3): approx_distinct
SELECT "year", approx_count_distinct(species) AS approx_species
FROM gbif_bench.occurrence
WHERE "year" BETWEEN 2000 AND 2025
GROUP BY "year"
ORDER BY "year"
