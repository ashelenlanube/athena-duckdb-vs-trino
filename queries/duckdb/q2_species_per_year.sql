-- Q2: distinct aproximado por año (función con nombre distinto en cada motor)
-- DuckDB: approx_count_distinct  |  Trino (v3): approx_distinct
SELECT "year", approx_count_distinct(species) AS approx_species
FROM gbif_bench.occurrence
WHERE "year" BETWEEN 2000 AND 2025
GROUP BY "year"
ORDER BY "year"
