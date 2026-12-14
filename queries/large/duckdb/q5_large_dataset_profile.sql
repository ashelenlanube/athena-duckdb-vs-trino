-- Q5 (escala >100 GB): perfil por dataset leyendo las columnas de texto más pesadas.
-- Escaneo estimado ~133 GB (snapshot 2026-11-01): occurrenceid ~54, catalognumber ~22,
-- locality ~22, decimallatitude ~18, decimallongitude ~18 GB.
-- DuckDB: approx_count_distinct  |  Trino (v3): approx_distinct
SELECT datasetkey,
       COUNT(*) AS n,
       approx_count_distinct(occurrenceid) AS approx_occurrence_ids,
       approx_count_distinct(catalognumber) AS approx_catalog_numbers,
       approx_count_distinct(locality) AS approx_localities,
       AVG(decimallatitude) AS avg_lat,
       AVG(decimallongitude) AS avg_lon
FROM gbif_bench.occurrence
GROUP BY datasetkey
ORDER BY n DESC
LIMIT 50
