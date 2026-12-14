-- Q6 (escala >100 GB): agregación de alta cardinalidad (celda de 1 grado x taxón).
-- Escaneo estimado ~127 GB: occurrenceid ~54, locality ~22, decimallatitude ~18,
-- decimallongitude ~18, scientificname ~15 GB. Estresa el reparto entre workers.
-- DuckDB: approx_count_distinct  |  Trino (v3): approx_distinct
SELECT floor(decimallatitude) AS lat_cell,
       floor(decimallongitude) AS lon_cell,
       scientificname,
       COUNT(*) AS n,
       approx_count_distinct(occurrenceid) AS approx_occurrence_ids,
       approx_count_distinct(locality) AS approx_localities
FROM gbif_bench.occurrence
WHERE decimallatitude IS NOT NULL AND decimallongitude IS NOT NULL
GROUP BY floor(decimallatitude), floor(decimallongitude), scientificname
ORDER BY n DESC
LIMIT 100
