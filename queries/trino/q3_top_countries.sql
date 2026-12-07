-- Q3: filtro + agregación + top-N. La división usa CAST a DOUBLE en ambos motores
-- para que el resultado sea idéntico (en DuckDB 5/2 = 2.5, en Trino 5/2 = 2).
SELECT countrycode,
       COUNT(*) AS n,
       AVG(decimallatitude) AS avg_lat,
       CAST(COUNT(species) AS DOUBLE) / COUNT(*) AS share_with_species
FROM gbif_bench.occurrence
WHERE basisofrecord = 'HUMAN_OBSERVATION'
GROUP BY countrycode
ORDER BY n DESC
LIMIT 20
