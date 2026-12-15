-- Q3: filter + aggregation + top-N. The division uses CAST to DOUBLE in both engines
-- so the result is identical (in DuckDB 5/2 = 2.5, in Trino 5/2 = 2).
SELECT countrycode,
       COUNT(*) AS n,
       AVG(decimallatitude) AS avg_lat,
       CAST(COUNT(species) AS DOUBLE) / COUNT(*) AS share_with_species
FROM gbif_bench.occurrence
WHERE basisofrecord = 'HUMAN_OBSERVATION'
GROUP BY countrycode
ORDER BY n DESC
LIMIT 20
