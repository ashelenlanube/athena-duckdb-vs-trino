-- Q1: agregación simple sobre una columna (escaneo columnar barato)
SELECT kingdom, COUNT(*) AS n
FROM gbif_bench.occurrence
GROUP BY kingdom
ORDER BY n DESC
