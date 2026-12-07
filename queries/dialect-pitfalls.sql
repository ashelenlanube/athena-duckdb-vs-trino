-- Diferencias silenciosas DuckDB vs Trino (Athena v3). NO forma parte del benchmark.
-- Fuente: (https://docs.aws.amazon.com/athena/latest/ug/duckdb-functions-and-schemas.html)
-- Athena ejecuta UNA sentencia por consulta: ejecuta cada SELECT por separado.
-- Resultados esperados según la documentación (NO verificados en ejecución real):
--                                   Trino (v3)     DuckDB
SELECT 5 / 2;                     -- 2              2.5
SELECT CAST(2.5E0 AS BIGINT);     -- 3              2   (round-half-to-even)
SELECT regexp_replace('a1b2', '[0-9]', 'X');  -- aXbX  aXb2 (solo la 1.ª sin flag 'g')
SELECT concat('a', NULL, 'b');    -- NULL           ab
SELECT greatest(1, NULL, 3);      -- NULL           3
-- SELECT 1 / 0;                  -- error          Infinity
