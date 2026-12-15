-- Silent differences between DuckDB and Trino (Athena v3). NOT part of the benchmark.
-- Source: (https://docs.aws.amazon.com/athena/latest/ug/duckdb-functions-and-schemas.html)
-- Athena runs ONE statement per query: run each SELECT separately.
-- Expected results according to the documentation (not checked in a real run):
--                                   Trino (v3)     DuckDB
SELECT 5 / 2;                     -- 2              2.5
SELECT CAST(2.5E0 AS BIGINT);     -- 3              2   (round-half-to-even)
SELECT regexp_replace('a1b2', '[0-9]', 'X');  -- aXbX  aXb2 (only the 1st without the 'g' flag)
SELECT concat('a', NULL, 'b');    -- NULL           ab
SELECT greatest(1, NULL, 3);      -- NULL           3
-- SELECT 1 / 0;                  -- error          Infinity
