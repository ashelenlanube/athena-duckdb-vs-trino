# Demo: Athena powered by DuckDB vs Athena engine version 3 (Trino)

Compara tiempo y costo de las **mismas cuatro consultas** en los dos motores de Amazon Athena,
sobre el dataset público **GBIF Species Occurrences** (AWS Open Data, Parquet, `us-east-1`).

> **Estado:** código validado solo en local. **No se ha desplegado ni ejecutado en AWS.**
> Todos los tiempos y costos de este README son **estimaciones, no mediciones.**
> Datos técnicos verificados contra la documentación oficial de AWS el 2026-12-05 (ver la sección de fuentes del artículo).

## ⚠️ Antes de empezar

- **La Preview de DuckDB se cobra:** 0.35 USD por DPU-hora, por milisegundo, con un mínimo de 100 ms. Athena v3 cobra 5 USD por TB escaneado, con un mínimo de 10 MB.
- **Solo hay 5 regiones:** `us-east-1`, `us-east-2`, `us-west-2`, `eu-west-1` y `ap-northeast-1`. Esta demo solo funciona en `us-east-1`, porque el bucket de GBIF está ahí y DuckDB no lee S3 entre regiones. La plantilla lo impone con una regla.
- **`read_parquet('s3://...')` usa un solo worker** (máximo 4 DPU). Por eso la demo registra una **tabla Hive en Glue** y la consulta por nombre: así DuckDB Scales puede repartir el trabajo entre varios workers.
- **`BytesScannedCutoffPerQuery` no frena a DuckDB.** El guardrail de DuckDB es `max-dpu-count` (32 por defecto) más el timeout del script (300 s), que cancela la consulta.
- **No uses Lake Formation** sobre la ubicación de la tabla: DuckDB no lo soporta.
- **Es una Preview.** AWS recomienda no usarla en producción hasta la disponibilidad general (GA).

## Arquitectura

```
                ┌──────────── tu equipo ────────────┐
                │ bench/bench.py (boto3)            │
                └──────┬───────────────────┬────────┘
     StartQueryExecution│                   │StartQueryExecution
                        ▼                   ▼
   ┌────────────────────────────┐ ┌─────────────────────────────┐
   │ WG athena-bench-duck-…     │ │ WG athena-bench-trino-…     │
   │ Engine: DuckDB             │ │ Engine: Athena engine v3    │
   │ max-dpu-count = 32         │ │ BytesScannedCutoff = 200GiB │
   │ managed query results      │ │ resultados → S3 (expira 1d) │
   └──────────────┬─────────────┘ └──────────────┬──────────────┘
                  └──────────┬───────────────────┘
                             ▼
             Glue Data Catalog: gbif_bench.occurrence (Hive/Parquet)
                             ▼
     s3://gbif-open-data-us-east-1/occurrence/<snapshot>/occurrence.parquet/
```

## Contenido

| Ruta | Qué es |
|---|---|
| `template.yaml` | CloudFormation: bucket de resultados de v3, base y tabla en Glue, dos workgroups y una política IAM mínima (no se adjunta a nadie) |
| `queries/duckdb/`, `queries/trino/` | Las 4 consultas base, en el dialecto de cada motor |
| `queries/large/` | Suite de más de 100 GB (Q5, Q6) con la misma estructura |
| `queries/dialect-pitfalls.sql` | Diferencias silenciosas entre los motores (`5/2`, `regexp_replace`, `concat`…). No forma parte del benchmark |
| `bench/bench.py` | Ejecuta, espera las métricas de facturación, calcula el costo y escribe un CSV |
| `tests/test_bench.py` | Tests sin conexión: cliente simulado y validación con `Stubber` contra el modelo de la API de Athena |
| `scripts/precheck.sh` | Comprobaciones de solo lectura antes de desplegar |
| `scripts/deploy.sh` | Despliegue. Exige `CONFIRM_SPEND=yes` |
| `scripts/create-duckdb-workgroup-cli.sh` | Alternativa por CLI si CloudFormation rechaza el workgroup DuckDB |
| `scripts/teardown.sh` | Borra todo lo que crea la demo |
| `sample-output/results.sample.csv` | **Datos ficticios**: solo muestran el formato del CSV |
| `demo-report.md` | Evidencia de lo que se validó y lo que falta |

### Las consultas

| # | Qué mide | Diferencia de dialecto |
|---|---|---|
| Q1 | `COUNT(*)` agrupado por reino | Ninguna |
| Q2 | Especies distintas (aproximado) por año | `approx_count_distinct` (DuckDB) / `approx_distinct` (Trino) |
| Q3 | Filtro, agregación y top 20 países | Ninguna. La división usa `CAST(... AS DOUBLE)` para que dé lo mismo en los dos motores |
| Q4 | Mediana aproximada por familia | `approx_quantile` (DuckDB) / `approx_percentile` (Trino) |

### Suite large: consultas de más de 100 GB (`queries/large/`)

Q1–Q4 escanean entre 0.2 y 28 GB, por debajo de los "100 GB o más" en los que AWS dice que DuckDB es
hasta 2x más rápido y 50% más barato. La suite `large` comprueba esa afirmación a escala.

Tamaños por columna **estimados** a partir de los footers Parquet de 40 archivos elegidos al azar
del snapshot `2026-11-01` (272 GB, 10 346 archivos, ~3.7 mil millones de filas). Las estimaciones de Q2 y Q3
coinciden con lo medido (±10%).

| # | Qué mide | Columnas pesadas | Escaneo estimado |
|---|---|---|---|
| Q5 | Perfil por dataset: distintos aproximados de `occurrenceid`, `catalognumber` y `locality` | occurrenceid, catalognumber, locality, lat/lon | ~133 GB |
| Q6 | Agregación de alta cardinalidad: celda de 1 grado × `scientificname`, top 100 | occurrenceid, locality, lat/lon, scientificname | ~127 GB |

```bash
python bench/bench.py --suite large --runs 3                                  # plan, gratis
python bench/bench.py --suite large --runs 3 --yes-i-accept-charges --out results/results-large.csv
```

- **Hay que volver a desplegar** (`deploy.sh`) para que la tabla de Glue tenga las columnas nuevas. Solo se actualiza la tabla.
- El timeout por defecto sube a 900 s en `large` y `all`. Las dos consultas caben bajo el corte de 200 GiB de v3.
- El resumen incluye los GB escaneados (mediana) y avisa si alguna consulta `large` escanea menos de 100 GB.
- **Costo estimado (NO medido):** v3 ≈ 0.6 USD por consulta, unos 3.6 USD con 3 corridas. DuckDB, extrapolando lo medido en Q3 (28 GB ≈ 0.04 USD), ≈ 0.2 USD por consulta, unos 1.2 USD con 3 corridas.
- `--suite all` ejecuta las seis consultas.

## Requisitos

- Una cuenta de AWS con permisos para CloudFormation, Athena, Glue, S3 e IAM (para crear la política y el *service-linked role* `AWSServiceRoleForAmazonAthena`).
- AWS CLI y SDK publicados **a partir del 1 de diciembre de 2026**.
- Python 3.10 o superior y `pip install -r bench/requirements.txt` (boto3 1.44.19 o superior). Con un boto3 anterior, Athena descarta `DpuConsumedInMillis` sin avisar. El script lo detecta y se detiene.

## Pasos

```bash
cd demo
export REGION=us-east-1

# 0. Tests locales (gratis, sin AWS)
python -m unittest discover -s tests -v

# 1. Comprobaciones de solo lectura: motor disponible, snapshot de GBIF, SLR, boto3
GBIF_SNAPSHOT=2026-11-01 ./scripts/precheck.sh

# 2. Desplegar (crea recursos; las consultas son lo que cuesta)
CONFIRM_SPEND=yes GBIF_SNAPSHOT=2026-11-01 ./scripts/deploy.sh
#   Si CloudFormation rechaza el workgroup DuckDB:
#   CONFIRM_SPEND=yes CREATE_DUCKDB_WG=false ./scripts/deploy.sh
#   CONFIRM_SPEND=yes ./scripts/create-duckdb-workgroup-cli.sh

# 3. Ver el plan (no llama a AWS)
python bench/bench.py --runs 3

# 4. Ejecutar de verdad (se cobra)
python bench/bench.py --runs 3 --warmup 1 --yes-i-accept-charges --out results/results.csv

# 5. Limpiar
./scripts/teardown.sh
```

Sobre el paso 4:
- **El orden de los motores alterna en cada vuelta**, para que ninguno salga favorecido por la caché de S3.
- **En v3 se desactiva Query Result Reuse** en cada consulta: se comparan siempre corridas frías.
- **Las métricas de facturación se leen al final.** `DpuConsumedInMillis` tarda unos 2 minutos en aparecer, así que el script espera hasta `--stats-wait` (240 s) por cada consulta.
- Si no usas credenciales de administrador, adjunta a tu usuario o rol la política del output `BenchRunnerPolicyArn`.

## Costo estimado de la ejecución completa (NO medido)

Supuestos, ninguno medido: 4 consultas × 3 corridas = 12 ejecuciones por motor (más 4 de calentamiento si usas `--warmup 1`), y cada consulta lee las pocas columnas que usa, entre 5 y 40 GB de Parquet.

| Concepto | Cálculo | Estimado |
|---|---|---|
| Athena v3 | 12 × (5–40 GB) × 5 USD/TB | **≈ 0.29 – 2.34 USD** |
| Athena DuckDB | 12 × (4–32 DPU × 5–30 s) × 0.35 USD/DPU-h | **≈ 0.02 – 1.12 USD** |
| Glue (peticiones de catálogo), S3 (resultados de v3, que expiran en 1 día) | Pocas peticiones | < 0.05 USD |
| CloudWatch | Métricas desactivadas en los dos workgroups | 0 |
| **Total estimado** | | **≈ 0.35 – 3.50 USD** |

**Tope por guardrails** (un caso extremo, no una estimación): v3 ≤ 12 × 200 GiB × 5 USD/TB ≈ 11.72 USD, y DuckDB ≤ 12 × 32 DPU × 300 s ≈ 11.20 USD. Lo calcula `python bench/bench.py` en modo plan.

Puntos que no están confirmados:
- **Cobro de consultas fallidas o canceladas en DuckDB:** AWS no lo documenta. El script las calcula igual y lo anota en `cost_note`.
- **Mínimo de 100 ms con varias DPU:** no está claro cómo se aplica. El script usa `max(DPU-ms, DpuCount × 100 ms)`.
- **La cifra de "hasta 2x más rápido y 50% más barato en consultas de 100 GB o más"** es una afirmación de AWS sin benchmark publicado. Esta demo **no** la reproduce: usa otro dataset, otras consultas y otra escala.

## Limpieza

`./scripts/teardown.sh` hace lo siguiente:
1. Vacía el bucket de resultados de v3.
2. Borra el stack: workgroups (`RecursiveDeleteOption: true`), base y tabla de Glue, bucket y política.
3. Borra el workgroup DuckDB si lo creaste por CLI.

Después del teardown:
- **No se toca el bucket público de GBIF.**
- **Quedan dos cosas, sin costo:** el *service-linked role* `AWSServiceRoleForAmazonAthena` y los resultados administrados de DuckDB, que Athena borra solo a las 24 horas.

Para comprobar que no quedó nada:
```bash
aws cloudformation describe-stacks --stack-name athena-duckdb-bench --region us-east-1   # debe fallar: el stack no existe
aws athena list-work-groups --region us-east-1 --query "WorkGroups[?starts_with(Name,'athena-bench')]"   # debe dar []
```

## Puntos sin verificar (marcados `NO VERIFICADO` en el código)

1. **Workgroup DuckDB en CloudFormation:** que acepte `SelectedEngineVersion: DuckDB` y la clasificación `athena-execution-properties`. El esquema de cfn-lint 1.61.0 acepta la estructura, pero el valor solo se valida al desplegar.
2. **Clave de la clasificación:** el ejemplo de CLI publicado en el anuncio usa `"Classification"`, pero el modelo de boto3 1.44.19 **rechaza** esa clave y exige `"Name"`. La plantilla y el script usan `Name`, y el script por CLI reintenta con `Classification` si falla.
3. ~~**Esquema de GBIF**~~: comprobado el 2026-12-13 contra el footer Parquet del snapshot `2026-11-01`. `gbifid` es `string` en el Parquet, no `bigint`, y la plantilla ya está corregida.
4. **Columnas de tipo array en el Parquet de GBIF:** si cuentan como "columnas binarias", que según la doc fuerzan un solo worker.
5. **Permiso `athena:GetQueryResultStream`:** cfn-lint no lo reconoce todavía. La demo no lo necesita y no está en la política.
