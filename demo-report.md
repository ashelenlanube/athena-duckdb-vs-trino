# demo-report.md — Evidencia de validación (2026-12-05)

**Nivel de evidencia alcanzado: validación local (sintaxis, lint, tests con cliente simulado y Stubber).**
No hay evidencia de despliegue (synth en la nube, deploy) ni de integración real con AWS. No se ejecutó nada contra AWS: no hay AWS CLI instalada en este equipo y los tests usan credenciales ficticias, sin red.

## Comandos ejecutados y resultado exacto

```
$ python3 -m py_compile bench/bench.py tests/test_bench.py
exit=0
$ cfn-lint --regions us-east-1 -- template.yaml   (cfn-lint 1.61.0)
exit=0
$ python -m unittest discover -s tests   (boto3 1.44.19)
Ran 21 tests in 0.028s
OK
$ python3 -m unittest discover -s tests   (boto3 1.34.46 del sistema)
Ran 21 tests in 0.021s
OK (skipped=1)
$ shellcheck scripts/*.sh   (ShellCheck 0.12.0 vía npx)
exit=0
$ bash -n scripts/*.sh
exit=0
$ which aws
(no instalado: imposible llamar a AWS por CLI desde aquí)
```

Comprobaciones adicionales:
- `python3 bench/bench.py` (sin `--yes-i-accept-charges`): imprime el plan y sale con 0 sin crear cliente de AWS. Hay un test que lo garantiza (`test_plan_mode_never_creates_client`).
- `./scripts/deploy.sh` y `./scripts/create-duckdb-workgroup-cli.sh` sin `CONFIRM_SPEND=yes`: salen con código 2 sin llamar a AWS.
- JSON del script de CLI validado contra `CreateWorkGroup` en el modelo de boto3 1.44.19: válido con la clave `"Name"`. Con `"Classification"` (el ejemplo de CLI publicado) da: `Unknown parameter in Configuration.EngineConfiguration.Classifications[0]: "Classification", must be one of: Name, Properties`.

## Qué cubren los 21 tests
- **Costos:** los dos ejemplos oficiales de la página de precios (4 DPU × 2 s = 0.0007778 USD y 0.25 DPU × 1 s = 0.0000243 USD), el mínimo de 10 MB y el redondeo al MB en v3, y que las consultas fallidas en v3 cuestan 0.
- **Consultas:** que haya un par por motor, el dialecto correcto en Q2 y Q4, que no haya `;` ni `read_parquet`, y que todas usen la tabla de Glue.
- **Flujo completo:** espera de `DpuConsumedInMillis`, el orden alternado de motores, que Result Reuse se desactive solo en v3, que el calentamiento no se registre, el timeout con `StopQueryExecution`, las métricas que nunca llegan, el motor equivocado en el workgroup, y el CSV con su resumen.
- **Stubber:** las peticiones y las respuestas validadas contra el modelo oficial de la API de Athena (necesita boto3 1.44.19 o superior; con 1.34.46 se omite).
- **Versión del SDK:** con un boto3 antiguo, el script se detiene antes de ejecutar nada.

## Correcciones que salieron de la validación
1. cfn-lint marcó `athena:GetQueryResultStream` como acción desconocida (W3037). La demo no la usa, así que se quitó de la política.
2. Un test detectó un `;` dentro de un comentario de Q3. Se cambió el comentario.
3. boto3 1.34.46 no conoce `DpuCount` ni `DpuConsumedInMillis` y los descartaría sin avisar. Se añadieron `require_duckdb_aware_sdk()` y `boto3>=1.44.19` en requirements.

## Sin verificar
- Que CloudFormation acepte el workgroup DuckDB (valor `DuckDB` y `athena-execution-properties`).
- El esquema real de GBIF y que exista el snapshot `2026-11-01`.
- Que la tabla Hive en Glue active de verdad varios workers en DuckDB.
- La semántica exacta de `DpuConsumedInMillis` (DPU-ms) y del mínimo de 100 ms con varias DPU.
- El cobro de consultas fallidas o canceladas en DuckDB.
- Tiempos y costos reales: todo lo del README es una estimación.
