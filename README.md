# Proyecto Pulso: lakehouse transaccional Colombia–México

Pipeline Medallion (bronze → silver → gold) en **PySpark + Delta Lake** que consolida las transacciones
de Colombia (CDC Debezium) y México (CSV diario) con el maestro de comercios y los catálogos.
Se desarrolla localmente en Docker y está pensado para correr en **Databricks sobre AWS** cambiando
solo la configuración.

**Nivel alcanzado:** Niveles 1, 2 y 3 (ver [Estado](#estado)).

**Tiempo de una corrida local** (8 CPU, Docker Desktop/WSL2): ola_1 ≈ 4 min, ola_2 ≈ 4 min, mas ~30 s de arranque
de Spark. `pytest` completo: ≈ 15 min (64 pruebas).

## Documentos
| Documento | Contenido |
|---|---|
| [HALLAZGOS_CALIDAD.md](HALLAZGOS_CALIDAD.md) | Problemas de datos cuantificados, impacto y decisión |
| [DECISIONES.md](DECISIONES.md) | Decisiones (contexto → opciones → decisión → consecuencias), supuestos y respuestas de criterio |
| [docs/arquitectura.md](docs/arquitectura.md) | Diagrama de flujo de datos y tablas por capa |
| [DISENO.md](DISENO.md) | Escenarios de diseño E (local a Databricks/AWS) y D (recuperar silver corrupto) |
| [docs/modelo_dimensional.md](docs/modelo_dimensional.md) | Modelo estrella y SCD2 |
| [USO_DE_IA.md](USO_DE_IA.md) | Herramientas de IA usadas y para qué |
| [PLAN.md](PLAN.md) | Plan de trabajo por fases |
| `docs/detallado/` | Versión detallada: salidas completas del perfilado y análisis (solo conteos y patrones; ninguna fila del paquete) |

## Mapa de la entrega (requerimiento → dónde está)
| Req. | Qué | Evidencia |
|---|---|---|
| R1.1 | Ingesta a bronze y formato de tabla | `src/pulso/bronze.py` · DECISIONES D-03, D-05 |
| R1.2 | Hallazgos de calidad cuantificados | `HALLAZGOS_CALIDAD.md` · `scripts/perfilado*.py` · `docs/detallado/` |
| R1.3 | Silver de transacciones CO + MX | `src/pulso/silver.py`, `transacciones_co.py`, `transacciones_mx.py` · D-04, D-06, D-11, D-12 |
| R1.4 | `gold.ventas_diarias` (+ mensual) | `src/pulso/sql/gold_ventas_*.sql` · `resultados/gold_ventas_*.csv` |
| R1.5 | Consultas SQL a–d | `src/pulso/sql/r1_5_*.sql` · `resultados/consultas_sql/` · lectura en DECISIONES |
| R1.6 | README ejecutable | este archivo |
| R2.1 | Incrementalidad = carga completa | D-14 · `tests/test_incremental.py` · `resultados/verificacion_incremental.csv` |
| R2.2 | Cambios CO en orden, tolerante a duplicados/desorden | `transacciones_co.py` · MERGE en `silver.py` · D-04, D-14 |
| R2.3 | Reglas de calidad, cuarentena, trailers MX | `conf/reglas_calidad.yaml` · `calidad.py` · `resultados/calidad_por_corrida.csv` · `tests/test_bloqueo.py` |
| R2.4 | Modelo dimensional + diagrama | `docs/modelo_dimensional.md` · `src/pulso/modelo.py` · D-16 |
| R2.5 | Código modular, config, punto de entrada, pruebas | `src/pulso/` · `conf/` · `python -m pulso.run --ola` · `tests/` · `resultados/pruebas/` |
| R3.1 | SCD2 de comercios | `src/pulso/scd2.py` · vista `gold.v_fact_comercio` · `resultados/scd2_resumen.csv` · D-18 |
| R3.2 | Correcciones tardías: solo fechas afectadas | `gold.py` (`replaceWhere`, `control.gold_pendiente`) · D-15, D-19 |
| R3.3 | Idempotencia con prueba automatizada | `tests/test_idempotencia.py` · D-20 |
| R3.4 | Bitácora y alerta propuesta | `control.bitacora_corridas` · `conf/alertas.yaml` · `resultados/bitacora_corridas.csv`, `alertas.csv` · D-21 |
| R3.5 | Diseño (2 escenarios) | `DISENO.md` (E y D) |
| — | Uso de IA | `USO_DE_IA.md` |

## Requisitos
- Docker Desktop 4.x con Docker Compose v2 (probado con Docker Engine 29.4.3, 8 CPU, backend WSL2).
- ~2 GB de disco para la imagen y las tablas.
- No se necesita Python, Java ni Spark en el equipo: todo va dentro de la imagen.

Versiones dentro de la imagen (`docker/Dockerfile`, `requirements.txt`):
Python 3.11 · OpenJDK 17 · PySpark 3.5.3 · delta-spark 3.2.1 · PyYAML 6.0.2 · pandas 2.2.3 · pytest 8.3.3.

## Preparación
1. Descomprimir el paquete de datos en la raíz del proyecto para que quede
   `dataset_pulso_ESENCIAL-2026/ola_1/landing/...` (la carpeta está en `.gitignore`: representa el bucket S3).
2. Construir la imagen:
   ```bash
   docker compose build
   ```
3. (Opcional) Verificar el entorno: Spark + Delta escriben y leen una tabla.
   ```bash
   docker compose run --rm pulso python scripts/smoke_spark.py      # debe imprimir SMOKE_OK
   ```

## Ejecución
Cada ola se procesa como una corrida independiente, en orden:
```bash
docker compose run --rm pulso python -m pulso.run --ola ola_1
docker compose run --rm pulso python -m pulso.run --ola ola_2
```
O todas las olas presentes en la landing, en orden:
```bash
docker compose run --rm pulso python -m pulso.run --todas
```
**Ola nueva** (p. ej. en la sustentación): descomprimirla junto a las otras (`dataset_pulso_ESENCIAL-2026/ola_3/`)
y ejecutar `python -m pulso.run --ola ola_3`. No requiere cambios de código: solo se procesan los archivos
nuevos y en gold se recalculan las fechas de negocio afectadas.

Parámetros: `--ola <nombre>` (repetible, una corrida por ola) · `--todas` (una corrida por ola, en orden) ·
`--carga-completa` (todas las olas indicadas en una sola corrida) · `--reproceso-total` (reconstruye silver y
gold desde bronze) · `--entorno local|databricks` (por defecto `PULSO_ENV` o `local`) · `--sin-exportar`.

### Pruebas
```bash
docker compose run --rm pulso pytest                                   # unitarias + incremental + idempotencia + SCD2
docker compose run --rm pulso python scripts/verificar_incremental.py  # incremental vs carga completa con datos reales
```
Para dejar evidencia de ejecución en `resultados/pruebas/` (salida completa y reporte JUnit):
```bash
docker compose run --rm pulso sh -c "mkdir -p resultados/pruebas && pytest -rA --junitxml=resultados/pruebas/junit.xml 2>&1 | tee resultados/pruebas/pytest_salida.txt"
```
Las pruebas usan una landing sintética (`tests/landing_sintetica.py`) con los casos borde del perfilado;
no necesitan el paquete de datos. `verificar_incremental.py` requiere haber corrido antes `--todas` y deja
`resultados/verificacion_incremental.csv`. Consultas ad hoc: `python -u scripts/consulta.py "SELECT ... FROM {gold}.ventas_mensual"`.

**Empezar de cero** (borra las tablas Delta locales, no toca la landing):
```bash
docker compose down -v --remove-orphans   # elimina contenedores del proyecto y los volúmenes pulso-data y pulso-ivy
```

**Solución de problemas**
- `CorridaBloqueada: ya hay una corrida en curso`: hay otra ejecución activa (`docker ps`). Si una corrida
  anterior se interrumpió a la fuerza, borrar el candado:
  `docker compose run --rm pulso rm /work/data/_corrida_en_curso.lock`.
- `volume is in use` al borrar el volumen: hay un contenedor del proyecto vivo; `docker compose down -v --remove-orphans`.

### Qué hace una corrida
1. **bronze**: ingiere solo los archivos que no están en `control.archivos_ingestados`.
2. **silver**: toma de bronze los archivos que aún no pasaron por silver, guarda sus cambios (`co_eventos`,
   `mx_registros`), recalcula el estado vigente de las transacciones afectadas y lo aplica con `MERGE`
   a `silver.transacciones`; reglas de calidad y cuarentena (primera corrida o catálogo nuevo: reproceso total).
3. **calidad**: registra conteos por regla en `control.calidad_corridas` y falla si la cuarentena de la corrida supera el umbral.
4. **gold**: `ventas_diarias` y `fact_transacciones` solo en las fechas afectadas; dimensiones, `ventas_mensual` y `completitud_carga`.
5. **exportes** a `resultados/` y bitácora en `control.bitacora_corridas`.

## Resultados (`resultados/`)
| Archivo | Contenido |
|---|---|
| `gold_ventas_diarias.csv` | fecha_negocio, pais, linea_negocio_corporativa, trx_efectivas, valor_efectivo_local, ingreso_comision_local, trx_reversadas, trx_rechazadas |
| `gold_ventas_mensual.csv` | mes, pais, trx_efectivas, valor_efectivo_local, ingreso_comision_local, trx_reversadas |
| `consultas_sql/*.csv` | Una salida por consulta de R1.5 (SQL en `src/pulso/sql/r1_5_*.sql`) |
| `calidad_por_corrida.csv` | ola, fuente, regla, severidad, registros_afectados |
| `completitud_carga.csv` | Días/país publicados con información incompleta (registro de control que no cuadra) |
| `scd2_resumen.csv` | comercios, comercios_con_cambios, versiones_totales |
| `scd2_diagnostico.csv` | Versiones con normalización vs comparando valores crudos (versiones falsas evitadas) |
| `consultas_sql/r3_1_segmento_historico_vs_actual.csv` | Ingreso de julio por segmento al momento de la transacción vs actual |
| `bitacora_corridas.csv` | Por corrida, paso y fuente: filas leídas, escritas, en cuarentena, duración y estado |
| `alertas.csv` | Alertas disparadas por corrida, con destinatario y umbral |
| `verificacion_incremental.csv` | Incremental vs carga completa con datos reales (`scripts/verificar_incremental.py`) |

## Estructura
```
conf/                    configuración: entorno (local/databricks), homologaciones, reglas de calidad, alertas
docker/ docker-compose.yml   entorno reproducible
src/pulso/
  run.py                 punto de entrada (una ola por ejecución), bitácora, candado de corrida
  config.py spark.py tablas.py archivos.py   núcleo portable (rutas y nombres solo desde config)
  bronze.py              ingesta incremental por archivo
  transacciones_co.py transacciones_mx.py comercios.py catalogos.py normalizar.py
  calidad.py             motor de reglas declarativas
  silver.py              incremental por llaves afectadas + MERGE
  gold.py modelo.py scd2.py   gold por fechas afectadas, modelo estrella, SCD2 de comercios
  alertas.py exportar.py
  sql/                   definiciones de gold, vista histórica y consultas R1.5 / R3.1
tests/                   pruebas (landing sintética con los casos borde del perfilado)
scripts/                 perfilado, verificación incremental, consultas ad hoc, prueba de humo
docs/                    arquitectura, modelo dimensional y versión detallada del perfilado
resultados/              exportes CSV y evidencia de pruebas
```

## Versión de entrega
Este repositorio se entrega como una copia limpia generada con `python scripts/preparar_entrega.py ../pulso_entrega`:
misma historia de commits (mensajes, autores y fechas), solo los archivos de la lista blanca del script y una
verificación final de que no hay datos del paquete, el enunciado, logs ni tablas. El paquete de datos se
descomprime aparte (ver Preparación).

## Llevarlo a Databricks
Lo que cambia es `conf/databricks.yaml` (bucket S3, catálogos de Unity Catalog, Volume de resultados) y el
lanzador (Job en lugar de `docker compose`). El detalle está en DECISIONES.md (D-02, D-22) y en DISENO.md.

Desplegado y probado en un workspace serverless de Databricks sobre AWS (us-east-1):
1. Infraestructura con Terraform (`infra/terraform/`, ver su README): workspace, bucket S3, rol IAM, storage
   credential, external location, catálogos `pulso_bronze|silver|gold|control` y volúmenes.
2. Landing: `aws s3 sync` del dataset al volumen `/Volumes/pulso_bronze/pulso/landing`.
3. Código y Job con un bundle (`databricks.yml`): construye el wheel (`pyproject.toml`) y crea el Job
   serverless `pulso-pipeline`.
   ```powershell
   databricks bundle deploy
   databricks bundle run pulso_pipeline
   ```
La corrida de las dos olas tarda ~6,5 min y da las mismas cifras y alertas que en Docker. Los CSV quedan en
`/Volumes/pulso_gold/pulso/resultados`.

## Estado
- [x] Nivel 1: bronze → silver → gold, hallazgos, consultas R1.5, exportes, README.
- [x] Nivel 2: incrementalidad (archivo + llaves afectadas con MERGE), calidad por corrida, modelo estrella
  (`docs/modelo_dimensional.md`), pruebas automatizadas.
- [x] Nivel 3: SCD2 de comercios (`gold.dim_comercio` + vista `gold.v_fact_comercio`), correcciones tardías
  (gold por fechas afectadas), idempotencia probada, bitácora y alertas (`conf/alertas.yaml`), diseño (`DISENO.md`).
