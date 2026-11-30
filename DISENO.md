# Diseno (R3.5): escenarios E y D

## Escenario E. El pipeline pasa del entorno local a Databricks sobre AWS

**Que NO cambia** (por diseno): la logica de `src/pulso` (parseo, estado vigente, MERGE por llaves
afectadas, reglas de calidad, SQL de gold), las reglas de negocio (`conf/homologaciones.yaml`,
`conf/reglas_calidad.yaml`, `conf/alertas.yaml`), el formato Delta, las llaves y el punto de entrada por ola.
Todo acceso fisico pasa por `Catalogo` y `cfg.landing()`; cambia `conf/databricks.yaml`.

| Tema | Local hoy | Databricks sobre AWS | Alternativas y trade-off |
|---|---|---|---|
| **Ingesta** | Lista archivos con Hadoop FS y registra en `control.archivos_ingestados` | **Auto Loader** (`cloudFiles`) sobre `s3://ptr-datalake-landing-prd/` con modo de notificaciones (SQS/SNS), `cloudFiles.schemaEvolutionMode=rescue` para JSON/CSV y checkpoint por fuente. Bronze queda igual (linea cruda + metadatos); `_metadata.file_path` ya es el mismo campo | Mantener el listado propio: simple y portable, pero el listado de S3 se vuelve lento con millones de archivos. Auto Loader con notificaciones escala y da exactly-once por archivo; costo: dependencia de Databricks |
| **Catalogo** | Esquemas en el catalogo en memoria + Delta externo en un volumen | **Unity Catalog**: un catalogo por capa (`ptr_bronze`, `ptr_silver`, `ptr_gold`, `ptr_control`), tablas administradas, vistas persistidas (`v_fact_comercio`), *liquid clustering* por (`fecha_negocio`, `pais`) en silver/gold y por `trx_id` en `co_eventos`; `OPTIMIZE`/`VACUUM` programados | Particionar por fecha (lo de hoy) es suficiente; liquid clustering evita archivos pequenos y re-particionar si cambia el patron de consulta |
| **Orquestacion** | `python -m pulso.run --ola ...` en Docker; candado local | **Databricks Workflows**: un Job con tareas `bronze -> silver -> gold -> exportes` (mismo codigo empaquetado como wheel, `--entorno databricks`), disparo por *file arrival* de la landing o cron cada 6 h, `max_concurrent_runs = 1` (reemplaza el candado), reintentos solo en bronze, notificaciones del Job mapeadas a `conf/alertas.yaml` | Airflow/MWAA si la compania ya lo usa para otros sistemas (mas flexible, otro sistema que operar). Delta Live Tables daria expectativas y linaje nativos, pero obliga a reescribir el MERGE por llaves afectadas en su modelo declarativo |
| **Computo** | `local[*]` | Job cluster (no all-purpose) con autoscaling 2-8 workers, Photon, *spot* con fallback a on-demand para workers; serverless jobs si estan habilitados | Serverless: arranque inmediato y sin tuning, precio por DBU mas alto |
| **Seguridad** | Sin control de acceso | Instance profile / storage credential con permisos minimos (lectura en la landing, escritura solo en las ubicaciones gestionadas por UC); el Job corre con un **service principal**, no con un usuario; secretos en Databricks Secrets respaldado por AWS Secrets Manager; grants por catalogo: Finanzas/Comercial `SELECT` en `ptr_gold`, ingenieria en todos; `documento_cliente` y `referencia` solo en bronze con acceso restringido y hash en silver; *row filters* por pais si se requiere (escenario C) | Credenciales en el cluster (rapido) vs service principal + UC (auditable y revocable): se elige lo segundo |
| **Observabilidad** | Bitacora y alertas en `control.*` + log | Mismas tablas + *system tables* (`system.lakeflow.job_run_timeline`, `system.billing.usage`) para duracion y costo por corrida; alertas SQL de Databricks sobre `control.alertas` y webhooks a Slack/PagerDuty | — |
| **CI/CD** | `pytest` en Docker | **Databricks Asset Bundles** (`databricks.yml`) con targets dev/prod; GitHub Actions corre `pytest` (mismo Docker) y `bundle deploy`; las pruebas de integracion corren en un workspace de dev con la landing sintetica | — |

**Costo con la cuenta de prueba (300 USD):** desarrollar con un cluster single-node pequeno y
auto-terminacion a 15 min; correr el Job con job cluster (DBU de jobs ~2-3x mas barato que all-purpose).
Con ~2 M trx/dia en produccion la corrida incremental lee solo los archivos nuevos (~150 MB/dia de JSON).

**Riesgos de la migracion:** (1) el orden y la forma de `_metadata.file_path` en S3 (URL-encoded):
ya se normaliza con `url_decode` y se toma la ruta relativa a la fuente; (2) diferencias de zona horaria
del cluster: la sesion se fija en UTC por config; (3) el reproceso total sobre historia grande: pasar a
reproceso por rango de fechas (`--desde/--hasta`) antes de produccion.

## Escenario D. Un bug corrompio tres dias de silver y se descubre una semana despues

Supuesto: una version del codigo (p. ej. un cambio en la homologacion de estados) escribio mal
`silver.transacciones` para las fechas de negocio D1-D3; las corridas siguientes ya agregaron una semana mas.

**1. Contener (minutos).** Pausar el Job; marcar en `gold.completitud_carga` las fechas D1-D3 como
`EN_REVISION` y avisar a Finanzas (alerta `CIFRAS_PUBLICADAS_CAMBIARON` cuando se corrija). Etiquetar la
version del codigo y los commits de Delta involucrados (`DESCRIBE HISTORY silver.transacciones`: cada MERGE
tiene `id_corrida` en la bitacora y la version Delta asociada).

**2. Elegir la estrategia de recuperacion.**

| Opcion | Como | Cuando conviene | Riesgo |
|---|---|---|---|
| A. Reprocesar desde bronze (recomendada) | Corregir el bug, desplegar, y recalcular las transacciones de D1-D3 desde `silver.co_eventos` / `silver.mx_registros` (o desde bronze, que es inmutable) con el mismo camino de "llaves afectadas": llaves = transacciones con `fecha_negocio` en D1-D3 -> estado vigente -> calidad -> MERGE; gold de D1-D3 por `replaceWhere` | Siempre que bronze este intacto (es la regla de la casa: bronze reconstruye todo) | Bajo: es el mismo codigo probado; idempotente |
| B. *Time travel* / `RESTORE` de silver | `RESTORE TABLE silver.transacciones TO VERSION AS OF <v>` a la version anterior al bug y re-aplicar las corridas posteriores | Si el bug afecto toda la tabla y hay pocas corridas despues | Pierde los cambios buenos posteriores (hay que re-ejecutarlos); depende de la retencion de `VACUUM` (7 dias por defecto: **justo el limite**; por eso se recomienda retencion de 30 dias en silver) |
| C. Corregir con SQL puntual (`UPDATE`) | Arreglo manual de columnas | Solo si el error es trivial y acotado | Alto: no reproducible, salta las reglas de calidad |

**3. Ejecutar la opcion A.** Hoy existe `--reproceso-total` (reconstruye todo desde bronze; correcto pero
costoso con historia grande). Para produccion se agrega `--reprocesar-fechas D1:D3`: (a) toma las llaves
de esas fechas (y las que hoy tengan esas fechas en silver), (b) recalcula con todos sus eventos, (c) MERGE
y `replaceWhere` en gold solo de esas fechas. Las transacciones que en el bug se movieron de fecha quedan
cubiertas porque se toman las fechas anteriores y nuevas (como ya hace el MERGE incremental).

**4. Verificar antes de reabrir.** Comparar D1-D3 contra una carga completa en tablas temporales (lo que
ya hace `scripts/verificar_incremental.py`), conciliar contra el TRL de MX y conteos de CO por fecha, y
revisar las diferencias con Finanzas (la alerta de cifras publicadas lista el cambio por dia y pais).

**5. Evitar que se repita.** Prueba automatizada que reproduzca el bug en la landing sintetica; alerta
de "cambio brusco de distribucion" (p. ej. % de estados por dia frente a la semana anterior) que habria
detectado el error el mismo dia; retencion Delta de 30 dias en silver y gold para tener margen de
*time travel*; y como el descubrimiento tardo una semana, revisar que Finanzas tenga un tablero de
`control.alertas` y `completitud_carga`.

**Que no se puede recuperar:** si el bug estuvo en bronze (p. ej. se dejo de guardar una columna) y la
landing ya expiro, la unica fuente es el sistema origen (re-snapshot de Debezium o re-extraccion de MX).
Por eso la landing debe tener retencion mayor que la ventana tipica de deteccion (sugerido 90 dias en S3
con *lifecycle* a Glacier).
