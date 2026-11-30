# Proyecto Pulso: lakehouse transaccional Colombia–México

Pipeline Medallion (bronze → silver → gold) en **PySpark + Delta Lake** que consolida las transacciones
de Colombia (CDC Debezium) y México (CSV diario) con el maestro de comercios y los catálogos.
Se desarrolla localmente en Docker y está pensado para correr en **Databricks sobre AWS** cambiando
solo la configuración.

**Nivel alcanzado:** Nivel 1 completo (ver [Estado](#estado)).

**Tiempo de una corrida local** (8 CPU, Docker Desktop/WSL2): ola_1 ≈ 3,5 min, ola_2 ≈ 2,5 min, mas ~30 s de arranque de Spark.

## Documentos
| Documento | Contenido |
|---|---|
| [HALLAZGOS_CALIDAD.md](HALLAZGOS_CALIDAD.md) | Problemas de datos cuantificados, impacto y decisión |
| [DECISIONES.md](DECISIONES.md) | Decisiones (contexto → opciones → decisión → consecuencias), supuestos y respuestas de criterio |
| [docs/arquitectura.md](docs/arquitectura.md) | Diagrama de flujo de datos y tablas por capa |
| [USO_DE_IA.md](USO_DE_IA.md) | Herramientas de IA usadas y para qué |
| [PLAN.md](PLAN.md) | Plan de trabajo por fases |
| `docs/detallado/` | Salidas completas del perfilado (versión detallada) |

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
y ejecutar `python -m pulso.run --ola ola_3`. No requiere cambios de código.

Parámetros: `--ola <nombre>` (repetible) · `--todas` · `--entorno local|databricks` (por defecto `PULSO_ENV` o `local`) ·
`--sin-exportar` (no escribe CSV).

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
2. **silver**: catálogos, CRM normalizado y transacciones CO + MX conformadas con su estado vigente; reglas de calidad y cuarentena.
3. **calidad**: registra conteos por regla en `control.calidad_corridas` y falla si la cuarentena supera el umbral.
4. **gold**: `ventas_diarias`, `ventas_mensual`, `completitud_carga`.
5. **exportes** a `resultados/` y bitácora en `control.bitacora_corridas`.

## Resultados (`resultados/`)
| Archivo | Contenido |
|---|---|
| `gold_ventas_diarias.csv` | fecha_negocio, pais, linea_negocio_corporativa, trx_efectivas, valor_efectivo_local, ingreso_comision_local, trx_reversadas, trx_rechazadas |
| `gold_ventas_mensual.csv` | mes, pais, trx_efectivas, valor_efectivo_local, ingreso_comision_local, trx_reversadas |
| `consultas_sql/*.csv` | Una salida por consulta de R1.5 (SQL en `src/pulso/sql/r1_5_*.sql`) |
| `calidad_por_corrida.csv` | ola, fuente, regla, severidad, registros_afectados |
| `completitud_carga.csv` | Días/país publicados con información incompleta (registro de control que no cuadra) |

## Estructura
```
conf/                    configuración: entorno (local/databricks), homologaciones, reglas de calidad
docker/ docker-compose.yml   entorno reproducible
src/pulso/
  run.py                 punto de entrada (una ola por ejecución)
  config.py spark.py tablas.py archivos.py   núcleo portable (rutas y nombres solo desde config)
  bronze.py              ingesta incremental por archivo
  transacciones_co.py transacciones_mx.py comercios.py catalogos.py normalizar.py
  calidad.py             motor de reglas declarativas
  silver.py gold.py exportar.py
  sql/                   definiciones de gold y consultas R1.5
scripts/                 perfilado exploratorio y prueba de humo
docs/                    arquitectura y salidas detalladas del perfilado
resultados/              exportes CSV
```

## Llevarlo a Databricks
Lo que cambia es `conf/databricks.yaml` (bucket S3, catálogos de Unity Catalog, Volume de resultados) y el
lanzador (Job en lugar de `docker compose`). El detalle está en DECISIONES.md (D-02) y en DISENO.md.

## Estado
- [x] Nivel 1: bronze → silver → gold, hallazgos, consultas R1.5, exportes, README.
- [ ] Nivel 2: incrementalidad con MERGE, modelo estrella, pruebas automatizadas.
- [ ] Nivel 3: SCD2 de comercios, correcciones tardías, idempotencia, observabilidad, diseño.
