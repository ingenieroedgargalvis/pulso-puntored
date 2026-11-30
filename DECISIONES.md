# Decisiones, supuestos y respuestas de criterio

Formato de cada decision: **contexto -> opciones -> decision -> consecuencias**.
Numeracion estable (D-xx) para poder referenciarlas desde el codigo y la configuracion.

---

## Entorno y arquitectura

### D-01. Entorno local en Docker, objetivo Databricks sobre AWS
- **Contexto:** la arquitectura objetivo es Databricks + Unity Catalog + S3; la prueba se ejecuta localmente y debe poder llevarse cambiando configuracion y no logica.
- **Opciones:** (a) Spark nativo en Windows con winutils; (b) WSL; (c) Docker con Python 3.11 + JDK 17 + PySpark 3.5.3 + delta-spark 3.2.1.
- **Decision:** (c). El equipo tiene Java 8/20 (incompatibles o no soportados con Spark 3.5) y Windows nativo requiere winutils. Docker fija versiones y otra persona lo reproduce con un comando.
- **Consecuencias:** las tablas Delta viven en un volumen Docker (`pulso-data`), mucho mas rapido que el disco de Windows montado; los CSV de `resultados/` si quedan en la carpeta del proyecto. La primera corrida descarga los jars de Delta (cache en el volumen `pulso-ivy`).

### D-02. Como se representa cada pieza de la arquitectura localmente
| Pieza objetivo | Local | Que cambia en Databricks |
|---|---|---|
| Landing S3 `s3://ptr-datalake-landing-prd/` | Carpeta `dataset_pulso_ESENCIAL-2026/<ola>/landing` montada en `/work` | `landing.raiz` en `conf/databricks.yaml` |
| Unity Catalog, un catalogo por capa | Esquemas `bronze`, `silver`, `gold`, `control` en el catalogo en memoria de Spark; las tablas son Delta externas en `/work/data/<capa>/<tabla>` y se re-registran al iniciar cada sesion | `esquemas` -> `ptr_bronze.pulso`, `ptr_silver.pulso`, ...; `storage_root: null` (tablas administradas) |
| Jobs de Databricks | `python -m pulso.run --ola <ola>` dentro del contenedor | Job con tarea Python wheel / script con el mismo punto de entrada y `--entorno databricks` |
| Volumen para exportes | `resultados/` | `/Volumes/ptr_gold/pulso/resultados` |

El codigo nunca usa rutas ni nombres fisicos: todo pasa por `Catalogo.nombre(capa, tabla)` y `cfg.landing(ola)`; el SQL usa `{silver}`, `{gold}`, `{control}`.

### D-03. Bronze: linea cruda para transacciones, columnas texto para el resto
- **Contexto:** bronze debe ser fiel a la fuente y permitir reconstruir todo. Los CSV de MX cambian de formato (BOM, `$`, ISO) y traen un trailer `TRL`; el CDC puede traer lineas ilegibles.
- **Opciones:** (a) leer con el lector CSV/JSON y tipos inferidos; (b) guardar la linea cruda como texto y parsear en silver.
- **Decision:** (b) para CDC y MX (`linea` + `_hash_linea`); CSV/JSON con todas las columnas como texto para CRM y catalogos. Metadatos: `_archivo` (ruta relativa a la fuente), `_fecha_carga` (de la ruta), `_ola`, `_id_corrida`, `_ingestado_en`.
- **Consecuencias:** ninguna linea se pierde en la ingesta aunque cambie el formato; un error de parseo se corrige en silver re-procesando bronze sin volver a la landing. Costo: el parseo ocurre en silver.
- **Formato de tabla:** Delta Lake. Da transacciones ACID (escrituras atomicas y re-ejecutables), `MERGE`, `replaceWhere`, historial (`DESCRIBE HISTORY`/time travel para auditoria y recuperacion) y es el formato del Lakehouse de la compania. Parquet solo no da atomicidad ni MERGE.

### D-05. Incrementalidad de bronze por archivo
- **Contexto:** "evitar procesar dos veces lo mismo".
- **Decision:** `control.archivos_ingestados` registra cada archivo cargado (ruta relativa, tamano, fecha de modificacion, filas, id_corrida). Solo se cargan archivos no registrados. Antes de anexar, se borran las filas de esos archivos en bronze (si una corrida fallo entre bronze y el registro de control, la re-ejecucion no duplica).
- **Consecuencias / que no resuelve:** un archivo re-entregado con el mismo nombre y contenido distinto NO se re-ingiere (se registra una advertencia en el log si cambio el tamano). En Databricks se reemplaza por Auto Loader (checkpoint de archivos, notificaciones S3) con la misma semantica.

---

## Estado vigente y conformacion

### D-04. Estado vigente en Colombia: ultimo evento por `source.lsn`
- **Contexto:** el CDC trae duplicados de entrega (1,05 %), desorden y borrados.
- **Opciones de orden:** `kafka_ts`, `offset`, `updated_at`, `source.lsn`.
- **Decision:** `source.lsn`. Es la posicion del cambio en el WAL de PostgreSQL: orden total y monotono de los commits de la base origen. Pasos: descartar tombstones -> colapsar duplicados (`trx_id`, `lsn`) -> tomar el mayor `lsn` por `trx_id`. Si es un `op=d`, la transaccion queda con `eliminada = true` y los atributos de su ultimo estado.
- **Por que no los otros:** `kafka_ts` es la hora de escritura en Kafka (orden de llegada, no de ocurrencia: 173 trx quedarian con estado equivocado); `offset` solo ordena dentro de una particion y los reintentos lo alteran; `updated_at` tiene resolucion de segundo y empata (128 trx con orden distinto).
- **Cuando fallaria:** si Debezium se re-sincroniza con un snapshot (`op=r`) tras un failover o si se restaura la base (el LSN se reinicia); si alguna vez una trx se mueve de tabla/particion. Mitigacion: alertar ante `op=r` o LSN que retrocede.

### D-06. Estado vigente en Mexico: ultima fila por `ID_OPERACION`
- **Contexto:** cada archivo trae el estado de las operaciones de un dia al momento de la extraccion; hay `ID_OPERACION` repetidos dentro de un mismo archivo (409, iguales tras normalizar).
- **Decision:** una fila por `ID_OPERACION`: la de `FECHA_ACT` mas reciente; desempate por archivo mas reciente.
- **Cuando fallaria:** si dos versiones tienen la misma `FECHA_ACT` y distinto estado en el mismo archivo (hoy no ocurre); si una cancelacion llega en el archivo de otro dia con un `ID_OPERACION` reutilizado.

### D-07. Archivo MX truncado (registro de control no cuadra)
- **Contexto:** `trx_mx_20260722.csv` declara 793 filas / 288.390,50 MXN y trae 570 / 176.762,50.
- **Opciones:** (a) cuarentena del archivo completo y no publicar el dia; (b) publicar lo recibido marcando el dia como incompleto y alertar.
- **Decision (aprobada):** (b). Las 570 filas son validas; descartarlas empeora la cifra. El dia/pais queda en `gold.completitud_carga` y la regla `MX_TRL_NO_CUADRA` aparece en la calidad de la corrida. Cuando llegue el archivo completo (re-entrega con otro nombre), se ingiere y el estado vigente por `ID_OPERACION` lo absorbe sin duplicar.
- **Consecuencias:** gold no es "definitivo" para ese dia; Finanzas debe leer `completitud_carga`.

### D-08. Homologacion de lineas de negocio de MX (supuesto aprobado)
`Recargas Tiempo Aire` -> Recargas; `Pago de Servicios` -> Recaudos; `Tarjetas de Regalo` -> Pines y entretenimiento; `Corresponsalia` -> Corresponsalia bancaria; `Movilidad` -> Movilidad; `Telecomunicaciones` (producto inactivo) -> Recaudos. Vive en `conf/homologaciones.yaml`; una linea que no exista en la taxonomia oficial queda NULL y la transaccion va a cuarentena (`TRX_LINEA_SIN_HOMOLOGAR`). Pendiente: validacion formal con Gobierno de Datos.

### D-09. Catalogo de productos versionado
Se usa la version mas reciente de cada producto. Supuesto: una nueva version de catalogo aplica tambien a transacciones pasadas (no hay historia de limites/comisiones). El SKU de MX se resuelve por vigencia (`vigente_desde`/`vigente_hasta`) a la fecha de la transaccion. Si Producto cambiara limites con frecuencia, el catalogo deberia tratarse como SCD2.

### D-10. Comision nula: imputar desde el catalogo
- **Contexto:** 251 trx CO (213 efectivas) con `comision` nula.
- **Opciones:** (a) tratar como 0 (subreporta ingreso); (b) cuarentena (pierde valor y conteo); (c) imputar con la regla del catalogo.
- **Decision:** (c) con bandera `comision_imputada`. En todos los registros con comision de productos del catalogo, la comision coincide al 100 % con la regla (fija o % del valor), asi que la imputacion reproduce lo que el core habria calculado. La regla `TRX_COMISION_IMPUTADA` (advierte) lo hace visible.

### D-11. Tipos de dato: montos y fechas
- **Montos:** `DECIMAL(18,2)` desde el texto de origen, nunca `float/double`. Un `double` no representa exactamente valores como 0,1 y la suma de miles de comisiones acumula error; en cifras de Finanzas un centavo de diferencia invalida la conciliacion contra el TRL o la contabilidad. 18 digitos cubren montos COP de hasta 10^16.
- **Fechas:** se guardan dos: `fecha_hora_local` (hora de pared del pais) con `fecha_negocio = DATE(fecha_hora_local)`, y `fecha_hora_utc` (instante). La sesion de Spark corre en UTC. Riesgo evitado: tomar la fecha en UTC (o en la zona del servidor) mueve de dia el 19,3 % de las transacciones de CO (las de 19:00 a 23:59).
- **MX:** `dd/MM/yyyy HH:mm:ss` es hora local; el ISO con offset (`-06:00`) se convierte a `America/Mexico_City`.

### D-12. Llave y grano de silver.transacciones
Grano: una fila por transaccion con su estado vigente. Llave global `transaccion_id = '<pais>-<id_origen>'` (`CO-81000746`, `MX-5200524`): unica entre paises, legible y estable (no depende de un secuencial generado por el pipeline). Particionada por `fecha_negocio` (en produccion ~2,1 M filas/dia -> particiones de ~100-200 MB; en Databricks se preferiria liquid clustering por `fecha_negocio, pais`).

---

## Calidad

### D-13. Reglas declarativas en un solo lugar
`conf/reglas_calidad.yaml`: cada regla es una condicion SQL (verdadera = incumple) sobre una etapa del pipeline, con severidad:
- **cuarentena:** el registro no puede interpretarse (fecha/monto/estado/producto ilegible): sale a `control.cuarentena` con el motivo y el registro completo en JSON.
- **advierte:** el registro es interpretable; se cuenta en `control.calidad_corridas`. Con `efecto: excluir_oficial` queda en silver pero fuera de las cifras oficiales (pruebas, montos fuera de limites, borradas). Con `efecto: dia_incompleto` marca el dia en `gold.completitud_carga`.
- **bloquea:** umbral de cuarentena por fuente (`cuarentena_max_pct`, 2 %): si se supera, la corrida falla antes de publicar gold.

Las cifras de los hallazgos se mantienen en silver (con banderas) en lugar de borrarse: ningun registro se descarta sin medirlo.

---

## Respuestas a las preguntas de criterio (Nivel 1)

**1. ¿Que problema de calidad tiene mas impacto en las cifras de Finanzas y como lo cuantificaste?**
Los montos centinela fuera de los limites del catalogo: 10 transacciones efectivas en CO suman 31.849.999.991 COP (74,1 % del valor bruto de CO) y 10 en MX suman 9.000.043,91 MXN (36 % del monto bruto de MX). Se cuantifico recalculando el valor de las efectivas con y sin la regla de limites (`scripts/perfilado_impacto.py`). Le siguen el `MONTO` con `$` en MX (22 % del monto si se castea directo) y el estado vigente mal elegido en CO (primer evento en vez del ultimo: -14 % de efectivas).

**2. ¿Como definiste el estado vigente de una transaccion en cada pais? ¿En que casos podria fallar?**
CO: ultimo evento por `source.lsn` tras quitar tombstones y duplicados; borrado = eliminada (D-04). MX: ultima fila por `ID_OPERACION` segun `FECHA_ACT` (D-06). Fallaria en CO ante un snapshot/re-sincronizacion de Debezium o reinicio del LSN; en MX si un reverso llegara solo en un archivo posterior con `FECHA_ACT` igual o anterior, o si se reutilizan `ID_OPERACION`.

**3. ¿Que hiciste con los registros que no pudiste interpretar y por que?**
Van a `control.cuarentena` con la regla incumplida y el registro completo (en bronze siguen intactos): 48 filas MX con `MONTO` nulo, mas cualquier linea mal formada o con fecha/estado/producto ilegible. No se imputan porque no hay de donde inferir el valor sin inventarlo, y no se borran porque deben poder revisarse y re-procesarse si el origen los corrige. Los registros interpretables pero no oficiales (pruebas, fuera de limites, borrados) no son cuarentena: quedan en silver con `excluir_oficial = true`.

**4. ¿Que tipo de dato elegiste para montos y fechas y que riesgo evitaste?**
Ver D-11: `DECIMAL(18,2)` (evita error de redondeo binario y descuadres contra el TRL) y fecha de negocio calculada en hora local del pais con la sesion en UTC (evita mover de dia el 19,3 % de las transacciones de CO).

---

## Lectura de las consultas R1.5 (`resultados/consultas_sql/`)

**a) Top 10 comercios por ingreso en julio, por pais.** Los primeros lugares de ambos paises son los
supermercados (segmento Supermercado: 4 de 10 en CO y 3 de 10 en MX), con ~1.600 transacciones efectivas
en el mes cada uno. Segmento y ciudad son los del ultimo snapshot del CRM. El comercio 10000578 aparece como
"Minimercado San Rafael" con segmento Drogueria: cambio de segmento en el CRM durante el periodo (caso que
resuelve el SCD2 del Nivel 3).

**b) Tasa de reverso** = `reversadas / (efectivas + reversadas)`: de las transacciones que llegaron a
aprobarse, que proporcion se anulo. Las rechazadas y pendientes no entran porque nunca pudieron reversarse.
CO entre 0,84 % (Pines) y 1,40 % (Giros); MX entre 0,85 % (Movilidad) y 0,99 % (Recaudos).

**c) Mayor caida frente al promedio del mismo dia de la semana.**
- **MX, miercoles 22/07/2026: -31,8 %** (567 trx vs 830,75). No es una caida de la operacion: es el archivo
  truncado (el TRL declara 793 filas y llegaron 570). 570 + 223 faltantes ≈ el promedio. El dia esta marcado
  en `completitud_carga`.
- **CO, martes 07/07/2026: -22,8 %** (997 trx vs 1.292). La caida se concentra entre las 14:00 y las 19:59
  (-38 % a -60 % por hora) y afecta a todos los canales y productos por igual; la manana y la noche son
  normales (`docs/detallado/analisis_caida.txt`). Las 4 cargas CDC de 6 horas del dia llegaron completas.
  Lo mas probable es una **indisponibilidad parcial de la plataforma transaccional o del autorizador en la
  tarde** (no un problema de ingesta). Hay que confirmarlo con Operaciones.

**d) Comercios activos en el CRM sin transacciones en julio:** 3 comercios (1 CO, 2 MX), todos afiliados
hace anos. Candidatos a gestion comercial (inactividad) o a revisar si el estado del CRM esta desactualizado.

## Registro de incidencias del desarrollo
- **Cache de Spark entre olas.** Al procesar `ola_1` y `ola_2` en la misma sesion (`--todas`), un DataFrame
  cacheado por el motor de calidad en la primera ola se reutilizo en la segunda: los comercios que entraron
  al CRM en julio aparecian como "sin CRM" (2.038 trx marcadas vs 600 reales). Se detecto al contrastar el
  conteo de la regla `TRX_COMERCIO_SIN_CRM` con el perfilado. Las cifras de gold no estaban afectadas (no usan
  esa bandera). Correccion: `spark.catalog.clearCache()` al inicio y fin de silver y de cada corrida.
- **Dos corridas simultaneas.** Dos procesos del pipeline escribieron a la vez sobre el mismo volumen local:
  `ConcurrentAppendException` de Delta y una tabla de control a medio crear. Delta protege cada commit, pero no
  coordina un pipeline completo. Correccion: candado de corrida en `storage_root` (local); en Databricks el
  Job se configura con `max_concurrent_runs = 1`. Ademas, si la bitacora falla al guardar, ya no oculta el
  error original.

## Supuestos
- S-01. La landing de cada ola contiene solo lo que llego en su ventana; los archivos no se modifican despues de llegar.
- S-02. Comercio de prueba = IDs listados en config (`99990001-3` CO, `999999` MX); producto de prueba = `TST-001`. El CRM no los marca.
- S-03. Fechas `dd/MM/yyyy` del CRM son dia/mes (valores como `26/12/2019` lo confirman).
- S-04. "Comercio activo en el CRM" (R1.5 d) = estado ACTIVO en el ultimo snapshot de julio (2026-07-27).
- S-05. Los montos de consulta de saldo (`CB-CSA`, valor 0) son validos: el catalogo define limites 0-0.
- S-06. Atributos de comercio en R1.5 a) = ultimo snapshot (el analisis "al momento de la transaccion" es Nivel 3).
