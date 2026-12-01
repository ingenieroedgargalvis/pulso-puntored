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

## Nivel 2: incrementalidad y modelo

### D-14. Silver incremental: recalcular las llaves afectadas y aplicar con MERGE
- **Contexto:** la segunda corrida debe procesar solo lo nuevo y dar el mismo resultado que una carga
  completa, con cambios de CO desordenados, duplicados entre olas y borrados.
- **Opciones:**
  (a) MERGE del "ultimo evento del lote" con guarda `s.lsn > t.lsn`;
  (b) guardar los cambios (eventos CO / registros MX) y, para cada transaccion tocada, recalcular su estado
  vigente con todos sus cambios y aplicar el resultado con MERGE;
  (c) reconstruir silver completo en cada corrida.
- **Decision:** (b). (a) falla cuando un borrado llega antes que la creacion (no hay fila destino que
  marcar y la creacion posterior, con lsn menor, reviviria la transaccion) y cuando cambian datos de
  referencia. (c) es correcto pero su costo crece con la historia (en produccion ~2 M trx/dia).
- **Como funciona:** lote = filas de bronze de archivos que no estan en `control.archivos_procesados_silver`
  -> eventos unicos a `silver.co_eventos` (llave `trx_id, lsn`, MERGE insert-if-not-exists) y lineas a
  `silver.mx_registros` (`_archivo, _hash_linea`) -> estado vigente de las llaves del lote con todos sus
  cambios -> calidad -> `MERGE` a `silver.transacciones`: actualiza, inserta, o **borra** si la version
  nueva cae en cuarentena; guarda `s.orden_cambio >= t.orden_cambio` como defensa.
- **Reproceso total** (sobrescribe): primera corrida, catalogo nuevo (cambian lineas/limites/comisiones de
  transacciones ya cargadas) o `--reproceso-total`.
- **Comercios tardios:** si llegan snapshots nuevos del CRM, las filas con `comercio_en_crm = false` cuyo
  comercio ya aparece se corrigen (MERGE) y se les quita la advertencia.
- **Que no resuelve:** un archivo re-entregado con el mismo nombre y contenido distinto (D-05); cambios de
  catalogo con vigencia historica (D-09); el costo de `co_eventos` crece con la historia (en Databricks:
  liquid clustering por `trx_id` y retencion/compactacion).

### D-15. Gold por fechas afectadas
Silver entrega las fechas de negocio de las transacciones recalculadas (fecha anterior y nueva). Solo esas
fechas se reescriben en `gold.ventas_diarias` y `gold.fact_transacciones` con `replaceWhere` (atomico: la
fecha nunca queda a medio escribir). Dimensiones, `ventas_mensual` y `completitud_carga` son pequenas y se
reconstruyen. Ejemplo real: la ola 2 trae 45 eventos sobre 43 transacciones de junio; se recalculan esas
fechas de junio, no el mes completo.

### D-16. Modelo estrella (detalle en `docs/modelo_dimensional.md`)
Hecho `gold.fact_transacciones` con grano = transaccion en su estado vigente, llave `transaccion_id`;
dimensiones fecha, pais, comercio (llave duradera `pais-comercio_id`, miembros inferidos), producto (con
la linea corporativa) y canal homologado. Se incluyen transacciones no oficiales con banderas
(`es_oficial`, `es_efectiva`) para que Riesgo vea reversos, rechazos y pruebas.

### D-17. Pruebas
- Unitarias (`tests/test_normalizar.py`, `tests/test_transacciones.py`): parseo de montos/fechas/zonas,
  homologacion, estado vigente CO (orden por lsn, duplicados, tombstones, borrados) y MX (BOM, TRL,
  FECHA_ACT, SKU por vigencia), normalizacion del CRM.
- Integracion (`tests/test_incremental.py`): landing sintetica de 2 olas con cada caso borde del perfilado;
  ola_1 -> ola_2 en corridas separadas vs ambas en una sola corrida: silver y gold identicos fila a fila,
  mas el resultado esperado de cada caso.
- Idempotencia (`tests/test_idempotencia.py`): re-ejecutar ola_2 y forzar reproceso total no cambian nada.
- Sobre datos reales: `scripts/verificar_incremental.py` -> `resultados/verificacion_incremental.csv`.

## Respuestas a las preguntas de criterio (Nivel 2)

**1. ¿Por que ese mecanismo de incrementalidad y que no resuelve?**
Dos niveles. Bronze: por archivo (`control.archivos_ingestados`), porque la landing entrega archivos
inmutables con nombre unico y es el equivalente local de Auto Loader. Silver: por llave afectada (D-14),
porque el estado vigente depende de todos los cambios de una transaccion y estos llegan desordenados y
repartidos entre olas; recalcular solo las llaves tocadas da el mismo resultado que la carga completa sin
recorrer la historia. No resuelve: archivos re-entregados con el mismo nombre, cambios de catalogo
retroactivos sin vigencia, ni un retroceso del LSN (re-snapshot de Debezium) que requiere reproceso total.

**2. ¿Que campo usas para ordenar los cambios de Colombia y por que no otro?**
`source.lsn`: posicion del commit en el WAL de PostgreSQL, unica y monotona para la base origen.
`kafka_ts` mide la llegada a Kafka (reintentos y particiones la desordenan: 237 trx con orden distinto,
173 con estado final equivocado); `offset` solo ordena dentro de una particion; `updated_at` tiene
resolucion de segundo y empata dentro de una transaccion de la base (128 casos).

**3. ¿Que reglas bloquean la publicacion y cuales no? ¿Quien deberia decidirlo?**
Bloquea: el umbral de cuarentena por fuente y corrida (> 2 % de lo leido **y** al menos 20 registros):
indica un cambio de formato o una falla de origen, y publicar cifras con un hueco grande es peor que
publicar tarde. El minimo de registros evita que un solo registro malo en un lote pequeno detenga la
publicacion (lo descubrieron las pruebas: 1 de 8 lineas = 12,5 %). Lo bloqueado no se pierde: las fechas
que silver cambio quedan en `control.gold_pendiente` y la siguiente corrida exitosa las publica
(`tests/test_bloqueo.py`). No bloquean:
registros individuales ilegibles (cuarentena), pruebas, fuera de limites, borrados (excluidos de lo
oficial pero medidos) y el archivo con TRL que no cuadra (se publica marcado como incompleto, D-07).
El umbral y la severidad de cada regla los decide el **dueno del dato de negocio** (Finanzas para cifras
oficiales) con Gobierno de Datos; ingenieria propone y opera. Por eso viven en `conf/reglas_calidad.yaml`
y no en el codigo.

**4. ¿Cual es el grano de tu hecho y que preguntas no puede responder tu modelo?**
Una fila por transaccion en su estado vigente. No responde: la historia de estados ni el tiempo hasta un
reverso, los reversos por fecha en que ocurrieron (cuentan en la fecha original), totales en una sola
moneda, atributos del comercio al momento de la transaccion (Nivel 3) ni detalle de clientes (datos
hasheados). Detalle en `docs/modelo_dimensional.md`.

## Nivel 3: historia, correcciones tardias, idempotencia y observabilidad

### D-18. SCD2 de comercios con llave duradera en el hecho
- **Contexto:** Comercial necesita analizar con los atributos que tenia el comercio cuando transacciono y con
  los actuales. El CRM llega como foto semanal con ~1.000 comercios por semana con cambios solo de formato.
- **Opciones:** (a) guardar `comercio_sk` de la version vigente en el hecho al cargarlo; (b) guardar la llave
  duradera `comercio_key` y resolver la version al consultar (`gold.v_fact_comercio`, join por rango de vigencia).
- **Decision:** (b). Un cambio del CRM con vigencia retroactiva (`actualizado_en` a mitad de la semana
  anterior) obligaria en (a) a reescribir transacciones ya publicadas en cada snapshot. Con (b) el hecho no
  se toca y la dimension (pequena) se reconstruye completa y determinista en cada corrida.
- **Deteccion de cambios:** hash de `nombre_comercial, documento_tributario, segmento, ciudad, region, estado,
  plan_comision` sobre texto normalizado (mayusculas, sin tildes ni puntuacion, alias de ciudad, NIT sin DV).
  Nueva version solo si el hash cambia respecto al snapshot anterior del comercio. `fecha_afiliacion` es tipo 1.
- **Vigencia:** primera version desde 1900-01-01 (el primer estado conocido aplica hacia atras); siguientes
  desde `actualizado_en` cuando cae entre los dos snapshots (100 % de los cambios reales en los datos), si no
  desde la fecha del snapshot. `vigente_hasta` exclusivo; `es_actual`.
- **Consecuencias:** el join por rango cuesta en consultas grandes (en Databricks se puede materializar
  `comercio_sk` en una tabla derivada por mes cerrado). Un comercio que desaparece de la foto no se cierra
  (no ocurre en los datos; se reportaria como alerta).

### D-19. Correcciones tardias (R3.2)
Silver informa las fechas de negocio de cada transaccion recalculada (la anterior y la nueva). Gold
reescribe solo esas fechas con `replaceWhere`. Las fechas quedan en `control.gold_pendiente` hasta que gold
termina, asi un bloqueo o una falla no deja cambios sin publicar. Cuando una fecha ya publicada cambia, la
alerta `CIFRAS_PUBLICADAS_CAMBIARON` le dice a Finanzas cuantas transacciones y cuanto valor se movio por
dia y pais.

### D-20. Idempotencia (R3.3)
Tres mecanismos: bronze registra cada archivo (re-ejecutar no lo vuelve a cargar y, si una corrida murio a
mitad, borra las filas del archivo antes de anexar); silver procesa archivos pendientes y los cambios se
insertan solo si su llave no existe (`trx_id, lsn` / `archivo, linea`); el estado vigente se recalcula desde
todos los cambios, asi que aplicarlo dos veces da lo mismo. Prueba: `tests/test_idempotencia.py`
(re-ejecutar ola_2 y forzar reproceso total no cambian ninguna tabla).

### D-21. Observabilidad y alertas (R3.4)
`control.bitacora_corridas` registra por corrida y paso (y por fuente en bronze y silver) filas leidas,
escritas y en cuarentena, inicio, fin, duracion y estado; se exporta a `resultados/bitacora_corridas.csv`.
Las alertas se declaran en `conf/alertas.yaml` y se evaluan al final de cada corrida (`control.alertas`,
`resultados/alertas.csv`):

| Alerta | Que detecta | A quien | Umbral |
|---|---|---|---|
| CORRIDA_FALLIDA | Error en cualquier paso | Ingenieria de guardia (PagerDuty) | Siempre |
| CORRIDA_BLOQUEADA_CALIDAD | Cuarentena sobre el umbral de publicacion | Ingenieria de guardia | > 2 % y >= 20 registros |
| DIA_INCOMPLETO | Registro de control que no cuadra | Finanzas + equipo Plataforma MX | Cualquier diferencia |
| CIFRAS_PUBLICADAS_CAMBIARON | Correcciones tardias sobre fechas ya publicadas | Finanzas | >= 1 trx efectiva por dia/pais |
| CAIDA_VOLUMEN | Dia muy por debajo del mismo dia de la semana | Operaciones y Riesgo | caida >= 20 % (con >= 3 dias de referencia) |
| CUARENTENA_ELEVADA | Cuarentena anormal sin llegar a bloquear | Ingenieria | > 0,5 % de lo leido |
| DURACION_ANOMALA | Corrida mucho mas lenta (volumen, cluster) | Ingenieria | > 2x la mediana |

Criterio: alertar a quien puede actuar. Finanzas no recibe fallas tecnicas; ingenieria no recibe cada
correccion tardia. Con los datos reales (`resultados/alertas.csv`): `CAIDA_VOLUMEN` marca CO 07/07 (-22,7 %,
falla de la tarde) y MX 07/22 (-31,4 %, archivo truncado); `DIA_INCOMPLETO` avisa a Finanzas y a Plataforma
MX del 22/07 (793 filas esperadas, 570 recibidas); y la ola 2 dispara `CIFRAS_PUBLICADAS_CAMBIARON` con los
9 dias de junio (CO, 22 al 30) que cambiaron por reversos y aprobaciones tardias: -10 efectivas, +25
reversadas y -3.687.000,00 COP de valor. En la ola 1, `CAIDA_VOLUMEN` tambien marco CO
23/06 (-21,1 %) con solo cuatro martes de referencia; con el mes completo el dia queda por debajo del umbral,
por eso la alerta exige un minimo de dias de referencia y el umbral es configurable.

## Databricks sobre AWS

### D-22. Infraestructura con Terraform, workspace serverless y aislamiento por modo ISOLATED
- **Contexto:** se despliega en una cuenta de prueba de Databricks (us-east-1) que ya tiene otro workspace
  del mismo ejercicio con su propio bucket y rol (`rol-databricks-pulso`). El entorno nuevo debe quedar
  separado y reproducible.
- **Opciones:** (a) crear todo a mano en las consolas; (b) Terraform; (c) Databricks Asset Bundles.
  Tipo de workspace: clasico (VPC + NAT en AWS) o serverless.
- **Decision:** (b) Terraform para la infraestructura (`infra/terraform/`, dos modulos: workspace con el
  proveedor de cuenta y datos con el de workspace). Asset Bundles quedan para el Job y el codigo (fase
  siguiente). Workspace **serverless**: sin VPC ni NAT, el computo se paga en DBU de los creditos.
- **Aislamiento:** Unity Catalog admite un metastore por region, asi que ambos workspaces lo comparten. La
  storage credential, la external location y los catalogos se crean en modo `ISOLATED` (solo el workspace
  nuevo los ve) con nombres propios (`pulso-v2-*`, `pulso_*`); el bucket y el rol IAM son nuevos.
- **Catalogos:** uno por capa (`pulso_bronze`, `pulso_silver`, `pulso_gold`, `pulso_control`) con
  almacenamiento administrado en el bucket del proyecto (`uc/<capa>`), no en el almacenamiento por defecto
  del workspace: los datos quedan en la cuenta de AWS del proyecto.
- **Landing como volumen externo** (`/Volumes/pulso_bronze/pulso/landing` sobre `s3://<bucket>/landing/`)
  en lugar de leer `s3://` directo: el computo serverless usa Spark Connect, sin `sparkContext` ni JVM, y
  hoy `archivos.listar` y `run.olas_disponibles` listan con el FileSystem de Hadoop por la JVM. Sobre
  `/Volumes` se puede listar con `os.walk`, que tambien funciona en local: el cambio de codigo es uno solo
  para ambos entornos (hecho en `archivos.py` y `run.olas_disponibles`).
- **Otras diferencias de serverless resueltas en codigo o configuracion:** `df.cache()` y
  `spark.catalog.clearCache()` no estan permitidos (`spark.cachear` y `spark.limpiar_cache` los omiten
  solo ante `NOT_SUPPORTED_WITH_SERVERLESS`; cambia el rendimiento, no el resultado); ANSI viene activado y haria fallar
  los casts invalidos que hoy dan NULL y van a cuarentena, por eso `spark.sql.ansi.enabled: false` en ambos
  entornos.
- **Empaquetado como wheel.** El primer intento ejecutaba archivos sincronizados en `/Workspace`
  (`spark_python_task`); serverless fallo de forma intermitente al leerlos (`OSError: [Errno 5]` en el script
  y luego en `src/pulso/__init__.py`). Ahora el bundle construye un wheel (`pyproject.toml`: `src/pulso` +
  SQL + `conf/` empaquetado como `pulso.conf`, una sola copia de la configuracion), lo sube al volumen
  `pulso_control.pulso.artefactos` y el Job usa `python_wheel_task` con el entry point `pulso` (=
  `pulso.run.main`). En Docker nada cambia: se sigue usando `PYTHONPATH=/work/src` y `conf/` del repositorio.
- **Resultado de la primera corrida en Databricks** (`databricks bundle run pulso_pipeline`, `--todas`,
  6,6 min de punta a punta: ola_1 185 s, ola_2 163 s): mismos archivos y filas por fuente en bronze que en
  Docker (ola_1: 120/29/5/1/1/1 archivos; ola_2: 129/32/4), ola_2 en modo incremental, gold con 671 filas
  diarias, 4 mensuales y 2.193 versiones de comercio, y las mismas alertas (`DIA_INCOMPLETO` MX 22/07,
  `CIFRAS_PUBLICADAS_CAMBIARON` 9 dias / +25 reversadas / -3.687.000, `CAIDA_VOLUMEN` CO 23/06, CO 07/07 y
  MX 22/07). Cambios de codigo necesarios: ninguno en la logica; solo listado de archivos, cache y empaquetado.
  Los CSV exportados en `/Volumes/pulso_gold/pulso/resultados` son identicos (linea a linea, sin importar el
  orden) a los de Docker en `gold_ventas_diarias`, `gold_ventas_mensual`, `completitud_carga`, `scd2_resumen`,
  `scd2_diagnostico`, R1.5 b y R3.1.
- **Consecuencias:** la configuracion es reproducible y se destruye con `terraform destroy`; el estado de
  Terraform es local (en un equipo de produccion iria a un backend S3 con bloqueo en DynamoDB).

## Respuestas a las preguntas de criterio (Nivel 3)

**1. ¿Por que tu SCD2 no genera versiones falsas? ¿Que columnas participan?**
Porque compara un hash de las columnas de negocio NORMALIZADAS entre snapshots consecutivos del mismo
comercio: alias de ciudad (`Bogota`/`Bogota D.C.`/`bogota dc`, `CDMX`/`Cd. de Mexico`), NIT con y sin digito
de verificacion, mayusculas, tildes, puntos y espacios no cambian el hash. Participan `nombre_comercial,
documento_tributario, segmento, ciudad, region, estado, plan_comision`; `fecha_afiliacion` no (es inmutable y
viene en tres formatos) y `actualizado_en` tampoco (se usa solo para la vigencia). Resultado con los datos
reales (`resultados/scd2_resumen.csv`, `scd2_diagnostico.csv`): 1.965 comercios, 177 con cambios reales y
2.176 versiones; comparando valores crudos habrian salido 6.569 versiones, es decir **4.393 versiones falsas
evitadas** (67 %). Efecto en el analisis (`consultas_sql/r3_1_segmento_historico_vs_actual.csv`): en julio, 160
transacciones de CO eran de comercios que entonces eran Minimercado; con atributos actuales ese segmento
pierde 264.908,50 COP de ingreso.

**2. Llega un reverso de hace nueve dias. ¿Que recalcula tu pipeline exactamente?**
(1) Bronze carga solo el archivo nuevo. (2) Silver inserta el evento en `co_eventos` y recalcula el estado
vigente SOLO de esa transaccion (con todos sus eventos, ordenados por `lsn`); el MERGE actualiza esa fila a
REVERSADA, que conserva su fecha de negocio original (hace nueve dias). (3) La fecha afectada (esa, y la
nueva si cambiara) se anota en `control.gold_pendiente`. (4) Gold reescribe con `replaceWhere` esa fecha en
`ventas_diarias` y `fact_transacciones`; `ventas_mensual` se reconstruye (es pequena). (5) Se dispara
`CIFRAS_PUBLICADAS_CAMBIARON` con el cambio (-1 efectiva, +1 reversada, valor). Nada mas se recalcula.

**3. ¿Que haria tu pipeline si un comercio aparece en transacciones antes que en el CRM?**
La transaccion no se descarta ni va a cuarentena: entra a silver con `comercio_en_crm = false` y la
advertencia `TRX_COMERCIO_SIN_CRM`, y en gold el comercio es un miembro inferido (`es_inferido`,
"NO IDENTIFICADO EN CRM") para que el hecho no pierda la llave. Cuando llega el snapshot que lo trae, la
siguiente corrida reconstruye la dimension (la primera version vale desde 1900-01-01, asi que cubre las
transacciones anteriores al snapshot) y corrige la bandera en silver (en los datos reales: 44 transacciones
en la ola 2, p. ej. `10000004`, afiliado el 21/07 y en el CRM desde el 27/07).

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
- **Cambios de silver que no llegaban a gold.** Con silver incremental, si una corrida se bloqueaba (umbral)
  o fallaba despues del MERGE de silver y antes de gold, esas fechas no se volvian a recalcular (los archivos
  ya estaban procesados). Correccion: `control.gold_pendiente` acumula las fechas afectadas y solo se limpia
  cuando gold termina. Prueba: `tests/test_bloqueo.py`.
- **Umbral ruidoso en lotes pequenos.** La primera ejecucion de pytest bloqueo todas las corridas de la
  landing sintetica (1 registro de 8 = 12,5 %). Se agrego `cuarentena_min_registros`.
- **Alerta de cifras publicadas que no veia todos los cambios.** Solo comparaba transacciones efectivas: un
  reverso tardio y una aprobacion tardia el mismo dia se compensaban y el reverso no se avisaba (la alerta
  mostraba 22 reversos de los 25 que trae la ola 2). Ahora cuenta cambios en efectivas, reversadas o valor.

## Supuestos
- S-01. La landing de cada ola contiene solo lo que llego en su ventana; los archivos no se modifican despues de llegar.
- S-02. Comercio de prueba = IDs listados en config (`99990001-3` CO, `999999` MX); producto de prueba = `TST-001`. El CRM no los marca.
- S-03. Fechas `dd/MM/yyyy` del CRM son dia/mes (valores como `26/12/2019` lo confirman).
- S-04. "Comercio activo en el CRM" (R1.5 d) = estado ACTIVO en el ultimo snapshot de julio (2026-07-27).
- S-05. Los montos de consulta de saldo (`CB-CSA`, valor 0) son validos: el catalogo define limites 0-0.
- S-06. Atributos de comercio en R1.5 a) = ultimo snapshot (el analisis "al momento de la transaccion" es Nivel 3).
