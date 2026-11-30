# Hallazgos de calidad de datos

Fuente de las cifras: perfilado exploratorio sobre `ola_1` + `ola_2` (scripts en `scripts/perfilado*.py`, salidas completas en `docs/detallado/`).
Las cifras de impacto son sobre **transacciones efectivas** (estado final APROBADA) antes de aplicar la regla en cuestion. Las cifras oficiales salen de `gold`.

Base de referencia:
- CO: 98.419 eventos CDC, 80.410 transacciones distintas; 70.035 APROBADA finales con valor bruto 42.958.530.291 COP.
- MX: 52.886 filas, 52.477 operaciones distintas; 46.296 APROBADA finales con monto bruto 24.938.228,91 MXN.

Severidad: **B** = bloquea publicacion, **Q** = cuarentena del registro, **A** = advierte (se carga y se reporta), **N** = se normaliza (no es error del registro).

## Mayor impacto en cifras de Finanzas

| # | Hallazgo | Fuente | Magnitud | Impacto si no se trata | Decision | Sev. |
|---|----------|--------|----------|------------------------|----------|------|
| H1 | Montos centinela fuera de limites del catalogo (`99999999`, `9999999999`, `1250000000`) | CO | 17 eventos; 10 trx efectivas | **+31.849.999.991 COP = 74,1 % del valor bruto CO** | Se conservan en silver con `motivo_invalidez`; excluidas de cifras oficiales | A |
| H2 | Monto centinela `999999.99` y montos fuera de limites | MX | 10 trx efectivas | **+9.000.043,91 MXN = 36 % del monto bruto MX** | Igual que H1 | A |
| H3 | `MONTO` como texto con `$` y separador de miles (`$1,024.50`) desde el archivo del 15/07 | MX | 13.530 trx efectivas (17 archivos, 15/07–31/07) | Un cast directo deja nulo **22,2 % del monto MX** (5.525.286,49 MXN) | Parser tolerante: quitar `$` y `,` | N |
| H4 | Mensajes Kafka duplicados (mismo `partition`/`offset`, mismo `lsn`) | CO | 1.032 eventos (1,05 %) | +804 trx y +125.515.300 COP | Deduplicar por (`trx_id`, `source.lsn`) | N |
| H5 | Eventos fuera de orden: orden por `kafka_ts` ≠ orden por `lsn` en 237 trx; por `offset` en 78; por `updated_at` en 128 (empates) | CO | 42 trx tienen un evento posterior que llego en un archivo anterior | 173 trx quedarian con estado vigente equivocado si se ordena por `kafka_ts` | Estado vigente = evento con mayor `source.lsn` | N |
| H6 | Estado vigente: tomar el primer evento en vez del ultimo | CO | 16.774 trx con >1 evento | 60.259 efectivas en vez de 70.035 (-14 %) | Ultimo por `lsn` (ver H5) | — |
| H7 | `ESTATUS` con variantes (`Aprobada`, `approved`, `declined`, `pending`, `Cancelada`) | MX | 1.212 filas | Se pierden 1.058 trx efectivas si se compara literal | Diccionario de homologacion en config; `CANCELADA` → `REVERSADA` | N |
| H8 | Archivo truncado `trx_mx_20260722.csv`: TRL dice 793 filas / 288.390,50; llegan 570 / 176.762,50 | MX | 223 filas, 111.628 MXN | Dia 22/07 MX subreportado ~28 % | Se carga lo recibido, el dia queda marcado `incompleto` y se alerta. No se inventan filas | B* |
| H9 | Correcciones tardias: eventos de ola_2 sobre trx de junio | CO | 45 eventos; 43 trx con estado final en ola_2 (25 REVERSADA); 29 fechas de junio afectadas | Junio cambia al procesar ola_2 | Recalcular solo fechas de negocio afectadas (R3.2) | A |
| H10 | Borrados (`op=d`) con tombstone asociado | CO | 129 borrados (100 % con tombstone); 107 estaban APROBADA | +1.271.400 COP | La trx deja de estar vigente (`eliminada=true`), excluida de gold. Tombstones solo en bronze | N |

\* B a nivel del **dia/pais** afectado, no de toda la corrida. Ver DECISIONES.md.

## Resto de hallazgos

### Colombia (CDC)
| # | Hallazgo | Magnitud | Decision | Sev. |
|---|----------|----------|----------|------|
| C1 | Transacciones de prueba: producto `TST-001` en comercios `99990001-3` (no estan en CRM ni en catalogo) | 293 eventos; 123 trx efectivas; 123.000 COP | Excluir de cifras oficiales (`es_prueba=true`), identificados por lista en config | A |
| C2 | `comision` nula | 301 eventos / 251 trx (213 efectivas) | Imputar desde el catalogo con `comision_imputada=true`. Justificacion: en todos los eventos con comision de productos del catalogo (CO y MX), la comision coincide al 100 % con la regla del catalogo (fija o % del valor). Impacto 242.992 COP | A |
| C3 | `valor = 0` | 1.828 eventos, todos `CB-CSA` (consulta de saldo) | No es error: el catalogo define limites 0–0 y comision fija 150 | — |
| C4 | Actualizacion sin evento de creacion | 3 trx (ola_2, archivos 27/07 y 31/07) | Se acepta: `after` trae la fila completa | A |
| C5 | Comercios sin ningun registro en el CRM | 10 comercios reales (+3 de prueba); 534 trx (0,66 % de las trx CO) | Se conserva la trx; comercio a miembro "no identificado" de la dimension | A |
| C6 | `fecha_trx` en hora local: validado, `fecha_trx = created_at(UTC) - 5h` en el 100 % | — | Fecha de negocio = `fecha_trx`. Usar la fecha UTC cambiaria el dia del 19,3 % de los eventos | — |
| C7 | Datos personales: `documento_cliente` (26,8 % no nulo) y `referencia` | — | Solo en bronze; en silver se enmascaran (hash) | — |
| C8 | Transacciones que terminan en `PENDIENTE` | 85 trx | No son efectivas; se reportan como pendientes | — |
| C9 | Llegada tardia (fecha_carga − fecha_trx > 7 dias) | 107 eventos | Cubierto por H9 | — |

### Mexico
| # | Hallazgo | Magnitud | Decision | Sev. |
|---|----------|----------|----------|------|
| M1 | BOM UTF-8 al inicio del archivo (rompe el nombre de la primera columna) | 15 archivos (30/06–14/07, todos de ola_2) | Leer con `utf-8-sig` / limpiar nombre de columna | N |
| M2 | Formato de fecha ISO 8601 con offset (`2026-07-31T09:36:11-06:00`) en vez de `dd/MM/yyyy HH:mm:ss` | 1.212 filas (archivo 31/07) | Parser con ambos formatos; si no parsea → cuarentena | N |
| M3 | `ID_COMERCIO` sin formato `MX-NNNNNN` (solo digitos `4540`, minusculas `mx-004002`) | 1.641 solo digitos + al menos 144 en minusculas (2.190 filas en total fuera de formato) | Normalizar a id numerico | N |
| M4 | `CANAL` con mayusculas/minusculas y espacios (`App`, `tpv `) | 5.130 filas | `trim` + `upper` antes de homologar | N |
| M5 | `ID_OPERACION` repetido dentro del mismo archivo | 409 ids: 311 filas identicas, el resto difiere solo en formato (M3/M4) | Deduplicar despues de normalizar | N |
| M6 | Comercio de prueba `MX-999999` | 164 filas; 150 efectivas; 45.195,50 MXN | Excluir (lista en config) | A |
| M7 | `MONTO` nulo | 48 filas (40 efectivas) | Cuarentena: sin monto no hay valor ni limite verificable | Q |
| M8 | SKU `400203` mapea a 2 productos del catalogo (`MX-400203` activo y `MX-400203-OLD` vigente hasta 2025-02-28) | 3.659 filas | Resolver por vigencia a la fecha de la trx → `MX-400203` | N |
| M9 | Comercios sin registro en CRM: `4130`, `4196`, `4294` | 66 trx (0,13 %); 230 filas si se cuenta `999999` | Miembro "no identificado" | A |
| M10 | Cada archivo contiene solo operaciones de su dia; `CANCELADA` el mismo dia (371) o al dia siguiente (58). No hay cambios de estado entre archivos | — | Estado vigente = ultima fila por `ID_OPERACION` (`FECHA_ACT`, luego archivo) | — |

### Catalogos
| # | Hallazgo | Decision |
|---|----------|----------|
| K1 | Lineas de negocio MX no existen en la taxonomia corporativa: `Recargas Tiempo Aire`, `Pago de Servicios`, `Tarjetas de Regalo`, `Corresponsalia`, `Telecomunicaciones` | Tabla de homologacion en config (supuesto a validar con Gobierno de Datos): → Recargas, Recaudos, Pines y entretenimiento, Corresponsalia bancaria, Recaudos |
| K2 | `TST-001` no existe en el catalogo | Ver C1 |
| K3 | `ola_2` no trae catalogos | Se usa la ultima version disponible (los catalogos se versionan por `version=`) |

### CRM (maestro de comercios)
| # | Hallazgo | Magnitud | Decision |
|---|----------|----------|----------|
| R1 | Filas duplicadas identicas dentro del snapshot | 13–26 por snapshot | Deduplicar |
| R2 | (Resultado del SCD2: 6.569 versiones comparando valores crudos vs 2.176 normalizando = 4.393 versiones falsas evitadas.) Ruido de formato que **no** es cambio de negocio: `fecha_afiliacion` en 3 formatos; ciudad con mayusculas y alias (`Bogota`/`Bogota D.C.`, `CDMX`/`Cd. de Mexico`/`Ciudad de Mexico`, `Gdl`, `Mty`, `B/quilla`, `Villavo`...); NIT con y sin digito de verificacion (244 casos); espacios en nombre | ~1.050–1.110 comercios por semana cambian "en crudo"; 284 comercios oscilan A→B→A en ciudad | Normalizar + diccionario de alias de ciudad antes de comparar. Sin esto el SCD2 crea ~1.000 versiones falsas por semana |
| R3 | Cambios reales de negocio | 163 cambios en 8 comparaciones semanales: estado (ACTIVO→INACTIVO 42, ACTIVO→SUSPENDIDO 16, SUSPENDIDO→ACTIVO 8), plan (32), segmento (~35), region (~16) | Columnas que disparan nueva version SCD2 (ciudad solo tras normalizar alias) |
| R4 | `actualizado_en` es consistente con los cambios reales: cambia en los 163 cambios de R3, nunca cambia sin ellos (15.267 pares) y siempre cae entre los dos snapshots | — | Se usa como `vigente_desde` (mas preciso que la fecha del snapshot). Si faltara, se usa la fecha del snapshot. La deteccion de cambios igual se hace por columnas normalizadas |
| R5 | No hay comercios de prueba identificables en el CRM | — | Lista de comercios de prueba en config (C1, M6) |
| R6 | Fechas `dd/MM/yyyy` ambiguas (p. ej. `01/07/2021`) | ~10 por snapshot | Se asume `dd/MM` (hay valores como `26/12/2019` que lo confirman) |
| R7 | Comercios que transaccionan antes de aparecer en el CRM: el snapshot es semanal y los nuevos afiliados entran al siguiente lunes (p. ej. `10000004`, afiliado el 21/07, primera transaccion el 21/07, primer snapshot el 27/07, 704 trx en julio) | 3 a 12 comercios nuevos por semana | La transaccion no se descarta; `comercio_en_crm` se evalua contra todos los snapshots (no solo los anteriores a la trx). Para atributos "al momento de la transaccion" ver SCD2 (Nivel 3) |

## Documentacion de las fuentes que no coincide con los datos
- MX: `ID_COMERCIO` no siempre es `MX-NNNNNN`; `FECHA_HORA` no siempre es `dd/MM/yyyy`; `MONTO` no siempre es decimal con punto; `ESTATUS` no siempre esta en el dominio documentado.
- CRM: la "foto completa" trae filas duplicadas y valores con formatos inconsistentes entre semanas.
- CO: lo documentado se cumple (tipos, `fecha_trx` local, `op`); los problemas son de entrega (duplicados, orden, valores centinela).
