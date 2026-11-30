# Arquitectura y flujo de datos

## Flujo de punta a punta

```mermaid
flowchart LR
  subgraph L["Landing (S3 / carpeta local por ola)"]
    L1["co/core_transacciones_cdc<br/>JSONL Debezium"]
    L2["mx/plataforma_transacciones<br/>CSV ; + TRL"]
    L3["crm/comercios<br/>snapshot semanal"]
    L4["catalogos/<br/>productos · canales · taxonomia"]
  end

  subgraph B["bronze (fiel a la fuente)"]
    B1["co_transacciones_cdc<br/>linea cruda + metadatos"]
    B2["mx_transacciones<br/>linea cruda + metadatos"]
    B3["crm_comercios<br/>columnas texto"]
    B4["cat_productos · cat_canales · cat_taxonomia"]
  end

  subgraph S["silver (limpio, tipado, conformado)"]
    S0["productos · canales · lineas_negocio"]
    S1["comercios_snapshot · comercios"]
    S2["transacciones<br/>1 fila por trx, estado vigente<br/>llave CO-/MX-"]
  end

  subgraph G["gold (consumo)"]
    G1["ventas_diarias"]
    G2["ventas_mensual"]
    G3["completitud_carga"]
  end

  subgraph C["control"]
    C1["archivos_ingestados"]
    C2["cuarentena"]
    C3["calidad_corridas"]
    C4["validacion_archivos_mx"]
    C5["bitacora_corridas"]
  end

  L1 --> B1
  L2 --> B2
  L3 --> B3
  L4 --> B4
  B4 --> S0
  B3 --> S1
  B1 -->|"parseo JSON · sin tombstones · dedup trx_id+lsn · ultimo por lsn"| S2
  B2 -->|"BOM · split ; · TRL · ultima por FECHA_ACT"| S2
  S0 -->|"linea corporativa · limites · comision · canal"| S2
  S1 -->|"comercio_en_crm"| S2
  S2 -->|"NOT excluir_oficial"| G1 --> G2
  B2 --> C4 --> G3
  B1 & B2 -.-> C1
  S2 -.->|"reglas de cuarentena"| C2
  S2 -.-> C3
  R["resultados/*.csv"]
  G1 & G2 & G3 --> R
```

## Que pasa en cada capa

| Capa | Tablas | Grano / llave | Regla de la casa |
|---|---|---|---|
| bronze | `co_transacciones_cdc`, `mx_transacciones` (linea cruda); `crm_comercios`, `cat_*` (texto) | una fila por linea/fila de archivo; `_archivo` + `_hash_linea` | Fiel a la fuente con `_archivo`, `_fecha_carga`, `_ola`, `_id_corrida`, `_ingestado_en`. Reconstruye todo lo de abajo |
| silver | `co_eventos` | (`trx_id`, `lsn`) | Cambios CDC unicos (sin tombstones ni duplicados de entrega): base del recalculo incremental |
| silver | `mx_registros` | (`_archivo`, `_hash_linea`) | Lineas MX tipadas y normalizadas: base del recalculo incremental |
| silver | `transacciones` | una fila por transaccion; `transaccion_id` = `<pais>-<id_origen>` | Tipos correctos (DECIMAL, DATE, TIMESTAMP), fecha de negocio local, estados/canal/linea homologados, deduplicado |
| silver | `comercios_snapshot` | (`pais`, `comercio_id`, `snapshot_fecha`) | CRM normalizado (ciudad canonica, NIT sin DV, fechas) |
| silver | `comercios` | (`pais`, `comercio_id`) | Ultimo snapshot del comercio |
| silver | `productos`, `canales`, `lineas_negocio` | `producto_cod`; (`pais`, `codigo_origen`) | Catalogos tipados con linea corporativa homologada |
| gold | `ventas_diarias` | (`fecha_negocio`, `pais`, `linea_negocio_corporativa`) | Cifras oficiales: excluye pruebas, montos fuera de limites y borradas |
| gold | `ventas_mensual` | (`mes`, `pais`) | Agregado de `ventas_diarias` |
| gold | `completitud_carga` | (`fecha_negocio`, `pais`, `archivo`) | Dias publicados con informacion incompleta |
| gold | `fact_transacciones` + `dim_fecha`, `dim_pais`, `dim_comercio`, `dim_producto`, `dim_canal` | transaccion | Modelo estrella (`docs/modelo_dimensional.md`) |
| control | `archivos_ingestados`, `archivos_procesados_silver`, `cuarentena`, `calidad_corridas`, `validacion_archivos_mx`, `bitacora_corridas` | — | Operacion del pipeline |

## Corrida incremental

```mermaid
flowchart TB
  A["archivos nuevos en la landing"] -->|"no estan en control.archivos_ingestados"| B["bronze (append)"]
  B -->|"no estan en control.archivos_procesados_silver"| C["lote de la corrida"]
  C --> D["silver.co_eventos / silver.mx_registros<br/>MERGE insert-if-not-exists"]
  D --> E["llaves afectadas = trx del lote"]
  E --> F["estado vigente con TODOS sus cambios"]
  F --> G["calidad: validos / cuarentena"]
  G -->|"MERGE: update / insert / delete"| H["silver.transacciones"]
  H --> I["fechas afectadas (anterior y nueva)"]
  I -->|"replaceWhere fecha_negocio IN (...)"| J["gold.ventas_diarias / gold.fact_transacciones"]
```

## Organizacion fisica
- Formato Delta en todas las capas.
- `bronze.co_transacciones_cdc`, `bronze.mx_transacciones`, `bronze.crm_comercios`: particionadas por `_fecha_carga` (las corridas leen y re-procesan por fecha de llegada).
- `silver.transacciones`: particionada por `fecha_negocio` (consultas y recalculos de gold son por fecha de negocio; en produccion ~2,1 M filas/dia).
- Gold y catalogos sin particionar (tablas pequenas).
