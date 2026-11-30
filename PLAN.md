# Plan - Proyecto Pulso (Puntored)

Alcance: Niveles 1, 2 y 3. Dos versiones:
- **Entrega**: repo limpio, minimo necesario, documentacion concisa (lo que se sube a Git).
- **Detallada**: exploracion y notas ampliadas en `docs/detallado/` (perfilado, alternativas, bitacora).

Entornos: local (Docker: Python 3.11 + JDK 17 + PySpark 3.5 + Delta 3.2) y Databricks sobre AWS (cuenta de prueba, 300 USD).
Regla: lo unico que cambia entre entornos es `conf/<entorno>.yaml`.

## Fase 0. Entorno
- [ ] Docker Desktop encendido, imagen `pulso-dev` construida (`docker/Dockerfile`).
- [ ] Dataset descomprimido en `dataset_pulso_ESENCIAL-2026/` (fuera de Git).
- [ ] `conf/local.yaml` y `conf/databricks.yaml`.

## Fase 1. Perfilado (`docs/detallado/perfilado.md`, luego `HALLAZGOS_CALIDAD.md`)
- CO: duplicados por (partition, offset) y por trx_id, orden por lsn vs kafka_ts, tombstones, op=d, estados, fechas invalidas, montos negativos/limites, comercios y productos de prueba.
- MX: TRL vs conteo/suma real, duplicados entre archivos diarios, estados (CANCELADA), formato de ID_COMERCIO, zona horaria.
- CRM: cambios entre snapshots (reales vs ruido de `actualizado_en`), comercios que faltan, estados.
- Catalogos: productos sin homologar a taxonomia, versiones, canales sin mapeo.
- Cada hallazgo: conteo, %, impacto en cifras, decision.

## Fase 2. Nivel 1
- Bronze (Delta, fiel + `_ingest_ts`, `_source_file`, `_ola`), Silver transacciones (CO+MX), Gold `ventas_diarias` y `ventas_mensual`.
- 4 consultas SQL R1.5 y CSV en `resultados/`.
- README, DECISIONES.md, diagrama de flujo.

## Fase 3. Nivel 2
- `python -m pulso.run --ola ola_N`, ingesta incremental con registro de archivos procesados.
- MERGE CDC ordenado por LSN (idempotente, tolerante a desorden y borrados).
- Reglas de calidad en un solo YAML con severidad, cuarentena, validacion de TRL.
- Modelo estrella + diagrama. Pruebas pytest. Ola1+Ola2 == carga completa.

## Fase 4. Nivel 3
- SCD2 de comercios (columnas de negocio, sin `actualizado_en`), `scd2_resumen.csv`.
- Recalculo solo de fechas afectadas, prueba de idempotencia, bitacora de corridas + alerta.
- DISENO.md: escenarios E (local -> Databricks) y D (recuperar silver corrupto).

## Fase 5. Databricks + AWS
- Bucket S3 landing, Unity Catalog (catalogo por capa), job con el mismo punto de entrada.
- Control de costos: cluster pequeno, auto-terminate, apagar al terminar.

## Fase 6. Cierre
- Ensayo con una ola nueva simulada, USO_DE_IA.md, revisar la lista "Definicion de terminado" de cada nivel.
