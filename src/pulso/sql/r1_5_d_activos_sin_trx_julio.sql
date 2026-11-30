-- R1.5 d) Comercios activos en el CRM sin transacciones en julio 2026.
-- "Activo en el CRM" = estado ACTIVO en el ultimo snapshot de julio (2026-07-27).
-- "Sin transacciones" = ninguna transaccion (cualquier estado) con fecha de negocio en julio.
WITH ultimo AS (
    SELECT MAX(snapshot_fecha) AS f
    FROM {silver}.comercios_snapshot
    WHERE snapshot_fecha <= DATE'2026-07-31'
),
activos AS (
    SELECT s.*
    FROM {silver}.comercios_snapshot s
    JOIN ultimo u ON s.snapshot_fecha = u.f
    WHERE s.estado = 'ACTIVO'
),
con_trx AS (
    SELECT DISTINCT pais, comercio_id
    FROM {silver}.transacciones
    WHERE fecha_negocio BETWEEN DATE'2026-07-01' AND DATE'2026-07-31'
)
SELECT a.pais, a.comercio_id, a.nombre_comercial, a.segmento, a.ciudad, a.region, a.plan_comision,
       a.fecha_afiliacion, a.snapshot_fecha AS snapshot_crm
FROM activos a
LEFT ANTI JOIN con_trx t ON t.pais = a.pais AND t.comercio_id = a.comercio_id
ORDER BY a.pais, a.comercio_id
