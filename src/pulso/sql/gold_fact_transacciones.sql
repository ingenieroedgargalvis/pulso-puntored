-- gold.fact_transacciones
-- Grano: una fila por transaccion (CO y MX) con su estado VIGENTE. Llave: transaccion_id ('CO-..', 'MX-..').
-- Incluye todas las transacciones de silver (tambien las no oficiales) con banderas para filtrar:
--   es_oficial  = entra a cifras oficiales (no prueba, monto dentro de limites, no borrada en origen).
--   es_efectiva = es_oficial AND estado APROBADA.
-- Llaves a dimensiones: si el miembro no existe se usa el miembro 'DESCONOCIDO' (comercio inferido para CRM).
-- Medidas en moneda local (COP/MXN); no se suman entre paises sin conversion.
SELECT
    t.transaccion_id,
    CAST(DATE_FORMAT(t.fecha_negocio, 'yyyyMMdd') AS INT)              AS fecha_key,
    t.pais                                                              AS pais_key,
    CONCAT(t.pais, '-', CAST(t.comercio_id AS STRING))                 AS comercio_key,
    COALESCE(p.producto_key, 'DESCONOCIDO')                             AS producto_key,
    COALESCE(c.canal_key, 'DESCONOCIDO')                                AS canal_key,
    t.id_origen,
    t.canal_origen,
    t.estado,
    NOT t.excluir_oficial                                               AS es_oficial,
    (NOT t.excluir_oficial AND t.estado = 'APROBADA')                  AS es_efectiva,
    t.es_prueba,
    t.eliminada,
    t.comision_imputada,
    t.moneda,
    t.valor                                                             AS valor_local,
    t.comision                                                          AS comision_local,
    t.fecha_hora_local,
    t.fecha_negocio
FROM {silver}.transacciones t
LEFT JOIN {gold}.dim_producto p ON p.producto_key = t.producto_cod
LEFT JOIN {gold}.dim_canal    c ON c.canal_key = t.canal
