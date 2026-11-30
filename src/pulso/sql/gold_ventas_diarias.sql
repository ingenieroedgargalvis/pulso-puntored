-- gold.ventas_diarias
-- Grano: fecha_negocio x pais x linea_negocio_corporativa.
-- Universo oficial: silver.transacciones con excluir_oficial = false, es decir SIN
--   transacciones de prueba, montos fuera de los limites del catalogo ni transacciones borradas en origen.
-- Definiciones:
--   trx_efectivas          = transacciones con estado vigente APROBADA.
--   valor_efectivo_local   = suma del valor de las efectivas, en moneda local (COP / MXN).
--   ingreso_comision_local = suma de la comision de las efectivas, en moneda local.
--   trx_reversadas         = estado vigente REVERSADA (CO) o CANCELADA (MX). Cuentan en su fecha de negocio
--                            ORIGINAL (la fecha de la transaccion, no la del reverso).
--   trx_rechazadas         = estado vigente RECHAZADA.
-- Las PENDIENTE no suman en ninguna columna.
SELECT
    fecha_negocio,
    pais,
    linea_negocio_corporativa,
    COUNT_IF(estado = 'APROBADA')                                                    AS trx_efectivas,
    CAST(COALESCE(SUM(CASE WHEN estado = 'APROBADA' THEN valor END), 0) AS DECIMAL(18, 2))    AS valor_efectivo_local,
    CAST(COALESCE(SUM(CASE WHEN estado = 'APROBADA' THEN comision END), 0) AS DECIMAL(18, 2)) AS ingreso_comision_local,
    COUNT_IF(estado = 'REVERSADA')                                                   AS trx_reversadas,
    COUNT_IF(estado = 'RECHAZADA')                                                   AS trx_rechazadas
FROM {silver}.transacciones
WHERE NOT excluir_oficial
GROUP BY fecha_negocio, pais, linea_negocio_corporativa
