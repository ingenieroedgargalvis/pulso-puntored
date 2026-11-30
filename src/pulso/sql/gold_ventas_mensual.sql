-- gold.ventas_mensual: agregado de gold.ventas_diarias por mes de la fecha de negocio y pais.
SELECT
    DATE_FORMAT(fecha_negocio, 'yyyy-MM')               AS mes,
    pais,
    SUM(trx_efectivas)                                  AS trx_efectivas,
    CAST(SUM(valor_efectivo_local) AS DECIMAL(18, 2))   AS valor_efectivo_local,
    CAST(SUM(ingreso_comision_local) AS DECIMAL(18, 2)) AS ingreso_comision_local,
    SUM(trx_reversadas)                                 AS trx_reversadas
FROM {gold}.ventas_diarias
GROUP BY DATE_FORMAT(fecha_negocio, 'yyyy-MM'), pais
