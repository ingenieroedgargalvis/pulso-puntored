-- R1.5 b) Tasa de reverso por linea de negocio corporativa y pais (junio + julio 2026).
-- Formula: tasa_reverso = trx_reversadas / (trx_efectivas + trx_reversadas)
--   Denominador = transacciones que llegaron a aprobarse (las que hoy siguen aprobadas + las que se
--   aprobaron y luego se reversaron). Las rechazadas y pendientes no entran: nunca pudieron reversarse.
SELECT
    pais,
    linea_negocio_corporativa,
    SUM(trx_efectivas)                                              AS trx_efectivas,
    SUM(trx_reversadas)                                             AS trx_reversadas,
    ROUND(SUM(trx_reversadas) / NULLIF(SUM(trx_efectivas) + SUM(trx_reversadas), 0), 6) AS tasa_reverso
FROM {gold}.ventas_diarias
GROUP BY pais, linea_negocio_corporativa
ORDER BY pais, tasa_reverso DESC
