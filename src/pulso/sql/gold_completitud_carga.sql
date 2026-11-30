-- gold.completitud_carga: dias/pais cuyas cifras estan publicadas con informacion incompleta (D-07).
-- Finanzas debe leer gold.ventas_diarias junto con esta tabla.
SELECT
    dia_operacion                     AS fecha_negocio,
    'MX'                              AS pais,
    'INCOMPLETO'                      AS estado_carga,
    archivo,
    reglas_advertidas                 AS reglas,
    trl_conteo                        AS filas_esperadas,
    filas_cargadas,
    trl_suma                          AS monto_esperado,
    suma_cargada                      AS monto_cargado
FROM {control}.validacion_archivos_mx
WHERE dia_incompleto
