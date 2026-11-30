-- R1.5 a) Top 10 comercios por ingreso (comision de transacciones efectivas) en julio 2026, por pais.
-- Segmento y ciudad: atributos del comercio en su ultimo snapshot del CRM (silver.comercios).
-- (El analisis con atributos vigentes al momento de la transaccion es parte del Nivel 3: gold.dim_comercio.)
WITH ingreso AS (
    SELECT pais, comercio_id,
           COUNT(*)                                AS trx_efectivas,
           CAST(SUM(comision) AS DECIMAL(18, 2))   AS ingreso_comision_local,
           CAST(SUM(valor) AS DECIMAL(18, 2))      AS valor_efectivo_local
    FROM {silver}.transacciones
    WHERE NOT excluir_oficial
      AND estado = 'APROBADA'
      AND fecha_negocio BETWEEN DATE'2026-07-01' AND DATE'2026-07-31'
    GROUP BY pais, comercio_id
),
ranking AS (
    SELECT i.*, ROW_NUMBER() OVER (PARTITION BY i.pais ORDER BY i.ingreso_comision_local DESC, i.comercio_id) AS posicion
    FROM ingreso i
)
SELECT r.pais, r.posicion, r.comercio_id, c.nombre_comercial, c.segmento, c.ciudad,
       r.trx_efectivas, r.valor_efectivo_local, r.ingreso_comision_local
FROM ranking r
LEFT JOIN {silver}.comercios c ON c.pais = r.pais AND c.comercio_id = r.comercio_id
WHERE r.posicion <= 10
ORDER BY r.pais, r.posicion
