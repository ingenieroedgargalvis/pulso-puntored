-- R3.1: ingreso oficial de julio 2026 por pais y segmento, con el segmento que tenia el comercio cuando
-- transacciono vs el segmento actual. La diferencia muestra cuanto ingreso "se mueve" de segmento si se
-- analiza con atributos actuales (lo que pasaria con una dimension tipo 1).
WITH base AS (
    SELECT pais_key AS pais,
           COALESCE(segmento_al_momento, 'NO IDENTIFICADO') AS seg_momento,
           COALESCE(segmento_actual, 'NO IDENTIFICADO')     AS seg_actual,
           comision_local
    FROM {gold}.v_fact_comercio
    WHERE es_efectiva AND fecha_negocio BETWEEN DATE'2026-07-01' AND DATE'2026-07-31'
),
momento AS (SELECT pais, seg_momento AS segmento, SUM(comision_local) AS ingreso FROM base GROUP BY 1, 2),
actual  AS (SELECT pais, seg_actual  AS segmento, SUM(comision_local) AS ingreso FROM base GROUP BY 1, 2),
movidos AS (SELECT pais, seg_momento AS segmento, COUNT(*) AS trx_con_segmento_distinto,
                   SUM(comision_local) AS ingreso_con_segmento_distinto
            FROM base WHERE seg_momento <> seg_actual GROUP BY 1, 2)
SELECT COALESCE(m.pais, a.pais) AS pais,
       COALESCE(m.segmento, a.segmento) AS segmento,
       CAST(COALESCE(m.ingreso, 0) AS DECIMAL(18, 2)) AS ingreso_segmento_al_momento,
       CAST(COALESCE(a.ingreso, 0) AS DECIMAL(18, 2)) AS ingreso_segmento_actual,
       CAST(COALESCE(a.ingreso, 0) - COALESCE(m.ingreso, 0) AS DECIMAL(18, 2)) AS diferencia,
       COALESCE(v.trx_con_segmento_distinto, 0) AS trx_que_cambiaron_de_segmento
FROM momento m
FULL OUTER JOIN actual a ON a.pais = m.pais AND a.segmento = m.segmento
LEFT JOIN movidos v ON v.pais = COALESCE(m.pais, a.pais) AND v.segmento = COALESCE(m.segmento, a.segmento)
ORDER BY pais, segmento
