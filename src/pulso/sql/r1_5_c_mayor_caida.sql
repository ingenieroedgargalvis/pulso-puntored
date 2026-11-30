-- R1.5 c) Dia con la mayor caida de transacciones frente al promedio del mismo dia de la semana, por pais.
-- Transacciones = todas las del universo oficial (cualquier estado): una caida operativa afecta a todas.
-- Promedio de referencia = promedio de los OTROS dias del mismo dia de la semana del periodo (excluye el dia
-- evaluado para que la caida no se diluya en su propio promedio).
-- Se entregan los 3 dias con mayor caida por pais y si el dia esta marcado como incompleto en la carga.
WITH diario AS (
    SELECT pais, fecha_negocio, COUNT(*) AS trx, COUNT_IF(estado = 'APROBADA') AS trx_efectivas
    FROM {silver}.transacciones
    WHERE NOT excluir_oficial
    GROUP BY pais, fecha_negocio
),
comparado AS (
    SELECT a.pais, a.fecha_negocio, DATE_FORMAT(a.fecha_negocio, 'EEEE') AS dia_semana,
           a.trx, a.trx_efectivas,
           ROUND(AVG(b.trx), 2) AS promedio_mismo_dia_semana
    FROM diario a
    JOIN diario b
      ON a.pais = b.pais
     AND DAYOFWEEK(a.fecha_negocio) = DAYOFWEEK(b.fecha_negocio)
     AND a.fecha_negocio <> b.fecha_negocio
    GROUP BY a.pais, a.fecha_negocio, a.trx, a.trx_efectivas
),
ranking AS (
    SELECT c.*,
           ROUND((c.trx - c.promedio_mismo_dia_semana) / c.promedio_mismo_dia_semana, 4) AS variacion_pct,
           ROW_NUMBER() OVER (PARTITION BY c.pais ORDER BY (c.trx - c.promedio_mismo_dia_semana) / c.promedio_mismo_dia_semana) AS posicion
    FROM comparado c
)
SELECT r.pais, r.posicion, r.fecha_negocio, r.dia_semana, r.trx, r.trx_efectivas,
       r.promedio_mismo_dia_semana, r.variacion_pct,
       (k.fecha_negocio IS NOT NULL) AS carga_incompleta
FROM ranking r
LEFT JOIN (SELECT DISTINCT pais, fecha_negocio FROM {gold}.completitud_carga) k
  ON k.pais = r.pais AND k.fecha_negocio = r.fecha_negocio
WHERE r.posicion <= 3
ORDER BY r.pais, r.posicion
